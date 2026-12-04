//! Cross-node pub/sub interfaces and the single-node subscriber (upstream package
//! `pubsub`). Redis and NATS subscribers live in `cabby_server::pubsub`.

use std::sync::Arc;
use std::sync::mpsc::Sender;

use crate::broker::{Broadcaster, Broker};
use crate::common::{RemoteCommandMessage, StreamMessage};
use crate::logger::{LogValue, LogValuer};

mod activations;
mod catch_up;

pub use activations::Activations;
pub use catch_up::{
    CATCH_UP_DEADLINE, CatchUp, Generation, HOLD_LIMIT, READERS, SEED_BATCH, SEED_COOLDOWN, SEED_DELAY,
    SEED_QUEUE_LIMIT, SEED_TRIES,
};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct PubSubError(pub String);

/// Upstream `RemoteCommandMessage.LogValue()`: the command and the raw payload.
pub fn remote_command_log_value(m: &RemoteCommandMessage) -> LogValue {
    m.log_value()
}

/// What subscribers log as a published message's `data` (upstream passes the
/// message, a `slog.LogValuer`).
pub enum Published<'a> {
    Stream(&'a StreamMessage),
    Command(&'a RemoteCommandMessage),
}

impl Published<'_> {
    pub fn log_value(&self) -> LogValue {
        match self {
            Published::Stream(m) => LogValuer::log_value(*m),
            Published::Command(m) => remote_command_log_value(m),
        }
    }
}

/// Hands `publish` what a subscriber publishes on `msg`'s stream channel
/// and its JSON: the message, or for a whisper (`meta.whisper`) the
/// [`crate::common::WHISPER_COMMAND`] carrying it. On the stream's channel a whisper stays
/// in order with the stream's other messages from the same server; a server
/// that does not know the command delivers it to nobody. A whisper with
/// `meta.whisper_compat_0_5` is published as the message itself: Cabby 0.5
/// servers deliver it to every subscriber of the stream, and newer ones read
/// `"whisper": true` in its metadata and deliver it as a whisper.
pub fn stream_publication<R>(msg: &StreamMessage, publish: impl FnOnce(Published<'_>, Vec<u8>) -> R) -> R {
    if msg.meta.as_ref().is_some_and(|m| m.whisper && !m.whisper_compat_0_5) {
        let cmd = RemoteCommandMessage::whisper(msg);
        let json = crate::gojson::to_vec(&cmd);
        publish(Published::Command(&cmd), json)
    } else {
        publish(Published::Stream(msg), crate::gojson::to_vec(msg))
    }
}

/// Receives messages from pub/sub (upstream `pubsub.Handler`, implemented by the
/// node). Messages are borrowed, as upstream passes pointers.
pub trait Handler: Send + Sync {
    fn broadcast(&self, msg: &StreamMessage);
    fn execute_remote_command(&self, cmd: &RemoteCommandMessage);

    /// Where a subscriber reports the stream subscriptions that are not
    /// active yet, so the node waits for them before confirming a
    /// subscription (D-105). `None` (the default): nothing waits.
    fn activations(&self) -> Option<Arc<Activations>> {
        None
    }

    /// The broker a subscriber reads the messages its clients missed from,
    /// after its connection comes back ([`CatchUp`], D-146): one whose
    /// history all servers share. `None` (the default): nothing is read.
    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        None
    }
}

/// Subscribes to individual streams and publishes messages to streams
/// (upstream `pubsub.Subscriber`).
pub trait Subscriber: Send + Sync {
    /// Starts the subscriber; fatal errors after start are sent to `done`.
    fn start(&self, done: Sender<PubSubError>) -> Result<(), PubSubError>;
    fn shutdown(&self) -> Result<(), PubSubError>;
    fn broadcast(&self, msg: &StreamMessage);
    fn broadcast_command(&self, cmd: &RemoteCommandMessage);
    fn subscribe(&self, stream: &str);
    fn unsubscribe(&self, stream: &str);
    fn is_multi_node(&self) -> bool;

    /// Why this subscriber cannot carry `stream`, if it cannot: the node
    /// rejects subscriptions that would stream from it. `None` (the
    /// default): every stream can be carried.
    fn stream_refusal(&self, _stream: &str) -> Option<&'static str> {
        None
    }
}

/// Single-node subscriber used with legacy broadcasters (upstream
/// `pubsub.LegacySubscriber`): publications go straight back to the node and
/// subscriptions are no-ops.
pub struct LegacySubscriber {
    node: Arc<dyn Handler>,
}

impl LegacySubscriber {
    /// Upstream `NewLegacySubscriber(node)`.
    pub fn new(node: Arc<dyn Handler>) -> Self {
        Self { node }
    }
}

impl Subscriber for LegacySubscriber {
    fn start(&self, _done: Sender<PubSubError>) -> Result<(), PubSubError> {
        Ok(())
    }

    fn shutdown(&self) -> Result<(), PubSubError> {
        Ok(())
    }

    fn broadcast(&self, msg: &StreamMessage) {
        self.node.broadcast(msg);
    }

    fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
        self.node.execute_remote_command(cmd);
    }

    fn subscribe(&self, _stream: &str) {}

    fn unsubscribe(&self, _stream: &str) {}

    fn is_multi_node(&self) -> bool {
        false
    }
}

/// Brokers publish through the subscriber's `Broadcaster` subset (upstream passes
/// a `pubsub.Subscriber` where a `broker.Broadcaster` is expected).
impl Broadcaster for LegacySubscriber {
    fn broadcast(&self, msg: &StreamMessage) {
        Subscriber::broadcast(self, msg);
    }

    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        Subscriber::broadcast_command(self, msg);
    }

    fn subscribe(&self, stream: &str) {
        Subscriber::subscribe(self, stream);
    }

    fn unsubscribe(&self, stream: &str) {
        Subscriber::unsubscribe(self, stream);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{PubSubMessage, StreamMessageMetadata, pub_sub_message_from_json};

    /// A stream message is published as itself; a whisper as the `whisper`
    /// command carrying it, which decodes back to the whisper; with
    /// `whisper_compat_0_5`, as itself, its metadata saying it is a whisper.
    #[test]
    fn a_whisper_is_published_as_the_whisper_command() {
        let meta = StreamMessageMetadata { exclude_socket: "a".into(), transient: true, ..Default::default() };
        let broadcast = StreamMessage { stream: "s".into(), data: "1".into(), meta: Some(meta), ..Default::default() };
        let json = stream_publication(&broadcast, |p, json| {
            assert!(matches!(p, Published::Stream(_)));
            json
        });
        assert_eq!(
            r#"{"stream":"s","data":"1","meta":{"exclude_socket":"a","transient":true}}"#,
            String::from_utf8(json).unwrap()
        );

        let mut whisper = broadcast.clone();
        whisper.meta.as_mut().unwrap().whisper = true;
        let json = stream_publication(&whisper, |p, json| {
            assert!(matches!(p, Published::Command(_)));
            json
        });
        assert_eq!(
            r#"{"command":"whisper","payload":{"stream":"s","data":"1","meta":{"exclude_socket":"a","transient":true,"whisper":true}}}"#,
            String::from_utf8(json.clone()).unwrap()
        );
        let Ok(PubSubMessage::RemoteCommand(cmd)) = pub_sub_message_from_json(&json) else { panic!("a command") };
        assert_eq!(Ok(whisper.clone()), cmd.to_whisper_message());

        let mut compat = whisper.clone();
        compat.meta.as_mut().unwrap().whisper_compat_0_5 = true;
        let json = stream_publication(&compat, |p, json| {
            assert!(matches!(p, Published::Stream(_)));
            json
        });
        assert_eq!(
            r#"{"stream":"s","data":"1","meta":{"exclude_socket":"a","transient":true,"whisper":true}}"#,
            String::from_utf8(json.clone()).unwrap()
        );
        assert_eq!(Ok(PubSubMessage::Stream(whisper)), pub_sub_message_from_json(&json));
    }
}
