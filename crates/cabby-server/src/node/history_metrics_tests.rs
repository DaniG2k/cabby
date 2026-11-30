//! D-145: the history counters of WebSocket and SSE clients, which reach the
//! node with a history request in `subscribe` or with the `history` command.

use std::sync::Arc;

use cabby_core::common::{HistoryPosition, HistoryRequest, Message};

use super::test_support::Fixture;
use super::{
    Config, METRICS_FAILED_RESTORES, METRICS_HISTORY_MSG, METRICS_HISTORY_REJECTED, METRICS_HISTORY_REQUESTS,
    METRICS_RESTORED_SESSIONS, Node, NodeOption,
};
use crate::metrics::{self, Metrics};

/// Pins D-145: the node registers the five counters at 0, named with the
/// metrics namespace as the other metrics are (D-133).
#[test]
fn deviation_d145_the_counters_are_registered_with_the_namespace() {
    for namespace in ["anycable_go", "cabby"] {
        let config = metrics::Config { namespace: namespace.to_owned(), ..metrics::Config::new() };
        let registry = Arc::new(Metrics::from_config(&config).unwrap());
        let _node = Node::new(Config::new(), vec![NodeOption::Instrumenter(registry.clone())]);
        let body = registry.prometheus();
        for name in [
            METRICS_HISTORY_REQUESTS,
            METRICS_HISTORY_REJECTED,
            METRICS_HISTORY_MSG,
            METRICS_RESTORED_SESSIONS,
            METRICS_FAILED_RESTORES,
        ] {
            let full = format!("{namespace}_{name}");
            assert!(body.contains(&format!("\n# TYPE {full} counter\n{full} 0\n")), "no {full} in:\n{body}");
        }
    }
}

/// `[requests, rejected, messages]`.
fn history_counters(f: &Fixture) -> [u64; 3] {
    [METRICS_HISTORY_REQUESTS, METRICS_HISTORY_REJECTED, METRICS_HISTORY_MSG].map(|name| f.counter(name))
}

fn history_command(stream: &str, epoch: &str, offset: u64) -> Message {
    let position = HistoryPosition { epoch: epoch.into(), offset };
    Message {
        command: "history".into(),
        identifier: stream.into(),
        history: HistoryRequest { streams: [(stream.to_owned(), position)].into(), ..Default::default() },
        ..Default::default()
    }
}

/// Pins D-145: a subscription with a history request counts one request and
/// the messages it sends from history; a subscription without one counts
/// nothing.
#[test]
fn deviation_d145_a_subscription_with_history_counts_the_request_and_its_messages() {
    let f = Fixture::with_history();
    f.pubsub.activate("chat");
    f.pubsub.publish("chat", "m1");
    f.pubsub.publish("chat", "m2");

    let plain = f.session("plain");
    f.spawn_subscribe(&plain, "chat", None).join().unwrap();
    assert_eq!([0, 0, 0], history_counters(&f), "no history asked for");

    let s = f.session("a");
    f.spawn_subscribe(&s, "chat", Some(HistoryRequest { since: 1, ..Default::default() })).join().unwrap();
    f.conn("a").wait_frames(4);
    assert_eq!(
        vec!["confirm_subscription:chat", "message:m1@1", "message:m2@2", "confirm_history:chat"],
        f.conn("a").frames()
    );
    assert_eq!([1, 0, 2], history_counters(&f));
}

/// Pins D-145: the `history` command counts as a request; one the broker
/// cannot serve (an unknown epoch) is rejected and sends nothing from history.
#[test]
fn deviation_d145_the_history_command_counts_and_its_rejections_too() {
    let f = Fixture::with_history();
    f.pubsub.activate("chat");
    f.pubsub.publish("chat", "m1");
    f.pubsub.publish("chat", "m2");
    let s = f.session("a");
    f.spawn_subscribe(&s, "chat", None).join().unwrap();
    let epoch = f.node.broker().peak("chat").unwrap().expect("a stream").epoch;

    f.node.history(&s, &history_command("chat", &epoch, 1)).expect("history from offset 1");
    assert_eq!([1, 0, 1], history_counters(&f), "m2 sent from history");

    assert!(f.node.history(&s, &history_command("chat", "unknown", 1)).is_err());
    assert_eq!([2, 1, 1], history_counters(&f));
    f.conn("a").wait_frames(4);
    assert_eq!(
        vec!["confirm_subscription:chat", "message:m2@2", "confirm_history:chat", "reject_history:chat"],
        f.conn("a").frames(),
    );
}
