//! Who sets a subscription's presence. While a channel only enables presence
//! (its presence stream is in the channel state), the client joins and leaves
//! with its own `join` and `leave` commands. Once one of the application's
//! answers joins the subscription to presence, its presence is set by the
//! application's answers until the client unsubscribes; the client's own
//! `join` and `leave` commands for it change nothing. And how the node
//! delivers the numbered announcements of a broker shared by several nodes
//! (D-143): each once, and none after a newer one of the same member.
//!
//! A node with the memory broker on a single-node pub/sub (presence events come
//! back to the node's sessions), an application whose answers enable presence
//! on the stream `room` and join or leave as scripted, and sessions whose
//! frames reach the test.

use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use cabby_core::broker::{
    Broadcaster, Broker, Cacheable, Config as BrokerConfig, Legacy, Memory, Presenter, SystemClock as BrokerClock,
};
use cabby_core::common::{
    CommandResult, ConnectResult, ControllerError, Message, MessageData, Outcome, PRESENCE_JOIN_TYPE,
    PRESENCE_LEAVE_TYPE, PRESENCE_STREAM_STATE, PresenceEvent, RemoteCommandMessage, SessionEnv, Status, StreamMessage,
    StringMap,
};
use serde_json::{Value, json};

use super::{Config, Connection, ConnectionError, Controller, Executor, Node, NodeError, NodeOption, Session};

const DEADLINE: Duration = Duration::from_secs(5);
const STREAM: &str = "room";

/// Every subscription streams from [`STREAM`] and, except on a channel named
/// `plain...`, enables presence on it; the answer to a channel named
/// `joined...` also joins the session to presence as `1`, and so does the
/// answer to a channel named `rejected...`, which rejects the subscription.
/// Every unsubscribe answer carries the channel state that enables presence;
/// the answer to unsubscribing from a channel named `plain-joined...` also
/// joins the session to presence as `1`.
/// A perform answers with the presence event its data names:
/// `{"join":{"id":...,"info":...}}` or `{"leave":"<id>"}`.
struct App;

/// The channel state that enables presence on [`STREAM`].
fn presence_enabled() -> StringMap {
    StringMap::from([(PRESENCE_STREAM_STATE.to_owned(), STREAM.to_owned())])
}

fn presence_event(script: &Value) -> Option<PresenceEvent> {
    if let Some(join) = script.get("join") {
        return Some(PresenceEvent {
            kind: PRESENCE_JOIN_TYPE.into(),
            id: join["id"].as_str().expect("an id").into(),
            info: join.get("info").cloned(),
        });
    }
    script.get("leave").map(|id| PresenceEvent {
        kind: PRESENCE_LEAVE_TYPE.into(),
        id: id.as_str().expect("an id").into(),
        info: None,
    })
}

impl Controller for App {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, _sid: &str, _env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        Outcome { result: None, error: Some(ControllerError::new("not used")) }
    }
    fn subscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, channel: &str) -> Outcome<CommandResult> {
        let rejected = channel.starts_with("rejected");
        let presence =
            (rejected || channel.starts_with("joined")).then(|| json!({"join": {"id": "1", "info": {"name": "one"}}}));
        let (status, reply) =
            if rejected { (Status::Failure, "reject_subscription") } else { (Status::Success, "confirm_subscription") };
        Outcome {
            result: Some(CommandResult {
                status,
                streams: vec![STREAM.into()],
                transmissions: vec![json!({"type": reply, "identifier": channel}).to_string()],
                istate: (!channel.starts_with("plain")).then(presence_enabled),
                presence: presence.as_ref().and_then(presence_event),
                ..Default::default()
            }),
            error: None,
        }
    }
    fn unsubscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, channel: &str) -> Outcome<CommandResult> {
        let presence =
            channel.starts_with("plain-joined").then(|| json!({"join": {"id": "1", "info": {"name": "one"}}}));
        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                istate: Some(presence_enabled()),
                presence: presence.as_ref().and_then(presence_event),
                ..Default::default()
            }),
            error: None,
        }
    }
    fn perform(
        &self,
        _sid: &str,
        _env: Option<&SessionEnv>,
        _ids: &str,
        _channel: &str,
        data: &str,
    ) -> Outcome<CommandResult> {
        let script: Value = serde_json::from_str(data).expect("a script");
        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                presence: presence_event(&script),
                ..Default::default()
            }),
            error: None,
        }
    }
    fn disconnect(
        &self,
        _sid: &str,
        _env: Option<&SessionEnv>,
        _ids: &str,
        _subscriptions: &[String],
    ) -> Result<(), ControllerError> {
        Ok(())
    }
}

/// A single-node pub/sub: what the broker publishes comes back to the node.
#[derive(Default)]
struct Loopback(OnceLock<Weak<Node>>);

impl Broadcaster for Loopback {
    fn broadcast(&self, msg: &StreamMessage) {
        if let Some(node) = self.0.get().and_then(Weak::upgrade) {
            node.broadcast(msg);
        }
    }
    fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
    fn subscribe(&self, _stream: &str) {}
    fn unsubscribe(&self, _stream: &str) {}
}

/// Passes the session's frames to the test (pings are left out).
struct Frames(Mutex<Sender<String>>);

impl Connection for Frames {
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        let text = String::from_utf8_lossy(msg).into_owned();
        if !text.contains(r#""type":"ping""#) {
            let _ = self.0.lock().unwrap().send(text);
        }
        Ok(())
    }
    fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, _code: i32, _reason: &str) {}
}

struct Rig {
    node: Arc<Node>,
    broker: Arc<dyn Broker>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.node.hub().shutdown();
    }
}

/// The memory broker, with presence events delivered to the node's sessions.
fn rig() -> Rig {
    let node = Node::new(Config::new(), vec![NodeOption::Controller(Arc::new(App))]);
    let loopback = Arc::new(Loopback::default());
    loopback.0.set(Arc::downgrade(&node)).ok();
    let presenter: Arc<dyn Presenter> = node.clone();
    let broker: Arc<dyn Broker> =
        Arc::new(Memory::new(Some(loopback), Some(presenter), &BrokerConfig::new(), Arc::new(BrokerClock)));
    node.set_broker(broker.clone());
    node.start().expect("start");
    Rig { node, broker }
}

/// A broker that keeps no presence: every join and leave fails.
fn rig_without_presence() -> Rig {
    let node = Node::new(Config::new(), vec![NodeOption::Controller(Arc::new(App))]);
    let broker: Arc<dyn Broker> = Arc::new(Legacy::new(Arc::new(Loopback::default())));
    node.set_broker(broker.clone());
    Rig { node, broker }
}

fn command(command: &str, identifier: &str) -> Message {
    Message { command: command.into(), identifier: identifier.into(), ..Default::default() }
}

fn as_member(mut msg: Message, id: &str, info: Value) -> Message {
    msg.presence = Some(PresenceEvent { id: id.into(), info: Some(info), ..Default::default() });
    msg
}

impl Rig {
    /// A registered session and the frames it is sent.
    fn session(&self, sid: &str) -> (Arc<Session>, Receiver<String>) {
        let (tx, rx) = mpsc::channel();
        let s = Session::new(&self.node, Arc::new(Frames(Mutex::new(tx))), "/cable", None, sid, Vec::new());
        self.node.authenticated(&s, sid);
        (s, rx)
    }

    fn subscribe(&self, s: &Arc<Session>, channel: &str) {
        self.node.subscribe(s, &command("subscribe", channel)).expect("subscribe");
    }

    fn unsubscribe(&self, s: &Arc<Session>, channel: &str) {
        self.node.unsubscribe(s, &command("unsubscribe", channel)).expect("unsubscribe");
    }

    /// A perform whose answer carries the presence event the script names.
    fn perform(&self, s: &Arc<Session>, channel: &str, script: Value) {
        let mut msg = command("message", channel);
        msg.data = Some(MessageData::Json(Value::String(script.to_string())));
        self.node.perform(s, &msg).expect("perform");
    }

    /// The client's own command, as the session's reader hands it to the node.
    fn client(&self, s: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        self.node.handle_command(s, msg)
    }

    fn join(&self, s: &Arc<Session>, channel: &str, id: &str, info: Value) -> Result<(), NodeError> {
        self.client(s, &as_member(command("join", channel), id, info))
    }

    fn leave(&self, s: &Arc<Session>, channel: &str) -> Result<(), NodeError> {
        self.client(s, &command("leave", channel))
    }

    /// The members of [`STREAM`]'s presence set, by id, with their info.
    fn members(&self) -> Vec<(String, Option<Value>)> {
        let info = self.broker.presence_info(STREAM, None).expect("presence info");
        let mut members: Vec<_> = info.records.into_iter().map(|r| (r.id, r.info)).collect();
        members.sort_by(|a, b| a.0.cmp(&b.0));
        members
    }

    /// Broadcasts a marker to [`STREAM`]: what a session receives before it is
    /// everything sent to it until then.
    fn mark(&self, marker: &str) {
        self.node.broadcast(&StreamMessage {
            stream: STREAM.into(),
            data: json!(marker).to_string(),
            ..Default::default()
        });
    }
}

/// The presence frames received before the frame carrying `marker` (waits for
/// it, bounded); the other frames are dropped.
fn presence_before(rx: &Receiver<String>, marker: &str) -> Vec<Value> {
    let mut presence = Vec::new();
    loop {
        let frame = rx.recv_timeout(DEADLINE).unwrap_or_else(|_| panic!("no {marker} within the deadline"));
        let frame: Value = serde_json::from_str(&frame).expect("a JSON frame");
        if frame["message"] == json!(marker) {
            return presence;
        }
        if frame["type"] == "presence" {
            presence.push(frame["message"].clone());
        }
    }
}

fn joined(id: &str, info: Value) -> Value {
    json!({"type": "join", "id": id, "info": info})
}

fn left(id: &str) -> Value {
    json!({"type": "leave", "id": id})
}

/// The session's state for the channel `id`, if it has any.
fn channel_state(s: &Session, id: &str) -> Option<StringMap> {
    s.get_env().channel_states.and_then(|mut states| states.remove(id))
}

fn refused(res: Result<(), NodeError>) -> String {
    let err = res.expect_err("refused").0;
    assert!(err.contains("presence is set by the application"), "{err}");
    err
}

/// An answer joined the subscription as `1`: the client's own `leave`, then
/// its `join` as `999` with other info, are refused. The set still holds `1`
/// with its info, no event goes to any subscriber, and the `presence` command
/// still lists the set.
#[test]
fn a_client_cannot_leave_or_join_presence_its_application_set() {
    let rig = rig();
    let (observer, observer_rx) = rig.session("observer");
    rig.subscribe(&observer, "enabled");
    let (client, client_rx) = rig.session("client");
    rig.subscribe(&client, "joined");

    rig.mark("after-subscribe");
    assert_eq!(vec![joined("1", json!({"name": "one"}))], presence_before(&observer_rx, "after-subscribe"));
    assert_eq!(vec![joined("1", json!({"name": "one"}))], presence_before(&client_rx, "after-subscribe"));

    let err = refused(rig.leave(&client, "joined"));
    assert_eq!(
        "presence is set by the application for identifier: joined; join and leave from the channel's callbacks and actions instead",
        err
    );
    refused(rig.join(&client, "joined", "999", json!({"name": "other"})));
    refused(rig.join(&client, "joined", "1", json!({"name": "other"})));

    rig.mark("after-commands");
    assert_eq!(Vec::<Value>::new(), presence_before(&observer_rx, "after-commands"));
    assert_eq!(Vec::<Value>::new(), presence_before(&client_rx, "after-commands"));
    assert_eq!(vec![("1".to_owned(), Some(json!({"name": "one"})))], rig.members());

    rig.client(&client, &command("presence", "joined")).expect("the presence list");
    rig.mark("after-presence");
    assert_eq!(
        vec![json!({"type": "info", "total": 1, "records": [{"id": "1", "info": {"name": "one"}}]})],
        presence_before(&client_rx, "after-presence")
    );
}

/// A `subscribe` carrying the client's presence changes nothing when the
/// application's answer to it joins the subscription, even with the id the
/// application gave.
#[test]
fn a_subscription_the_application_joins_ignores_the_presence_the_client_sends() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    let subscribe = as_member(command("subscribe", "joined"), "1", json!({"name": "other"}));
    rig.node.subscribe(&client, &subscribe).expect("subscribe");
    assert_eq!(vec![("1".to_owned(), Some(json!({"name": "one"})))], rig.members());
}

/// A session that closes while its subscription waits for its stream's
/// pub/sub subscription (D-105) joins none of the presence the application's
/// answer gives it: no member is added for a session that is gone.
#[test]
fn a_session_that_closes_while_its_subscription_waits_joins_no_presence() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    let activations = cabby_core::pubsub::Handler::activations(rig.node.as_ref()).expect("activations");
    activations.requested(STREAM);
    let subscribing = {
        let (node, client) = (rig.node.clone(), client.clone());
        std::thread::spawn(move || node.subscribe(&client, &command("subscribe", "joined")).map(drop))
    };
    super::test_support::wait_until("the subscription waits", || activations.waiting() == 1);

    client.disconnect("", super::CLOSE_ABNORMAL_CLOSURE);
    activations.settled(STREAM);
    subscribing.join().expect("subscribe").expect("subscribe");
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());
}

/// The application's answers still leave and join; after the application's
/// leave the client's own commands stay refused.
#[test]
fn the_application_leaves_and_joins_through_its_answers() {
    let rig = rig();
    let (observer, observer_rx) = rig.session("observer");
    rig.subscribe(&observer, "enabled");
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "joined");
    rig.mark("joined");
    assert_eq!(vec![joined("1", json!({"name": "one"}))], presence_before(&observer_rx, "joined"));

    rig.perform(&client, "joined", json!({"leave": "1"}));
    rig.mark("left");
    assert_eq!(vec![left("1")], presence_before(&observer_rx, "left"));
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());

    refused(rig.join(&client, "joined", "999", json!({"name": "other"})));
    refused(rig.leave(&client, "joined"));
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());

    rig.perform(&client, "joined", json!({"join": {"id": "2", "info": {"name": "two"}}}));
    rig.mark("joined again");
    assert_eq!(vec![joined("2", json!({"name": "two"}))], presence_before(&observer_rx, "joined again"));
    assert_eq!(vec![("2".to_owned(), Some(json!({"name": "two"})))], rig.members());

    refused(rig.leave(&client, "joined"));
    rig.mark("refused");
    assert_eq!(Vec::<Value>::new(), presence_before(&observer_rx, "refused"));
    assert_eq!(vec![("2".to_owned(), Some(json!({"name": "two"})))], rig.members());
}

/// While the channel only enables presence (its stream is in the channel
/// state, no answer joined), the client joins and leaves with its own
/// commands.
#[test]
fn a_client_joins_and_leaves_presence_its_channel_only_enables() {
    let rig = rig();
    let (observer, observer_rx) = rig.session("observer");
    rig.subscribe(&observer, "enabled");
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "enabled");

    rig.join(&client, "enabled", "42", json!({"name": "Sasha"})).expect("join");
    rig.mark("joined");
    assert_eq!(vec![joined("42", json!({"name": "Sasha"}))], presence_before(&observer_rx, "joined"));
    assert_eq!(vec![("42".to_owned(), Some(json!({"name": "Sasha"})))], rig.members());

    rig.leave(&client, "enabled").expect("leave");
    rig.mark("left");
    assert_eq!(vec![left("42")], presence_before(&observer_rx, "left"));
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());
}

/// A client that joins before the application does: the application's first
/// join replaces the client's presence. Every member gets the leave of the
/// client's id, then the join of the application's; the set holds the
/// application's alone, and the client's own `leave` and `join` are refused
/// from then on.
#[test]
fn the_applications_first_join_replaces_presence_the_client_set() {
    let rig = rig();
    let (observer, observer_rx) = rig.session("observer");
    rig.subscribe(&observer, "enabled");
    let (client, client_rx) = rig.session("client");
    rig.subscribe(&client, "enabled");
    rig.join(&client, "enabled", "alice", json!({"name": "Alice (admin)"})).expect("join");
    rig.mark("client joined");
    assert_eq!(vec![joined("alice", json!({"name": "Alice (admin)"}))], presence_before(&observer_rx, "client joined"));

    rig.perform(&client, "enabled", json!({"join": {"id": "2", "info": {"name": "two"}}}));
    rig.mark("application joined");
    let replaced = vec![left("alice"), joined("2", json!({"name": "two"}))];
    assert_eq!(replaced, presence_before(&observer_rx, "application joined"));
    assert_eq!(
        [vec![joined("alice", json!({"name": "Alice (admin)"}))], replaced].concat(),
        presence_before(&client_rx, "application joined")
    );
    assert_eq!(vec![("2".to_owned(), Some(json!({"name": "two"})))], rig.members());

    refused(rig.leave(&client, "enabled"));
    refused(rig.join(&client, "enabled", "alice", json!({"name": "Alice (admin)"})));
    assert_eq!(vec![("2".to_owned(), Some(json!({"name": "two"})))], rig.members());
}

/// An application join over the application's own join with another id
/// changes nothing (the broker refuses it: `presence ID mismatch`): the set
/// keeps the first id, and nobody is told anything.
#[test]
fn an_application_join_over_its_own_join_with_another_id_changes_nothing() {
    let rig = rig();
    let (observer, observer_rx) = rig.session("observer");
    rig.subscribe(&observer, "enabled");
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "joined");
    rig.mark("joined");
    assert_eq!(vec![joined("1", json!({"name": "one"}))], presence_before(&observer_rx, "joined"));

    rig.perform(&client, "joined", json!({"join": {"id": "2", "info": {"name": "two"}}}));
    rig.mark("joined again");
    assert_eq!(Vec::<Value>::new(), presence_before(&observer_rx, "joined again"));
    assert_eq!(vec![("1".to_owned(), Some(json!({"name": "one"})))], rig.members());
}

/// A rejected subscription keeps nothing of its answer but the rejection:
/// the channel state and the join it carries change neither the session's
/// state nor the presence set.
#[test]
fn a_rejected_subscription_keeps_no_channel_state_or_presence() {
    let rig = rig();
    let (observer, observer_rx) = rig.session("observer");
    rig.subscribe(&observer, "enabled");
    let (client, client_rx) = rig.session("client");
    rig.subscribe(&client, "rejected");

    let rejection: Value = serde_json::from_str(&client_rx.recv_timeout(DEADLINE).expect("a frame")).expect("JSON");
    assert_eq!(json!({"type": "reject_subscription", "identifier": "rejected"}), rejection);
    assert!(!client.subscriptions().has_channel("rejected"));
    assert_eq!(None, channel_state(&client, "rejected"));
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());
    rig.mark("after-subscribe");
    assert_eq!(Vec::<Value>::new(), presence_before(&observer_rx, "after-subscribe"));
}

/// Unsubscribing ends the channel's state: none is left for the channel,
/// whatever state the answer carries.
#[test]
fn unsubscribing_leaves_no_channel_state() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "enabled");
    assert_eq!(Some(presence_enabled()), channel_state(&client, "enabled"));

    rig.unsubscribe(&client, "enabled");
    assert_eq!(None, channel_state(&client, "enabled"));
}

/// An unsubscribe answer's join changes nothing: the subscription it ends,
/// on a channel without presence, leaves neither channel state nor a member.
#[test]
fn an_unsubscribe_answers_join_leaves_no_presence() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "plain-joined");
    assert_eq!(None, channel_state(&client, "plain-joined"));

    rig.unsubscribe(&client, "plain-joined");
    assert_eq!(None, channel_state(&client, "plain-joined"));
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());
}

/// The subscription keeps presence set by the application only until it ends:
/// subscribed again, the client joins as before.
#[test]
fn unsubscribing_ends_presence_set_by_the_application() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "enabled");
    rig.perform(&client, "enabled", json!({"join": {"id": "1", "info": {"name": "one"}}}));
    refused(rig.join(&client, "enabled", "999", json!({"name": "other"})));

    rig.unsubscribe(&client, "enabled");
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());
    rig.subscribe(&client, "enabled");
    rig.join(&client, "enabled", "42", json!({"name": "Sasha"})).expect("join");
    assert_eq!(vec![("42".to_owned(), Some(json!({"name": "Sasha"})))], rig.members());
}

/// A session restored from the session cache keeps presence set by the
/// application.
#[test]
fn a_restored_session_keeps_presence_set_by_the_application() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "joined");
    let entry = client.to_cache_entry().expect("a cache entry");

    let (restored, _rx) = rig.session("restored");
    restored.restore_from_cache(&entry).expect("restored");
    refused(rig.leave(&restored, "joined"));
    refused(rig.join(&restored, "joined", "999", json!({"name": "other"})));
    assert_eq!(vec![("1".to_owned(), Some(json!({"name": "one"})))], rig.members());
}

/// An answer's join sets the subscription's presence to the application even
/// when the broker refuses that join.
#[test]
fn an_answer_whose_join_the_broker_refuses_still_sets_presence() {
    let rig = rig_without_presence();
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "joined");
    refused(rig.join(&client, "joined", "999", json!({"name": "other"})));
    refused(rig.leave(&client, "joined"));

    // A channel that only enables presence reaches the broker.
    rig.subscribe(&client, "enabled");
    let err = rig.join(&client, "enabled", "42", json!({"name": "Sasha"})).expect_err("no presence in this broker");
    assert!(!err.0.contains("set by the application"), "{}", err.0);
}

/// Without a presence stream, the client's `join` and `leave` fail as they
/// always have, even after an answer's join: the missing stream is reported
/// first.
#[test]
fn without_a_presence_stream_the_client_is_told_so_first() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    rig.subscribe(&client, "plain");
    let missing = "presence stream not found for identifier: plain";
    assert_eq!(missing, rig.join(&client, "plain", "42", json!({"name": "Sasha"})).expect_err("no stream").0);

    rig.perform(&client, "plain", json!({"join": {"id": "1", "info": {"name": "one"}}}));
    assert_eq!(missing, rig.join(&client, "plain", "42", json!({"name": "Sasha"})).expect_err("no stream").0);
    assert_eq!(missing, rig.leave(&client, "plain").expect_err("no stream").0);
    assert_eq!(Vec::<(String, Option<Value>)>::new(), rig.members());
}

/// The error of a join on a subscription without a presence stream, logged
/// as a warning, names the identifier with its signed stream digests masked,
/// as every other record does.
#[test]
fn a_missing_presence_stream_is_reported_with_the_identifier_filtered() {
    let rig = rig();
    let (client, _rx) = rig.session("client");
    let digest = "0123456789abcdef0123456789abcdef01234567";
    let identifier = format!("plain--{digest}");
    rig.subscribe(&client, &identifier);
    let err = rig.join(&client, &identifier, "42", json!({"name": "Sasha"})).expect_err("no stream").0;
    let filtered = cabby_core::common::filtered_identifier(&identifier).filtered();
    assert_eq!(format!("presence stream not found for identifier: {filtered}"), err);
    assert!(!err.contains(digest), "{err}");
}

fn announcement(kind: &str, id: &str) -> PresenceEvent {
    let info = (kind == PRESENCE_JOIN_TYPE).then(|| json!({"name": id}));
    PresenceEvent { kind: kind.into(), id: id.into(), info }
}

/// Deviation D-143: the numbered announcements of a broker shared by several
/// nodes reach the node's sessions once each: a copy (an announcement
/// delivered again) is dropped, and so is an announcement older than one
/// already delivered for that member (two nodes' announcements in the other
/// order). Other members, and events without a number (the memory broker's),
/// are delivered as they come.
#[test]
fn deviation_d143_each_announcement_is_delivered_once_and_in_order() {
    let rig = rig();
    let (observer, observer_rx) = rig.session("observer");
    rig.subscribe(&observer, "enabled");
    let join = |id: &str| announcement(PRESENCE_JOIN_TYPE, id);
    let leave = |id: &str| announcement(PRESENCE_LEAVE_TYPE, id);

    rig.node.handle_announcement(STREAM, &join("u1"), 10);
    rig.node.handle_announcement(STREAM, &join("u1"), 10);
    rig.node.handle_announcement(STREAM, &leave("u1"), 9);
    rig.node.handle_announcement(STREAM, &join("u2"), 5);
    rig.node.handle_announcement(STREAM, &leave("u1"), 11);
    rig.node.handle_announcement(STREAM, &join("u1"), 10);
    rig.node.handle_join(STREAM, &join("u3"));
    rig.node.handle_join(STREAM, &join("u3"));
    rig.mark("announced");
    assert_eq!(
        vec![
            joined("u1", json!({"name": "u1"})),
            joined("u2", json!({"name": "u2"})),
            left("u1"),
            joined("u3", json!({"name": "u3"})),
            joined("u3", json!({"name": "u3"})),
        ],
        presence_before(&observer_rx, "announced")
    );
}
