//! D-199: `disconnects_total{reason}` and `rejected_clients_total` for the
//! disconnects the node and its sessions decide. The WebSocket transport's
//! own (an origin refused, a frame the protocol does not allow) are tested
//! over real sockets in `cli::session_options`.

use std::sync::Arc;
use std::time::Duration;

use cabby_core::common::{RemoteDisconnectMessage, Status, StreamMessage};

use super::test_support::{Auth, Fixture, Gate, OpenOnDrop, Stalled, assert_counted, counts, wait_until, want};
use super::{
    CLOSE_NORMAL_CLOSURE, Config, ConnectionError, DisconnectReason, METRICS_DISCONNECTS, METRICS_REJECTED_CLIENTS,
    Node, NodeOption, SessionOption,
};
use crate::metrics::{self, Metrics};
use crate::rpc::Context;

/// Pins D-199: the node registers `disconnects_total` with one series per
/// reason, all at 0 from the start and named with the metrics namespace, and
/// `rejected_clients_total` at 0.
#[test]
fn deviation_d199_every_reason_is_exposed_from_the_start() {
    for namespace in ["anycable_go", "cabby"] {
        let config = metrics::Config { namespace: namespace.to_owned(), ..metrics::Config::new() };
        let registry = Arc::new(Metrics::from_config(&config).unwrap());
        let _node = Node::new(Config::new(), vec![NodeOption::Instrumenter(registry.clone())]);
        let body = registry.prometheus();
        let samples: Vec<&str> =
            body.lines().filter(|l| l.starts_with(&format!("{namespace}_{METRICS_DISCONNECTS}{{"))).collect();
        let expected: Vec<String> = DisconnectReason::LABELS
            .iter()
            .map(|label| format!("{namespace}_{METRICS_DISCONNECTS}{{reason=\"{label}\"}} 0"))
            .collect();
        assert_eq!(expected, samples, "{body}");
        let rejected = format!("{namespace}_{METRICS_REJECTED_CLIENTS}");
        assert!(body.contains(&format!("\n# TYPE {rejected} counter\n{rejected} 0\n")), "{body}");
        assert_eq!(want(None), counts(&registry));
    }
}

/// Pins D-199: a connection the application refuses, one it answers with an
/// error and one whose RPC call fails each count one `auth_failed`; one it
/// accepts counts nothing.
#[test]
fn deviation_d199_auth_failed() {
    for status in [Some(Status::Failure), Some(Status::Error), None] {
        let f = Fixture::with_controller(Auth::new(status));
        let s = f.client("a", Vec::new());
        let _ = f.node.authenticate(&s, &[]);
        assert!(s.is_closed(), "{status:?}");
        assert_counted(&f.metrics, Some(DisconnectReason::AuthFailed));
    }
    let f = Fixture::with_controller(Auth::new(Some(Status::Success)));
    let s = f.client("a", Vec::new());
    f.node.authenticate(&s, &[]).expect("authenticated");
    assert!(!s.is_closed());
    assert_counted(&f.metrics, None);
}

/// Pins D-199: a client that falls `max_pending_size` behind counts one
/// `too_slow`, however many messages come after.
#[test]
fn deviation_d199_too_slow_over_the_pending_size() {
    let f = Fixture::new();
    f.pubsub.activate("chat");
    let gate = Arc::new(Gate::default());
    let _open = OpenOnDrop(vec![gate.clone()]);
    let client = Stalled::new(gate);
    let s = f.session_over("a", client, vec![SessionOption::MaxPendingSize(64)]);
    f.spawn_subscribe(&s, "chat", None).join().unwrap();
    for i in 0..10 {
        let data = serde_json::json!(format!("message {i} for a client that reads nothing")).to_string();
        f.node.broadcast(&StreamMessage { stream: "chat".into(), data, ..Default::default() });
    }
    wait_until("the slow client's disconnect", || s.is_closed());
    assert_counted(&f.metrics, Some(DisconnectReason::TooSlow));
}

/// Pins D-199: a client that does not take a frame within the write timeout
/// counts one `too_slow`; one whose connection is lost counts nothing.
#[test]
fn deviation_d199_too_slow_past_the_write_timeout() {
    for (error, reason) in [("i/o timeout", Some(DisconnectReason::TooSlow)), ("broken pipe", None)] {
        let f = Fixture::new();
        let client = Stalled::failing(error);
        let s = f.session_over("a", client, Vec::new());
        s.send_json_transmission(r#"{"message":"hi"}"#);
        wait_until("the failed write's disconnect", || s.is_closed());
        assert_counted(&f.metrics, reason);
    }
}

/// Pins D-199: a client that stops answering pings counts one `no_pong`.
#[test]
fn deviation_d199_no_pong() {
    let f = Fixture::new();
    let opts = vec![
        SessionOption::PingInterval(Duration::from_millis(20)),
        SessionOption::PongTimeout(Duration::from_millis(60)),
    ];
    let s = f.client("a", opts);
    f.node.authenticated(&s, "a");
    wait_until("the disconnect for missing pongs", || s.is_closed());
    f.conn("a").wait_frames(1);
    assert_eq!(vec!["disconnect:"], f.conn("a").frames(), "the disconnect message");
    assert_counted(&f.metrics, Some(DisconnectReason::NoPong));
}

/// Pins D-199: each session the server shuts down counts one
/// `server_restart`; a session that closed before counts nothing more.
#[test]
fn deviation_d199_server_restart() {
    let f = Fixture::new();
    let s = f.session("a");
    let closed = f.session("b");
    closed.disconnect("bye", CLOSE_NORMAL_CLOSURE);
    assert_counted(&f.metrics, None);
    f.node.shutdown(&Context::default().with_timeout(Duration::from_secs(5))).expect("shut down");
    assert!(s.is_closed());
    assert_counted(&f.metrics, Some(DisconnectReason::ServerRestart));
}

/// Pins D-199: a remote disconnect counts one `remote` for the session it
/// names, and nothing for the others.
#[test]
fn deviation_d199_remote() {
    let f = Fixture::new();
    let s = f.session("a");
    let other = f.session("b");
    f.node.remote_disconnect(&RemoteDisconnectMessage { identifier: "a".into(), reconnect: false });
    wait_until("the remote disconnect", || s.is_closed());
    assert!(!other.is_closed());
    assert_counted(&f.metrics, Some(DisconnectReason::Remote));
}

/// Pins D-199: a client that does not take a ping within the write timeout
/// counts one `too_slow`.
#[test]
fn deviation_d199_too_slow_for_a_ping() {
    let f = Fixture::new();
    let s = f.session_over(
        "a",
        Stalled::failing("i/o timeout"),
        vec![SessionOption::PingInterval(Duration::from_millis(20))],
    );
    wait_until("the failed ping's disconnect", || s.is_closed());
    assert_counted(&f.metrics, Some(DisconnectReason::TooSlow));
}

/// A session counts once, for the first reason: one the application refuses,
/// whose connection then misses the write timeout for the transmission of
/// the refusal, counts `auth_failed` only.
#[test]
fn a_session_counts_once_for_its_first_reason() {
    let refusal = r#"{"type":"disconnect","reason":"unauthorized","reconnect":false}"#.to_owned();
    let f = Fixture::with_controller(Auth::transmitting(Some(Status::Failure), vec![refusal]));
    let s = f.client_over("a", Stalled::failing("i/o timeout"), Vec::new());
    let _ = f.node.authenticate(&s, &[]);
    wait_until("the refused session's disconnect", || s.is_closed());
    assert_counted(&f.metrics, Some(DisconnectReason::AuthFailed));
}

/// The failures of a connection that have a reason: a frame the WebSocket
/// protocol does not allow, and a write deadline missed. Closes and lost
/// connections have none.
#[test]
fn connection_failures_with_a_reason() {
    let cases = [
        ("websocket: RSV1 set, RSV2 set, bad opcode 7", Some(DisconnectReason::InvalidFrame)),
        ("websocket: read limit exceeded", Some(DisconnectReason::InvalidFrame)),
        ("websocket: invalid UTF-8 in text frame: invalid utf-8 sequence", Some(DisconnectReason::InvalidFrame)),
        ("i/o timeout", Some(DisconnectReason::TooSlow)),
        ("websocket: close 1000 (normal)", None),
        ("websocket: close 1006 (abnormal closure): unexpected EOF", None),
        ("websocket: close 4000: custom", None),
        ("websocket: close 4000: idle timeout", None),
        ("websocket: close 1001 (going away): timeout", None),
        ("websocket: close sent", None),
        ("IO error: Connection reset by peer (os error 54)", None),
        ("broken pipe", None),
    ];
    for (error, reason) in cases {
        assert_eq!(reason, ConnectionError(error.to_owned()).disconnect_reason(), "{error}");
    }
}
