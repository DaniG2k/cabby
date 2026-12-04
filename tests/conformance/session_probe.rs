//! Deviation D-195: a restore that finds the session still connected probes
//! its connection. A client whose old connection is left half-open (it moved
//! to another network: its packets go nowhere, and the server is not told)
//! comes back with its session ID before the server notices; the server
//! pings the old connection, gets no pong within the probe's timeout (1 s),
//! disconnects the old session and restores it. A connection that answers
//! keeps its session, and the restoring client gets a new one. With the Redis
//! broker the server the session is connected to probes it, asked through
//! pub/sub. The half-open connection is a [`FaultProxy`] between the client
//! and the server, frozen. AnyCable rejects `--broker=redis`, so the Go arm is
//! not observable.

use std::time::{Duration, Instant};

use cabby_testkit::cable_client::CableClient;
use cabby_testkit::fake_rpc::{FakeRpc, Method};
use cabby_testkit::fault_proxy::FaultProxy;
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::sqlite_broker::{self as ext, DEADLINE};
use cabby_testkit::sut::Sut;
use serde_json::Value;

/// The probe's timeout (Cabby's `PROBE_TIMEOUT`).
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
/// How long after the probe's timeout a restore of a half-open session may
/// take (the acceptance bound across servers; on one server it takes less).
const RESTORE_MARGIN: Duration = Duration::from_millis(500);

/// A Redis broker server authenticating every connection over `fake`.
fn start(scope: &RedisScope, fake: &FakeRpc) -> Sut {
    let rpc = format!("--rpc_host={}", fake.http_url());
    rb::start(scope, &[rpc.as_str(), "--public_streams", "--disconnect_mode=never"])
}

/// A client of `sut`, connected through a proxy that can freeze its
/// connection, subscribed to `stream`; its session ID.
fn behind_proxy(sut: &Sut, stream: &str) -> (FaultProxy, CableClient, String) {
    let proxy = FaultProxy::start(sut.addr());
    let (mut client, welcome) = ext::connect_to(proxy.addr(), None);
    ext::subscribe(&mut client, stream);
    (proxy, client, sid(&welcome))
}

fn sid(welcome: &Value) -> String {
    welcome["sid"].as_str().expect("sid in the welcome").to_owned()
}

/// Restores `prev_sid` on `sut`; the welcome and how long it took.
fn restore(sut: &Sut, prev_sid: &str) -> (CableClient, Value, Duration) {
    let started = Instant::now();
    let (client, welcome) = ext::connect(sut, Some(prev_sid));
    (client, welcome, started.elapsed())
}

/// The connection of `client` goes half-open; a restore of its session on
/// `restoring` is restored within the probe's timeout and the margin, without
/// the application, and resubscribes it to `stream`; once the connection
/// comes back, its client finds the session closed for missing pongs.
fn assert_half_open_session_restored(
    restoring: &Sut,
    fake: &FakeRpc,
    proxy: &FaultProxy,
    mut client: CableClient,
    prev_sid: &str,
    stream: &str,
) {
    proxy.freeze();
    let connects = fake.call_count(Method::Connect);
    let (mut restored, welcome, took) = restore(restoring, prev_sid);
    eprintln!("restored a half-open session in {took:?}");
    assert_eq!(Some(true), welcome["restored"].as_bool(), "{welcome}");
    assert!(took < PROBE_TIMEOUT + RESTORE_MARGIN, "the restore took {took:?}");
    assert_eq!(connects, fake.call_count(Method::Connect), "restoring the session called the application");
    ext::broadcast(restoring, stream, "after");
    ext::receive_message(&mut restored, "after");

    proxy.thaw();
    let disconnect = client.receive_within(DEADLINE).expect("the disconnect, once the connection is back");
    assert_eq!(Some("no_pong"), disconnect["reason"].as_str(), "{disconnect}");
    assert!(client.wait_for_close(DEADLINE));
}

/// `client` answers pings: a restore of its session on `restoring` gets a new
/// session, and `client` keeps its own, with its subscription to `stream`.
fn assert_connected_session_kept(restoring: &Sut, mut client: CableClient, prev_sid: &str, stream: &str) -> Duration {
    let (_other, welcome, took) = restore(restoring, prev_sid);
    eprintln!("refused to restore a connected session in {took:?}");
    assert_eq!(None, welcome["restored"].as_bool(), "{welcome}");
    assert_ne!(prev_sid, sid(&welcome));
    ext::broadcast(restoring, stream, "still here");
    ext::receive_message(&mut client, "still here");
    took
}

/// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
/// note: Deviation D-195: one cabby with --broker=redis; a client connected through a fault proxy that freezes (a half-open connection) has its session restored by a new connection with its session ID within the probe's timeout (1 s) and 500 ms, without an RPC Connect call; the old client gets the no_pong disconnect once the proxy thaws.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d195_a_half_open_session_is_restored() {
    rb::rust_only();
    let scope = services::redis().scope("d195-half-open");
    let fake = ext::session_app();
    let sut = start(&scope, &fake);
    let stream = scope.name("chat");
    let (proxy, client, prev_sid) = behind_proxy(&sut, &stream);

    assert_half_open_session_restored(&sut, &fake, &proxy, client, &prev_sid, &stream);
}

/// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
/// note: Deviation D-195: one cabby with --broker=redis; a connected client that answers the probe's ping keeps its session and its subscription, and the connection that presents its session ID gets a new session at once (well under the probe's timeout).
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d195_a_session_that_answers_is_not_restored() {
    rb::rust_only();
    let scope = services::redis().scope("d195-answers");
    let fake = ext::session_app();
    let sut = start(&scope, &fake);
    let stream = scope.name("chat");
    let (mut client, welcome) = ext::connect(&sut, None);
    ext::subscribe(&mut client, &stream);

    let took = assert_connected_session_kept(&sut, client, &sid(&welcome), &stream);
    assert!(took < PROBE_TIMEOUT, "the restore took {took:?}");
}

/// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
/// note: Deviation D-195: two cabby processes with --broker=redis; a client of A whose connection goes half-open (a frozen fault proxy) has its session restored on B within the probe's timeout (1 s) and 500 ms: B asks A through Redis pub/sub to probe the session, A disconnects it for want of a pong, and B takes the entry A writes again.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d195_a_half_open_session_on_another_server_is_restored() {
    rb::rust_only();
    let scope = services::redis().scope("d195-half-open-cluster");
    let fake = ext::session_app();
    let (a, b) = (start(&scope, &fake), start(&scope, &fake));
    let stream = scope.name("chat");
    let (proxy, client, prev_sid) = behind_proxy(&a, &stream);

    assert_half_open_session_restored(&b, &fake, &proxy, client, &prev_sid, &stream);
}

/// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
/// note: Deviation D-195: two cabby processes with --broker=redis; a client of A that answers the probe's ping keeps its session and its subscription, and the connection to B that presents its session ID gets a new session once B has waited out the probe (its timeout and 300 ms).
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d195_a_session_on_another_server_that_answers_is_not_restored() {
    rb::rust_only();
    let scope = services::redis().scope("d195-answers-cluster");
    let fake = ext::session_app();
    let (a, b) = (start(&scope, &fake), start(&scope, &fake));
    let stream = scope.name("chat");
    let (mut client, welcome) = ext::connect(&a, None);
    ext::subscribe(&mut client, &stream);

    let took = assert_connected_session_kept(&b, client, &sid(&welcome), &stream);
    assert!(took >= PROBE_TIMEOUT, "B waits out the probe, it took {took:?}");
}
