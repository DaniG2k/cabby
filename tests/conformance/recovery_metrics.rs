//! Recovery counters (deviation D-145), observed on the metrics endpoint: one
//! server takes history requests over WebSocket, SSE and Durable Streams, and
//! session restores over WebSocket.

use std::time::{Duration, Instant};

use cabby_core::protos;
use cabby_testkit::fake_rpc::Method;
use cabby_testkit::raw_http::{self, EventStream};
use cabby_testkit::services;
use cabby_testkit::sqlite_broker as sq;
use cabby_testkit::sut::Sut;
use cabby_testkit::{Backend, backend};

const DEADLINE: Duration = Duration::from_secs(10);

/// The counters, in the order the test reads them.
const COUNTERS: [&str; 5] = [
    "history_requests_total",
    "rejected_history_requests_total",
    "history_msg_total",
    "restored_sessions_total",
    "failed_session_restores_total",
];

/// The values of [`COUNTERS`] (`anycable_go_` names) on the metrics endpoint.
fn counters(sut: &Sut) -> [Option<u64>; 5] {
    let r = raw_http::request(sut.addr(), "GET", "/metrics", &[], None).expect("metrics request");
    let body = String::from_utf8_lossy(&r.body).into_owned();
    COUNTERS.map(|name| {
        let prefix = format!("anycable_go_{name} ");
        body.lines().find_map(|l| l.strip_prefix(&prefix)).and_then(|v| v.trim().parse().ok())
    })
}

/// Polls [`counters`] until they equal `want`; returns the last values seen.
fn await_counters(sut: &Sut, want: [Option<u64>; 5]) -> [Option<u64>; 5] {
    let deadline = Instant::now() + DEADLINE;
    loop {
        let got = counters(sut);
        if got == want || Instant::now() >= deadline {
            return got;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// external-for: node/node_test.go#TestHistory
/// external-for: node/node_test.go#TestRestoreSession
/// note: Deviation D-145: with the memory broker, a WebSocket client asks for history after m1 (m2 comes back) and from an unknown epoch (reject_history); an SSE client subscribes with history_since (m1 and m2); a Durable Streams catch-up read from the start (m1 and m2). Once the WebSocket client has gone (the application's Disconnect call says the server has let it go), a restore of its session succeeds and one of an unknown session does not.
/// note: Cabby counts 4 history requests, 1 rejected, 5 messages from history, 1 restored session and 1 failed restore; Go has none of these metrics.
#[test]
fn deviation_d145_recovery_counters_over_every_transport() {
    let fake = sq::session_app();
    fake.on(Method::Disconnect)
        .reply(protos::DisconnectResponse { status: protos::Status::Success as i32, ..Default::default() });
    let rpc_host = format!("--rpc_host={}", fake.http_url());
    let sut = Sut::start(&[
        rpc_host.as_str(),
        "--public_streams",
        "--broker=memory",
        "--broadcast_adapter=http",
        "--sse",
        "--ds",
        "--disconnect_mode=always",
        "--metrics_http=/metrics",
    ]);
    let none = [None; 5];
    let zero = match backend() {
        Backend::Rust => [Some(0); 5],
        Backend::Go => none,
    };
    assert_eq!(zero, counters(&sut), "nothing asked for yet");

    // WebSocket: history after m1, then from an unknown epoch.
    let (mut client, welcome) = sq::connect(&sut, None);
    let sid = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    let id = sq::subscribe(&mut client, "recovery");
    sq::broadcast(&sut, "recovery", "m1");
    let m1 = sq::receive_message(&mut client, "m1");
    sq::broadcast(&sut, "recovery", "m2");
    sq::receive_message(&mut client, "m2");
    let (stream, epoch) = (m1["stream_id"].as_str().unwrap(), m1["epoch"].as_str().unwrap());
    let offset = m1["offset"].as_u64().unwrap();
    let replies = sq::history_after(&mut client, &id, stream, offset, epoch);
    assert_eq!(vec![("m2".to_owned(), offset + 1, epoch.to_owned())], sq::messages(&replies));
    let rejected = sq::history_after(&mut client, &id, stream, offset, "unknown");
    assert_eq!(Some("reject_history"), rejected.last().and_then(|r| r["type"].as_str()));

    // SSE: a subscription with history since the start of the epoch.
    let since = sq::unix_now() - 60;
    let target = format!("/events?stream=recovery&history_since={since}");
    let mut events = EventStream::open(sut.addr(), "GET", &target, &[], None).expect("SSE request");
    let mut data = Vec::new();
    while data.len() < 2 {
        let event = events.next_event(DEADLINE).expect("an event").expect("the stream goes on");
        // A GET subscription receives the message itself, with its position as the id.
        data.extend(
            event
                .lines()
                .find_map(|l| l.strip_prefix("data: "))
                .filter(|_| event.contains("\nid: "))
                .map(str::to_owned),
        );
    }
    assert_eq!(vec!["m1", "m2"], data);

    // Durable Streams: a catch-up read from the start.
    let ds = raw_http::request(sut.addr(), "GET", "/ds/recovery?offset=-1", &[], None).expect("DS read");
    assert_eq!((200, r#"["m1","m2"]"#), (ds.status, String::from_utf8_lossy(&ds.body).as_ref()));

    // Restores: the WebSocket session once it has gone (a session still
    // connected is not restored), then one the server never had.
    client.close(true);
    services::wait_until("the server lets the WebSocket session go", DEADLINE, || {
        (fake.call_count(Method::Disconnect) == 1).then_some(())
    })
    .unwrap_or_else(|e| panic!("{e:#}"));
    let (_restored, welcome) = sq::connect(&sut, Some(&sid));
    assert_eq!(Some(true), welcome["restored"].as_bool(), "{welcome}");
    let (_new, welcome) = sq::connect(&sut, Some("never-seen"));
    assert_eq!(None, welcome["restored"].as_bool(), "{welcome}");

    let want = match backend() {
        Backend::Rust => [Some(4), Some(1), Some(5), Some(1), Some(1)],
        Backend::Go => none,
    };
    assert_eq!(want, await_counters(&sut, want), "{COUNTERS:?}");
}
