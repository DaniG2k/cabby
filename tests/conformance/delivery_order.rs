//! Deviation D-144: live delivery follows history order, observed through
//! servers and their clients. Many publishers broadcast to one stream over
//! HTTP at the same time (16, a few thousand messages), and every
//! subscriber must get the stream's messages in offset order:
//!
//! - one server with the memory broker, with an Action Cable, a Turbo
//!   Streams, an SSE and a Pusher client on the stream;
//! - two servers on one Redis (Redis broker, Redis pub/sub), and on a Redis
//!   Cluster: every subscriber gets the messages of both servers in offset
//!   order;
//! - two servers with the NATS broker and NATS pub/sub, and with the Postgres
//!   broker and Postgres pub/sub: each server's messages arrive in offset
//!   order (messages that went through different servers are not ordered
//!   with each other);
//! - a broadcast stored by the Redis broker is published even when the
//!   server's own pub/sub publishing connection fails.
//!
//! In AnyCable the live order of concurrent broadcasts varies from run to
//! run, so these scenarios are not observable on Go.

use std::thread;
use std::time::{Duration, Instant};

use base64::Engine;
use cabby_testkit::delivery_order::{self as order, PUBLISHERS, RECEIVE_DEADLINE, Received};
use cabby_testkit::fault_proxy::FaultProxy;
use cabby_testkit::postgres::PgScope;
use cabby_testkit::pusher_auth::hmac_sha256_hex;
use cabby_testkit::raw_http::EventStream;
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services;
use cabby_testkit::sut::Sut;
use cabby_testkit::text_ws::TextWs;
use serde_json::{Value, json};

/// Broadcasts per publisher thread.
const PER_PUBLISHER: usize = 125;

/// Starts a server with HTTP broadcasts, public streams and no RPC, plus
/// `extra`, and waits for its broadcast port.
fn server(extra: &[&str]) -> Sut {
    let mut args = vec!["--broadcast_adapter=http", "--norpc", "--noauth", "--public_streams"];
    args.extend_from_slice(extra);
    let mut sut = Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"));
    let broadcast = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    sut.process.wait_listening(broadcast, Duration::from_secs(10)).unwrap_or_else(|e| panic!("{e:#}"));
    sut
}

fn owned(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

/// [`PUBLISHERS`] threads broadcast [`PER_PUBLISHER`] messages each to
/// `stream`, publisher `p` through `servers[p % servers.len()]`.
fn broadcast_through(servers: &[(&str, &Sut)], stream: &str, data: impl Fn(&str, usize, usize) -> String + Sync) {
    order::publish_concurrently(PER_PUBLISHER, |publisher, n| {
        let (origin, sut) = servers[publisher % servers.len()];
        order::http_broadcast(sut, stream, &data(origin, publisher, n));
    });
}

/// Two servers with `args` and one subscriber on each; once `ready` returns
/// (both servers' pub/sub subscriptions are live), a warm-up broadcast from
/// each server reaches both subscribers; then the publishers broadcast
/// through both, and each subscriber's messages (warm-ups included) are
/// returned.
fn two_servers_broadcast(args: &[&str], stream: &str, ready: impl Fn()) -> Vec<(String, Vec<Received>)> {
    let (a, b) = (server(args), server(args));
    let identifier = order::pubsub_identifier(stream);
    let mut subscribers = [order::cable_subscriber(&a, &identifier), order::cable_subscriber(&b, &identifier)];
    ready();
    order::http_broadcast(&a, stream, &order::data("a", 0, 0));
    order::http_broadcast(&b, stream, &order::data("b", 0, 0));
    let mut received: Vec<Vec<Received>> = subscribers.iter_mut().map(|s| order::receive_cable(s, 2)).collect();

    broadcast_through(&[("a", &a), ("b", &b)], stream, order::data);
    for (subscriber, got) in subscribers.iter_mut().zip(&mut received) {
        got.extend(order::receive_cable(subscriber, PUBLISHERS * PER_PUBLISHER));
    }
    ["subscriber on server a", "subscriber on server b"].into_iter().map(str::to_owned).zip(received).collect()
}

/// Every subscriber got every message, all of them in offset order.
fn assert_globally_ordered(received: &[(String, Vec<Received>)]) {
    for (what, got) in received {
        order::assert_all_in_offset_order(what, &order::offsets(got), 2 + PUBLISHERS * PER_PUBLISHER);
    }
}

/// Every subscriber got every message, those that went through one server
/// in offset order.
fn assert_ordered_per_server(received: &[(String, Vec<Received>)]) {
    for (what, got) in received {
        assert_eq!(2 + PUBLISHERS * PER_PUBLISHER, got.len(), "{what}: every message");
        for (origin, offsets) in order::offsets_by_origin(got) {
            order::assert_in_offset_order(&format!("{what}, messages through server {origin}"), &offsets);
        }
    }
}

/// A signed stream name (`utils.MessageVerifier.Generate`).
fn signed_stream(secret: &str, stream: &str) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(json!(stream).to_string());
    format!("{encoded}--{}", hmac_sha256_hex(secret, &encoded))
}

/// The publisher and number of a message, from the data broadcast in
/// [`deviation_d144_every_client_gets_a_stream_in_offset_order`].
fn key(data: &Value) -> (u64, u64) {
    let inner = match &data["data"] {
        Value::String(s) => serde_json::from_str(s).unwrap_or(Value::Null),
        other => other.clone(),
    };
    (inner["publisher"].as_u64().unwrap_or(u64::MAX), inner["n"].as_u64().unwrap_or(u64::MAX))
}

fn joined<T>(what: &str, client: thread::ScopedJoinHandle<'_, T>) -> T {
    client.join().unwrap_or_else(|_| panic!("the {what} client failed"))
}

fn deadline_left(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

/// Reads `count` SSE messages (`data: <json>`).
fn receive_sse(events: &mut EventStream, count: usize) -> Vec<Value> {
    let deadline = Instant::now() + RECEIVE_DEADLINE;
    let mut out = Vec::with_capacity(count);
    while out.len() < count {
        let event = events.next_event(deadline_left(deadline)).expect("SSE event").expect("SSE stream still open");
        if let Some(data) = event.lines().find_map(|l| l.strip_prefix("data: ")) {
            out.push(serde_json::from_str(data).unwrap_or_else(|e| panic!("SSE data in {event:?}: {e}")));
        }
    }
    out
}

/// Reads `count` Pusher events named `d144`.
fn receive_pusher(ws: &mut TextWs, count: usize) -> Vec<Value> {
    let deadline = Instant::now() + RECEIVE_DEADLINE;
    let mut out = Vec::with_capacity(count);
    while out.len() < count {
        let frame: Value = serde_json::from_str(&ws.recv_text(deadline_left(deadline)).expect("Pusher frame"))
            .expect("Pusher frame JSON");
        if frame["event"] == "d144" {
            out.push(frame);
        }
    }
    out
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// regression-for: sse/handler_test.go#TestSSEHandler/GET_request_with_identifier
/// regression-for: pusher/http_test.go#TestHttpHandler/Handles_broadcasts
/// note: Deviation D-144: one server with the memory broker; an Action Cable client ($pubsub, extended protocol), a Turbo Streams client (extended protocol), an SSE client and a Pusher client are on one stream while 16 publishers broadcast 2000 messages to it over HTTP. The Action Cable and Turbo clients get offsets 1 to 2000 in order, and all four clients get the messages in the same order. not_observable on Go: the live order of concurrent broadcasts varies from run to run.
#[test]
fn deviation_d144_every_client_gets_a_stream_in_offset_order() {
    order::rust_only();
    let (secret, key_arg) = ("d144secret", "d144key");
    let sut = server(&[
        "--broker=memory",
        "--sse",
        "--turbo_streams",
        &format!("--streams_secret={secret}"),
        "--pusher_app_id=d144",
        &format!("--pusher_app_key={key_arg}"),
        "--pusher_secret=d144pusher",
    ]);
    let stream = services::unique("d144every");
    let turbo = json!({"channel": "Turbo::StreamsChannel", "signed_stream_name": signed_stream(secret, &stream)});

    let mut cable = order::cable_subscriber(&sut, &order::pubsub_identifier(&stream));
    let mut turbo = order::cable_subscriber(&sut, &turbo.to_string());
    let mut sse = EventStream::open(sut.addr(), "GET", &format!("/events?stream={stream}"), &[], None).expect("SSE");
    assert_eq!(200, sse.status);
    // welcome and confirm_subscription
    sse.next_event(RECEIVE_DEADLINE).expect("welcome").expect("open");
    sse.next_event(RECEIVE_DEADLINE).expect("confirmation").expect("open");
    let mut pusher = TextWs::connect(sut.addr(), &format!("/app/{key_arg}"), &[]).expect("Pusher connection");
    pusher.recv_text(RECEIVE_DEADLINE).expect("connection_established");
    pusher
        .send_text(&json!({"event": "pusher:subscribe", "data": {"channel": stream}}).to_string())
        .expect("subscribe");
    let confirmed = pusher.recv_text(RECEIVE_DEADLINE).expect("subscription reply");
    assert!(confirmed.contains("subscription_succeeded"), "{confirmed}");

    let count = PUBLISHERS * PER_PUBLISHER;
    let (cable, turbo, sse, pusher) = thread::scope(|s| {
        let cable = s.spawn(|| order::receive_cable(&mut cable, count));
        let turbo = s.spawn(|| order::receive_cable(&mut turbo, count));
        let sse = s.spawn(|| receive_sse(&mut sse, count));
        let pusher = s.spawn(|| receive_pusher(&mut pusher, count));
        broadcast_through(&[("a", &sut)], &stream, |origin, publisher, n| {
            json!({"event": "d144", "data": order::data(origin, publisher, n)}).to_string()
        });
        (joined("cable", cable), joined("turbo", turbo), joined("SSE", sse), joined("Pusher", pusher))
    });

    order::assert_all_in_offset_order("Action Cable client", &order::offsets(&cable), count);
    order::assert_all_in_offset_order("Turbo Streams client", &order::offsets(&turbo), count);
    let sequence: Vec<(u64, u64)> = cable.iter().map(|r| key(&r.data)).collect();
    assert_eq!(sequence, turbo.iter().map(|r| key(&r.data)).collect::<Vec<_>>(), "Turbo Streams order");
    assert_eq!(sequence, sse.iter().map(key).collect::<Vec<_>>(), "SSE order");
    assert_eq!(sequence, pusher.iter().map(key).collect::<Vec<_>>(), "Pusher order");
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// note: Deviation D-144: two servers with the Redis broker and Redis pub/sub on one Redis; 16 publishers broadcast 2000 messages through both servers, and a subscriber on each server gets every message of the stream in offset order (the broadcast script publishes, so Redis delivers in the order it stored). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d144_two_servers_on_one_redis_deliver_in_offset_order() {
    rb::rust_only();
    let scope = services::redis().scope("d144two");
    let stream = scope.name("s");
    let ready = || scope.wait_numsub(&stream, 2, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    let received = two_servers_broadcast(&owned(&rb::server_args(&scope, &[])), &stream, ready);
    assert_globally_ordered(&received);
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// regression-for: redis/config_test.go#TestCluster
/// note: Deviation D-144: as `deviation_d144_two_servers_on_one_redis_deliver_in_offset_order`, on a real three-node Redis Cluster (`CABBY_TEST_REDIS_CLUSTER_URL`). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d144_two_servers_on_a_redis_cluster_deliver_in_offset_order() {
    rb::rust_only();
    let cluster = services::redis_cluster();
    let prefix = services::unique("d144cluster");
    let args = [
        "--broker=redis".to_owned(),
        format!("--redis_url={}", cluster.url),
        format!("--redis_broker_key_prefix={prefix}"),
    ];
    // A subscription is confirmed once Redis has it (D-105).
    let received = two_servers_broadcast(&owned(&args), &format!("{prefix}:s"), || ());
    cluster.delete_keys(&prefix);
    assert_globally_ordered(&received);
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_NATS/Subscribe_+_History
/// note: Deviation D-144: two servers with the NATS broker and NATS pub/sub; 16 publishers broadcast 2000 messages through both servers, and a subscriber on each server gets every message, those that went through one server in offset order. Messages that went through different servers are published by different connections and are not ordered with each other. not_observable on Go: the live order of concurrent broadcasts varies from run to run.
#[test]
fn deviation_d144_two_servers_with_nats_deliver_each_servers_messages_in_offset_order() {
    order::rust_only();
    let nats = services::nats();
    let args = ["--broker=nats".to_owned(), "--pubsub=nats".to_owned(), format!("--nats_servers={}", nats.url)];
    let stream = services::unique("d144nats");
    let ready = || nats.monitor.wait_subscriptions(&stream, 2, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    let received = two_servers_broadcast(&owned(&args), &stream, ready);
    assert_ordered_per_server(&received);
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-144: as `deviation_d144_two_servers_with_nats_deliver_each_servers_messages_in_offset_order`, with the Postgres broker and Postgres pub/sub (LISTEN/NOTIFY). not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d144_two_servers_with_postgres_deliver_each_servers_messages_in_offset_order() {
    cabby_testkit::postgres::rust_only();
    let scope = PgScope::new("d144");
    let config = scope.plain_config();
    let args = [
        "--broker=postgres".to_owned(),
        "--pubsub=postgres".to_owned(),
        format!("--postgres_url={}", config.url),
        format!("--postgres_schema={}", config.schema),
        format!("--postgres_channel={}", config.channel),
    ];
    // A subscription is confirmed once its shard is listened to (D-105).
    let received = two_servers_broadcast(&owned(&args), &services::unique("d144pg"), || ());
    assert_ordered_per_server(&received);
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// note: Deviation D-144: a server with the Redis broker and Redis pub/sub reaches Redis through a fault proxy that, once the server is up, severs every connection on which the server sends a PUBLISH command. Two broadcasts are stored and still reach the subscriber live, in order, since the broadcast script publishes them; the startup line says the broker publishes. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d144_a_stored_broadcast_is_published_when_the_publishing_connection_fails() {
    rb::rust_only();
    let scope = services::redis().scope("d144window");
    let proxy = FaultProxy::start(services::redis().addr());
    let stream = scope.name("s");
    let args = [
        "--broker=redis".to_owned(),
        format!("--redis_url={}", scope.url_via(proxy.addr())),
        format!("--redis_broker_key_prefix={}", scope.prefix),
    ];
    let sut = server(&owned(&args));
    let mut subscriber = order::cable_subscriber(&sut, &order::pubsub_identifier(&stream));
    proxy.sever_every_on(b"PUBLISH");

    order::http_broadcast(&sut, &stream, &order::data("a", 0, 1));
    order::http_broadcast(&sut, &stream, &order::data("a", 0, 2));
    let received = order::receive_cable(&mut subscriber, 2);
    assert_eq!(vec![1, 2], order::offsets(&received));
    assert_eq!(vec![1, 2], received.iter().map(|r| r.data["n"].as_u64().unwrap_or_default()).collect::<Vec<_>>());
    let output = sut.process.output();
    assert!(output.contains("epochs per stream, publishing to Redis pub/sub)"), "no startup line in:\n{output}");
}
