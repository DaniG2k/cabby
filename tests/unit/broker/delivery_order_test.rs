//! Deviation D-144: a broker hands the broadcasts of one stream to the
//! fan-out in the order of their offsets, however many publishers broadcast
//! to the stream at once.
//!
//! Each broker gets [`PUBLISHERS`] threads broadcasting to one stream and a
//! recording broadcaster; the recorded offsets must be exactly `1..=n`, in
//! order. The memory and SQLite brokers store in memory, so their recorder
//! gives way to other threads before it records, which widens the time
//! between a store and its hand-off; the other brokers store over the
//! network, which does that already. The Redis broker that publishes from
//! its broadcast script is read through a Redis subscriber instead, on a
//! single Redis and on a Redis Cluster.
//!
//! In AnyCable the live order of concurrent broadcasts varies from run to
//! run, so these cases are not observable on Go.

use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use cabby_core::broker::{Broadcaster, Broker, Config, Memory, NoopObserver, SqliteBroker, SqliteOptions, SystemClock};
use cabby_core::common::{RemoteCommandMessage, StreamMessage, StreamMessageMetadata};
use cabby_core::gojson;
use cabby_server::postgres::{Metrics, PostgresBroker};
use cabby_testkit::delivery_order::{self as order, OrderRecorder, PUBLISHERS};
use cabby_testkit::nats::NatsServer;
use cabby_testkit::postgres::PgScope;
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services::{self, Resp, RespConn};
use cabby_testkit::sqlite_broker::DataDir;

/// How long a test waits for something that must not happen.
const QUIET_WINDOW: Duration = Duration::from_millis(300);

fn msg(stream: &str, publisher: usize, n: usize) -> StreamMessage {
    StreamMessage { stream: stream.into(), data: order::data("in-process", publisher, n), ..Default::default() }
}

/// Broadcasts `per_publisher` messages from each of [`PUBLISHERS`] threads.
fn broadcast_concurrently(broker: &dyn Broker, stream: &str, per_publisher: usize) {
    order::publish_concurrently(per_publisher, |publisher, n| {
        broker.handle_broadcast(&msg(stream, publisher, n)).expect("broadcast");
    });
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// regression-for: broker/memory_test.go#TestMemory_Store
/// note: Deviation D-144: 16 threads broadcast 4000 messages to one stream of a memory broker whose fan-out gives way to other threads before it takes a message; it gets offsets 1 to 4000 in order. not_observable on Go: the live order of concurrent broadcasts varies from run to run.
#[test]
fn deviation_d144_memory_broker_hands_over_in_offset_order() {
    order::rust_only();
    let recorder = Arc::new(OrderRecorder::slow());
    let broker = Memory::new(Some(recorder.clone()), None, &Config::new(), Arc::new(SystemClock));
    broadcast_concurrently(&broker, "s", 250);
    order::assert_all_in_offset_order("memory broker", &recorder.offsets("s"), PUBLISHERS * 250);
}

/// A broadcaster that holds the first hand-off of `held` until the test
/// releases it, and records every hand-off.
struct HoldFirst {
    held: &'static str,
    entered: Mutex<Option<mpsc::Sender<()>>>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
    recorder: OrderRecorder,
}

impl Broadcaster for HoldFirst {
    fn broadcast(&self, msg: &StreamMessage) {
        if msg.stream == self.held {
            let entered = self.entered.lock().unwrap().take();
            if let Some(entered) = entered {
                let release = self.release.lock().unwrap().take().expect("release");
                entered.send(()).expect("entered");
                release.recv_timeout(Duration::from_secs(10)).expect("released");
            }
        }
        self.recorder.broadcast(msg);
    }
    fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
    fn subscribe(&self, _stream: &str) {}
    fn unsubscribe(&self, _stream: &str) {}
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-144: while the fan-out holds the memory broker's hand-off of offset 1 of a stream, a broadcast to another stream is stored and handed over, and a second broadcast to the held stream is not stored (its offset 2 is handed over after 1). not_observable on Go: Go stores and hands over the second broadcast at once.
/// note: ordering: the held hand-off signals that it was entered; "not stored" is observed over a 300 ms window (an inherent window: nothing is expected to happen in it).
#[test]
fn deviation_d144_memory_broker_streams_wait_only_for_their_own_hand_off() {
    order::rust_only();
    let (entered_tx, entered) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let fanout = Arc::new(HoldFirst {
        held: "held",
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
        recorder: OrderRecorder::new(),
    });
    let broker = Arc::new(Memory::new(Some(fanout.clone()), None, &Config::new(), Arc::new(SystemClock)));
    let broadcast = |stream: &str| {
        let (broker, stream) = (broker.clone(), stream.to_owned());
        thread::spawn(move || broker.handle_broadcast(&msg(&stream, 0, 0)).expect("broadcast"))
    };

    let first = broadcast("held");
    entered.recv_timeout(Duration::from_secs(10)).expect("the first hand-off is held");
    broker.handle_broadcast(&msg("other", 0, 0)).expect("a broadcast to another stream");
    assert_eq!(vec![1], fanout.recorder.offsets("other"), "another stream does not wait");

    let second = broadcast("held");
    thread::sleep(QUIET_WINDOW);
    assert_eq!(Some(1), broker.peak("held").expect("peak").map(|m| m.offset), "the second broadcast waits");
    release.send(()).expect("release");
    first.join().expect("first broadcast");
    second.join().expect("second broadcast");
    assert_eq!(vec![1, 2], fanout.recorder.offsets("held"));
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-144: the memory broker's case with the SQLite broker (the memory broker with a write-behind SQLite copy). not_observable on Go: AnyCable has no SQLite broker (D-065).
#[test]
fn deviation_d144_sqlite_broker_hands_over_in_offset_order() {
    order::rust_only();
    let dir = DataDir::new("d144");
    let recorder = Arc::new(OrderRecorder::slow());
    let broker = SqliteBroker::open(
        Some(recorder.clone()),
        None,
        &Config::new(),
        &SqliteOptions::new(dir.db()),
        Arc::new(SystemClock),
        Arc::new(NoopObserver),
    )
    .expect("open");
    broker.start().expect("start");
    broadcast_concurrently(&broker, "s", 250);
    order::assert_all_in_offset_order("SQLite broker", &recorder.offsets("s"), PUBLISHERS * 250);
    broker.shutdown().expect("shutdown");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-144: 16 threads broadcast 2400 messages to one stream of the Redis broker with a recording broadcaster (pub/sub other than Redis on the broker's Redis); it gets offsets 1 to 2400 in order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d144_redis_broker_hands_over_in_offset_order() {
    rb::rust_only();
    let scope = services::redis().scope("d144");
    let recorder = Arc::new(OrderRecorder::new());
    let broker = rb::new_broker(&scope, &Config::new(), Some(recorder.clone()));
    broker.start().expect("start");
    broadcast_concurrently(&broker, "s", 150);
    order::assert_all_in_offset_order("Redis broker", &recorder.offsets("s"), PUBLISHERS * 150);
}

/// Reads `count` messages from a subscribed connection; returns the payloads.
fn published(conn: &mut RespConn, count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|i| match conn.read().unwrap_or_else(|e| panic!("message {i} of {count}: {e:#}")) {
            Resp::Array(Some(push)) => match push.as_slice() {
                [_, _, Resp::Bulk(Some(payload))] => payload.clone(),
                other => panic!("unexpected push {other:?}"),
            },
            other => panic!("unexpected reply {other:?}"),
        })
        .collect()
}

/// The offsets of published payloads, checking that each is the Go JSON
/// encoding of the message the broker stored.
fn published_offsets(payloads: &[Vec<u8>], stream: &str) -> Vec<u64> {
    payloads
        .iter()
        .map(|p| {
            let m: serde_json::Value = serde_json::from_slice(p).expect("JSON payload");
            let stored = StreamMessage {
                stream: stream.to_owned(),
                data: m["data"].as_str().expect("data").to_owned(),
                offset: m["offset"].as_u64().expect("offset"),
                epoch: m["epoch"].as_str().expect("epoch").to_owned(),
                meta: None,
            };
            assert_eq!(String::from_utf8_lossy(&gojson::to_vec(&stored)), String::from_utf8_lossy(p));
            stored.offset
        })
        .collect()
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// note: Deviation D-144: with Redis pub/sub on the broker's Redis, the broadcast script publishes each message it stores on the stream's channel: 16 threads broadcast 2400 messages, and a subscriber gets offsets 1 to 2400 in order, each payload the Go JSON encoding of the stored message; a message with metadata keeps it. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d144_redis_broker_publishes_from_its_script_in_offset_order() {
    rb::rust_only();
    let scope = services::redis().scope("d144pub");
    let stream = scope.name("s");
    let mut subscriber = scope.subscriber(&stream).expect("subscriber");
    let broker = rb::new_broker(&scope, &Config::new(), None).publishing();
    broker.start().expect("start");

    broadcast_concurrently(&broker, &stream, 150);
    let payloads = published(&mut subscriber, PUBLISHERS * 150);
    order::assert_all_in_offset_order("Redis subscriber", &published_offsets(&payloads, &stream), PUBLISHERS * 150);

    let meta = StreamMessageMetadata {
        exclude_socket: "42".into(),
        broadcast_type: "whisper".into(),
        transient: false,
        presence_seq: 0,
        ..Default::default()
    };
    let with_meta = StreamMessage { meta: Some(meta), ..msg(&stream, 0, 0) };
    broker.handle_broadcast(&with_meta).expect("broadcast");
    let payload = published(&mut subscriber, 1).remove(0);
    let epoch = broker.peak(&stream).expect("peak").expect("position").epoch;
    let expected = StreamMessage { offset: PUBLISHERS as u64 * 150 + 1, epoch, ..with_meta };
    assert_eq!(String::from_utf8_lossy(&gojson::to_vec(&expected)), String::from_utf8_lossy(&payload));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// note: Deviation D-144: the documented ACL (`ACL_COMMANDS`, keys under the prefix) with the channels of the streams lets a publishing broker store and publish; without the channels, the broadcast fails and nothing is stored (Redis 7 and later check the permission before the script writes). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d144_a_publishing_redis_broker_needs_the_streams_channels() {
    rb::rust_only();
    let scope = services::redis().scope("d144acl");
    let stream = scope.name("s");
    let attempt = |channels: &str| {
        let user = format!("{}_{}", scope.prefix, channels.len());
        let keys = format!("~{}:*", scope.prefix);
        let mut acl = vec!["ACL", "SETUSER", &user, "reset", "on", ">pw", &keys, "resetchannels", channels];
        acl.extend(rb::ACL_COMMANDS.split(' '));
        scope.command(&acl).expect("ACL SETUSER");
        let url = format!("redis://{user}:pw@{}/", services::redis().addr());
        let result = rb::try_new_broker(&url, &Config::new(), &rb::options(&scope), None, None).and_then(|broker| {
            let broker = broker.publishing();
            broker.start()?;
            broker.handle_broadcast(&msg(&stream, 0, 0))?;
            Ok(broker.peak(&stream)?.map(|m| m.offset))
        });
        let _ = scope.command(&["CLIENT", "KILL", "USER", &user]);
        let _ = scope.command(&["ACL", "DELUSER", &user]);
        result
    };
    let mut subscriber = scope.subscriber(&stream).expect("subscriber");
    let channel = format!("&{}:*", scope.prefix);
    assert_eq!(Ok(Some(1)), attempt(&channel), "with the streams' channels");
    assert_eq!(1, published(&mut subscriber, 1).len());
    let denied = attempt("&none").expect_err("without the streams' channels");
    assert!(denied.message.contains("failed to add message to Redis stream"), "{denied}");
    assert_eq!(Some(1), rb::new_broker(&scope, &Config::new(), None).peak(&stream).ok().flatten().map(|m| m.offset));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// regression-for: redis/config_test.go#TestCluster
/// note: Deviation D-144: the publishing Redis broker on a real three-node Redis Cluster: 16 threads broadcast 2400 messages to one stream, and a subscriber on every node gets offsets 1 to 2400 in order (the script publishes on the stream's node; Redis Cluster forwards the messages to the other nodes). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d144_redis_broker_publishes_in_offset_order_on_a_redis_cluster() {
    rb::rust_only();
    let cluster = services::redis_cluster();
    let prefix = services::unique("d144cluster");
    let stream = format!("{prefix}:s");
    let mut subscribers: Vec<RespConn> =
        cluster.nodes().iter().map(|n| cluster.subscriber(*n, &stream).expect("subscriber")).collect();
    let options = rb::RedisBrokerConfig { key_prefix: prefix.clone(), ..rb::RedisBrokerConfig::new() };
    let broker = rb::try_new_broker(&cluster.url, &Config::new(), &options, None, None).expect("broker").publishing();
    broker.start().expect("start");

    broadcast_concurrently(&broker, &stream, 150);
    for (node, subscriber) in cluster.nodes().iter().zip(&mut subscribers) {
        let payloads = published(subscriber, PUBLISHERS * 150);
        let what = format!("subscriber on cluster node {node}");
        order::assert_all_in_offset_order(&what, &published_offsets(&payloads, &stream), PUBLISHERS * 150);
    }
    cluster.delete_keys(&prefix);
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// note: Without a channel prefix, a message for the empty stream (the second message of a broadcast batch may have one) has an empty channel name, on which the publishing Redis broker's script does not publish: the broker hands the message to its broadcaster, with its offset, as without publishing. Before, the message was stored and reached no server. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_publishing_redis_broker_hands_a_message_without_a_channel_name_to_its_broadcaster() {
    rb::rust_only();
    let scope = services::redis().scope("emptychan");
    let recorder = rb::Recorder::new();
    let broker = rb::new_broker(&scope, &Config::new(), Some(recorder.clone())).publishing();
    broker.start().expect("start");

    let empty = StreamMessage { stream: String::new(), data: "\"x\"".into(), ..Default::default() };
    broker.handle_broadcast(&empty).expect("broadcast");

    let handed: Vec<(String, u64)> = recorder.messages().into_iter().map(|m| (m.stream, m.offset)).collect();
    assert_eq!(vec![(String::new(), 1)], handed);
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// note: With a channel prefix (`[redis_pubsub] channel_prefix`), the publishing Redis broker's script publishes each message it stores on `<prefix>:<stream>`, the Go encoding with offset and epoch, and nothing on the stream's bare name (a marker published there afterwards is the first message there). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_publishing_redis_broker_publishes_under_the_channel_prefix() {
    rb::rust_only();
    let scope = services::redis().scope("chanpfxpub");
    let stream = scope.name("s");
    let prefix = scope.name("app");
    let mut prefixed = scope.subscriber(&format!("{prefix}:{stream}")).expect("subscriber");
    let mut bare = scope.subscriber(&stream).expect("subscriber");
    let broker = rb::new_broker(&scope, &Config::new(), None).publishing().channel_prefix(&prefix);
    broker.start().expect("start");

    broker.handle_broadcast(&msg(&stream, 0, 0)).expect("broadcast");
    assert_eq!(vec![1], published_offsets(&published(&mut prefixed, 1), &stream));
    scope.publish(&stream, "marker").expect("PUBLISH");
    assert_eq!(vec![b"marker".to_vec()], published(&mut bare, 1), "nothing on the bare channel");
}

/// A Redis pub/sub handler that drops what it is given.
struct Dropping;

impl cabby_core::pubsub::Handler for Dropping {
    fn broadcast(&self, _: &StreamMessage) {}
    fn execute_remote_command(&self, _: &RemoteCommandMessage) {}
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Subscribe_-_Broadcast
/// note: Deviation D-194: a publishing Redis broker whose broadcaster is Redis pub/sub's subscriber stores a broadcast to a stream named like pub/sub's internal channel or the legacy Redis broadcaster's channel and publishes nothing there from its script (a marker published there afterwards is the first message there); an ordinary stream's message is published exactly once. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d194_a_publishing_redis_broker_publishes_nothing_on_pubsub_channels() {
    rb::rust_only();
    let scope = services::redis().scope("refusedpub");
    let (internal, broadcaster, chat) = (scope.name("internal"), scope.name("bcast"), scope.name("chat"));
    let mut redis = cabby_server::redis::RedisConfig::new();
    redis.url = scope.url();
    let config =
        cabby_server::pubsub::RedisConfig { channel: internal.clone(), redis: Some(redis), ..Default::default() };
    let pubsub = cabby_server::pubsub::RedisSubscriber::new(Arc::new(Dropping), &config)
        .expect("subscriber")
        .with_broadcast_channel(&broadcaster);
    let mut watched: Vec<RespConn> =
        [&internal, &broadcaster, &chat].iter().map(|c| scope.subscriber(c).expect("subscriber")).collect();
    let broker = rb::new_broker(&scope, &Config::new(), Some(Arc::new(pubsub))).publishing();
    broker.start().expect("start");

    for stream in [&internal, &broadcaster, &chat] {
        broker.handle_broadcast(&msg(stream, 0, 0)).expect("broadcast");
        assert_eq!(Some(1), broker.peak(stream).expect("peak").map(|m| m.offset), "{stream} stored");
    }
    for (conn, channel) in watched.iter_mut().zip([&internal, &broadcaster]) {
        scope.publish(channel, "marker").expect("PUBLISH");
        assert_eq!(vec![b"marker".to_vec()], published(conn, 1), "nothing from the script on {channel}");
    }
    let chat_conn = &mut watched[2];
    assert_eq!(vec![1], published_offsets(&published(chat_conn, 1), &chat));
    scope.publish(&chat, "marker").expect("PUBLISH");
    assert_eq!(vec![b"marker".to_vec()], published(chat_conn, 1), "one publication on {chat}");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// note: With a channel prefix, the documented ACL (`ACL_COMMANDS`, keys under the key prefix, `acl_channels(<channel prefix>)`: the channels under the prefix) lets a publishing broker store and publish; a user limited to the stream's bare channel can't, and the broadcast is not stored (Redis 7 and later check the permission before the script writes). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_publishing_redis_broker_with_a_channel_prefix_needs_the_channels_under_it() {
    rb::rust_only();
    let scope = services::redis().scope("chanpfxacl");
    let stream = scope.name("s");
    let prefix = scope.name("app");
    let attempt = |channels: &str| {
        let user = format!("{}_{}", scope.prefix, channels.len());
        let keys = format!("~{}:*", scope.prefix);
        let mut acl = vec!["ACL", "SETUSER", &user, "reset", "on", ">pw", &keys, "resetchannels", channels];
        acl.extend(rb::ACL_COMMANDS.split(' '));
        scope.command(&acl).expect("ACL SETUSER");
        let url = format!("redis://{user}:pw@{}/", services::redis().addr());
        let result = rb::try_new_broker(&url, &Config::new(), &rb::options(&scope), None, None).and_then(|broker| {
            let broker = broker.publishing().channel_prefix(&prefix);
            broker.start()?;
            broker.handle_broadcast(&msg(&stream, 0, 0))?;
            Ok(broker.peak(&stream)?.map(|m| m.offset))
        });
        let _ = scope.command(&["CLIENT", "KILL", "USER", &user]);
        let _ = scope.command(&["ACL", "DELUSER", &user]);
        result
    };
    let mut subscriber = scope.subscriber(&format!("{prefix}:{stream}")).expect("subscriber");
    assert_eq!(Ok(Some(1)), attempt(&rb::acl_channels(&prefix)), "with the channels under the prefix");
    assert_eq!(1, published(&mut subscriber, 1).len());
    let denied = attempt(&format!("&{stream}")).expect_err("with the bare channel only");
    assert!(denied.message.contains("failed to add message to Redis stream"), "{denied}");
    assert_eq!(Some(1), rb::new_broker(&scope, &Config::new(), None).peak(&stream).ok().flatten().map(|m| m.offset));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// regression-for: redis/config_test.go#TestCluster
/// note: With a channel prefix on a real three-node Redis Cluster, the publishing Redis broker's script publishes on `<prefix>:<stream>` from the stream's node, and a subscriber to that channel on every node gets the message (Redis Cluster forwards it). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_publishing_redis_broker_with_a_channel_prefix_on_a_redis_cluster() {
    rb::rust_only();
    let cluster = services::redis_cluster();
    let key_prefix = services::unique("chanpfxcluster");
    let stream = format!("{key_prefix}:s");
    let channel = format!("{key_prefix}:app:{stream}");
    let mut subscribers: Vec<RespConn> =
        cluster.nodes().iter().map(|n| cluster.subscriber(*n, &channel).expect("subscriber")).collect();
    let options = rb::RedisBrokerConfig { key_prefix: key_prefix.clone(), ..rb::RedisBrokerConfig::new() };
    let broker = rb::try_new_broker(&cluster.url, &Config::new(), &options, None, None)
        .expect("broker")
        .publishing()
        .channel_prefix(&format!("{key_prefix}:app"));
    broker.start().expect("start");

    broker.handle_broadcast(&msg(&stream, 0, 0)).expect("broadcast");
    for subscriber in &mut subscribers {
        assert_eq!(vec![1], published_offsets(&published(subscriber, 1), &stream));
    }
    cluster.delete_keys(&key_prefix);
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_NATS/Subscribe_+_History
/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// note: Deviation D-144: 16 threads broadcast 1600 messages to one stream of the NATS broker (JetStream) with a recording broadcaster; it gets offsets 1 to 1600 in order. not_observable on Go: the live order of concurrent broadcasts varies from run to run.
#[test]
fn deviation_d144_nats_broker_hands_over_in_offset_order() {
    order::rust_only();
    let server = NatsServer::start();
    let mut nats = cabby_core::broker::NatsConfig::new();
    nats.servers = server.url();
    let recorder = Arc::new(OrderRecorder::new());
    let broker = cabby_core::broker::Nats::new(Some(recorder.clone()), &Config::new(), &nats);
    broker.start().expect("start");
    broker.ready(Duration::from_secs(10)).expect("JetStream ready");
    broadcast_concurrently(&broker, "s", 100);
    order::assert_all_in_offset_order("NATS broker", &recorder.offsets("s"), PUBLISHERS * 100);
    broker.shutdown().expect("shutdown");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-144: 16 threads broadcast 1600 messages to one stream of the Postgres broker with a recording broadcaster; it gets offsets 1 to 1600 in order. not_observable on Go: AnyCable has no Postgres broker (D-071).
#[test]
fn deviation_d144_postgres_broker_hands_over_in_offset_order() {
    cabby_testkit::postgres::rust_only();
    let scope = PgScope::new("d144");
    let recorder = Arc::new(OrderRecorder::new());
    let broker = PostgresBroker::new(Some(recorder.clone()), &Config::new(), &scope.plain_config(), Metrics::none())
        .expect("PostgresBroker::new");
    broker.start().expect("start");
    broadcast_concurrently(&broker, "s", 100);
    order::assert_all_in_offset_order("Postgres broker", &recorder.offsets("s"), PUBLISHERS * 100);
    broker.shutdown().expect("shutdown");
}
