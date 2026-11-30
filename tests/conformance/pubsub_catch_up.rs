//! Deviation D-146: after its pub/sub connection comes back, a server
//! delivers to its clients the messages they missed meanwhile, read from a
//! broker whose history all servers share. Two servers, A and B; B reaches
//! the pub/sub service through a fault proxy, a subscriber on B, and every
//! broadcast goes through A:
//!
//! - the proxy closes B's pub/sub connection and refuses B's reconnection
//!   attempts while A broadcasts, then lets B reconnect, and A broadcasts
//!   more right away (before B has subscribed again);
//! - once B has subscribed again, a last broadcast goes through A, and B's
//!   subscriber must have every message once, in offset order.
//!
//! With the memory broker each server keeps only its own history, so there
//! is nothing to read: B's subscriber misses what was published while B's
//! pub/sub connection was down, as before.

use std::time::Duration;

use cabby_testkit::cable_client::CableClient;
use cabby_testkit::delivery_order::{self as order, RECEIVE_DEADLINE, Received};
use cabby_testkit::fault_proxy::FaultProxy;
use cabby_testkit::postgres::PgScope;
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::sut::{ConfigFile, Sut};
use cabby_testkit::{Backend, backend};

/// Broadcasts through A while B's pub/sub connection is down, and right
/// after it may connect again.
const WHILE_DOWN: usize = 10;
const AFTER_RETURN: usize = 10;
/// How long the proxy refuses B's reconnection attempts.
const REFUSED_FOR: Duration = Duration::from_secs(1);
/// How long B's subscriber is watched for anything more.
const QUIET: Duration = Duration::from_millis(700);

/// Starts a server with HTTP broadcasts, public streams and no RPC, plus
/// `extra`, and waits for its broadcast port.
fn server(extra: &[String]) -> Sut {
    let mut args = vec!["--broadcast_adapter=http", "--norpc", "--noauth", "--public_streams"];
    args.extend(extra.iter().map(String::as_str));
    let mut sut = Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"));
    let broadcast = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    sut.process.wait_listening(broadcast, Duration::from_secs(10)).unwrap_or_else(|e| panic!("{e:#}"));
    sut
}

/// B's pub/sub connection, behind `proxy`: the bytes that tell it from B's
/// other connections, and how to tell that B has subscribed to the stream
/// again (A, with no subscriber, has not).
struct PubSubLink<'a> {
    proxy: &'a FaultProxy,
    marker: &'a [u8],
    resubscribed: Box<dyn Fn() + 'a>,
}

impl PubSubLink<'_> {
    /// Closes B's pub/sub connection and refuses its reconnection attempts.
    fn cut(&self) {
        self.proxy.refuse_new(true);
        assert!(self.proxy.close_where(self.marker) > 0, "B's pub/sub connection is open");
    }

    /// Lets B reconnect.
    fn mend(&self) {
        self.proxy.refuse_new(false);
    }
}

/// Numbered broadcasts to one stream through A.
struct Broadcasts<'a> {
    a: &'a Sut,
    stream: String,
    n: u64,
}

impl Broadcasts<'_> {
    fn send(&mut self, count: usize) {
        for _ in 0..count {
            self.n += 1;
            order::http_broadcast(self.a, &self.stream, &order::data("a", 0, self.n as usize));
        }
    }
}

/// The broadcasts `subscriber` receives up to the one numbered `last`,
/// plus anything that arrives after it within [`QUIET`].
fn receive_through(subscriber: &mut CableClient, last: u64) -> Vec<Received> {
    let mut received: Vec<Received> = Vec::new();
    while received.last().is_none_or(|r| r.data["n"].as_u64() != Some(last)) {
        let m = subscriber.receive_within(RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("message {last}: {e}"));
        if m.get("message").is_some() {
            received.push(order::received(&m));
        }
    }
    while let Ok(m) = subscriber.receive_within(QUIET) {
        if m.get("message").is_some() {
            received.push(order::received(&m));
        }
    }
    received
}

/// What B's subscriber received: the warm-up, the messages broadcast while
/// B's pub/sub connection was down and right after it came back, and the
/// last one, plus anything that arrived after them within [`QUIET`].
fn missed_while_down(a: &Sut, b: &Sut, stream: &str, link: &PubSubLink<'_>) -> Vec<Received> {
    let mut subscriber = order::cable_subscriber(b, &order::pubsub_identifier(stream));
    let mut broadcasts = Broadcasts { a, stream: stream.to_owned(), n: 0 };
    broadcasts.send(1);
    let mut received = order::receive_cable(&mut subscriber, 1);

    link.cut();
    broadcasts.send(WHILE_DOWN);
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    broadcasts.send(AFTER_RETURN);
    (link.resubscribed)();
    broadcasts.send(1);
    received.extend(receive_through(&mut subscriber, broadcasts.n));
    received
}

/// The `n` of each message B's subscriber received.
fn numbers(received: &[Received]) -> Vec<u64> {
    received.iter().map(|r| r.data["n"].as_u64().unwrap_or_default()).collect()
}

fn all_numbers() -> Vec<u64> {
    (1..=(2 + WHILE_DOWN + AFTER_RETURN) as u64).collect()
}

/// Every message once, in offset order (one origin, so one order).
fn assert_caught_up(received: &[Received]) {
    assert_eq!(all_numbers(), numbers(received), "every message once, in the order broadcast");
    order::assert_all_in_offset_order("B's subscriber", &order::offsets(received), all_numbers().len());
}

/// The warm-up and the last message only.
fn assert_missed(received: &[Received]) {
    assert_eq!(vec![1, all_numbers().len() as u64], numbers(received), "the messages broadcast meanwhile are missed");
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-146: two servers with the Redis broker and Redis pub/sub; B's pub/sub connection is closed and its reconnection refused for a second while A broadcasts 10 messages, A broadcasts 10 more as soon as B may reconnect, and one more once B has subscribed again: B's subscriber gets all 22 once, in offset order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_redis_server_delivers_what_its_clients_missed_while_pubsub_was_down() {
    let t = RedisPair::start("d146redis", &[]);
    assert_caught_up(&missed_while_down(&t.a, &t.b, &t.stream, &t.link()));
}

/// regression-for: pubsub/nats_test.go#TestNATSReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_NATS/Subscribe_+_History
/// note: Deviation D-146: as `deviation_d146_redis_server_delivers_what_its_clients_missed_while_pubsub_was_down`, with the NATS broker and NATS pub/sub (B's pub/sub connection is the one that subscribes to the internal channel): B's subscriber gets all 22 once, in offset order. Go delivers the warm-up and the last message only.
#[test]
fn deviation_d146_nats_server_delivers_what_its_clients_missed_while_pubsub_was_down() {
    let nats = services::nats();
    let proxy = FaultProxy::start(nats.addr);
    let stream = services::unique("d146nats");
    let args =
        |url: String| vec!["--broker=nats".to_owned(), "--pubsub=nats".to_owned(), format!("--nats_servers={url}")];
    let (a, b) = (server(&args(nats.url.clone())), server(&args(format!("nats://{}", proxy.addr()))));
    let resubscribed =
        || nats.monitor.wait_subscriptions(&stream, 1, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    let link = PubSubLink { proxy: &proxy, marker: b"SUB __anycable_internal__", resubscribed: Box::new(resubscribed) };
    let received = missed_while_down(&a, &b, &stream, &link);
    match backend() {
        Backend::Rust => assert_caught_up(&received),
        Backend::Go => assert_missed(&received),
    }
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-146: as `deviation_d146_redis_server_delivers_what_its_clients_missed_while_pubsub_was_down`, with the Postgres broker and Postgres pub/sub (B's LISTEN connection): B's subscriber gets all 22 once, in offset order. not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d146_postgres_server_delivers_what_its_clients_missed_while_pubsub_was_down() {
    cabby_testkit::postgres::rust_only();
    let scope = PgScope::new("d146");
    let proxy = FaultProxy::start(scope.addr());
    let config = scope.plain_config();
    let stream = services::unique("d146pg");
    let args = |url: &str| {
        vec![
            "--broker=postgres".to_owned(),
            "--pubsub=postgres".to_owned(),
            format!("--postgres_url={url}"),
            format!("--postgres_schema={}", config.schema),
            format!("--postgres_channel={}", config.channel),
        ]
    };
    let (a, b) = (server(&args(&config.url)), server(&args(&scope.url_via(proxy.addr()))));
    let listener = scope.pubsub_listener();
    let before = scope.pids(&listener);
    let resubscribed = || scope.wait_listening_again(&listener, &before);
    let link = PubSubLink { proxy: &proxy, marker: b"pubsub-listen", resubscribed: Box::new(resubscribed) };
    assert_caught_up(&missed_while_down(&a, &b, &stream, &link));
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146 (its limit): two servers with the memory broker and Redis pub/sub. Each server keeps only its own history, so nothing can be read back: B's subscriber gets the warm-up and the last message only, as on Go.
#[test]
fn deviation_d146_with_the_memory_broker_missed_messages_are_not_delivered() {
    let scope = services::redis().scope("d146memory");
    let proxy = FaultProxy::start(services::redis().addr());
    let stream = scope.name("s");
    let args =
        |url: String| vec!["--broker=memory".to_owned(), "--pubsub=redis".to_owned(), format!("--redis_url={url}")];
    let (a, b) = (server(&args(scope.url())), server(&args(scope.url_via(proxy.addr()))));
    let resubscribed = || scope.wait_numsub(&stream, 1, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    let link = PubSubLink { proxy: &proxy, marker: b"SUBSCRIBE", resubscribed: Box::new(resubscribed) };
    assert_missed(&missed_while_down(&a, &b, &stream, &link));
}

/// Two servers with the Redis broker and Redis pub/sub on one scope; B
/// reaches Redis through a fault proxy (`b_args` replace B's Redis URL when
/// given).
struct RedisPair {
    scope: RedisScope,
    proxy: FaultProxy,
    stream: String,
    a: Sut,
    b: Sut,
}

impl RedisPair {
    fn start(tag: &str, extra: &[&str]) -> Self {
        Self::start_with(tag, extra, |_, proxy| vec![format!("--redis_url={}", proxy)])
    }

    /// `b_redis(scope, proxy URL)`: B's Redis arguments.
    fn start_with(tag: &str, extra: &[&str], b_redis: impl Fn(&RedisScope, &str) -> Vec<String>) -> Self {
        rb::rust_only();
        let scope = services::redis().scope(tag);
        let proxy = FaultProxy::start(services::redis().addr());
        let common = |redis: Vec<String>| {
            let mut args = vec!["--broker=redis".to_owned(), format!("--redis_broker_key_prefix={}", scope.prefix)];
            args.extend(redis);
            args.extend(extra.iter().map(|a| (*a).to_owned()));
            args
        };
        let a = server(&common(vec![format!("--redis_url={}", scope.url())]));
        let b = server(&common(b_redis(&scope, &scope.url_via(proxy.addr()))));
        Self { stream: scope.name("s"), scope, proxy, a, b }
    }

    fn resubscribed(&self) {
        self.scope.wait_numsub(&self.stream, 1, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    }

    fn link(&self) -> PubSubLink<'_> {
        PubSubLink { proxy: &self.proxy, marker: b"SUBSCRIBE", resubscribed: Box::new(|| self.resubscribed()) }
    }

    fn broadcasts(&self) -> Broadcasts<'_> {
        Broadcasts { a: &self.a, stream: self.stream.clone(), n: 0 }
    }

    /// Waits until B has logged `line` (up to 5 s) and returns how often.
    fn logged(&self, line: &str) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let count = self.b.process.output().matches(line).count();
            if count > 0 || std::time::Instant::now() >= deadline {
                return count;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// A subscriber on B, the outage with `while_down` run while B's pub/sub
/// connection is down, and a last broadcast once B has subscribed again:
/// what the subscriber received from the cut on.
fn outage(
    t: &RedisPair,
    subscriber: &mut CableClient,
    broadcasts: &mut Broadcasts<'_>,
    while_down: impl FnOnce(&mut Broadcasts<'_>),
) -> Vec<Received> {
    let link = t.link();
    link.cut();
    while_down(broadcasts);
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    t.resubscribed();
    broadcasts.send(1);
    receive_through(subscriber, broadcasts.n)
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-146: a stream with a subscriber on B that has had no message yet (B takes the stream's position when it gets its first subscriber); 5 messages broadcast through A while B's pub/sub connection is down reach B's subscriber once it is back, before the next one. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_a_stream_quiet_until_the_outage_is_caught_up() {
    let t = RedisPair::start("d146quiet", &[]);
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    // B reads the stream's position once it has a subscriber.
    std::thread::sleep(Duration::from_millis(300));
    let mut broadcasts = t.broadcasts();
    let received = outage(&t, &mut subscriber, &mut broadcasts, |b| b.send(5));
    assert_eq!((1..=6).collect::<Vec<u64>>(), numbers(&received));
    order::assert_all_in_offset_order("B's subscriber", &order::offsets(&received), 6);
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-146: with --history_limit=5, 10 messages broadcast while B's pub/sub connection is down: B's subscriber gets the 5 the history still holds, then the next one, and B logs one warning that some missed messages are no longer in the history. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_missed_messages_no_longer_kept_are_reported_once() {
    let t = RedisPair::start("d146trim", &["--history_limit=5"]);
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    let mut broadcasts = t.broadcasts();
    broadcasts.send(1);
    order::receive_cable(&mut subscriber, 1);
    let received = outage(&t, &mut subscriber, &mut broadcasts, |b| b.send(10));
    assert_eq!(vec![7, 8, 9, 10, 11, 12], numbers(&received));
    order::assert_in_offset_order("B's subscriber", &order::offsets(&received));
    assert_eq!(1, t.logged("are no longer in the history"), "one warning:\n{}", t.b.process.output());
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
/// note: Deviation D-146: while B's pub/sub connection is down, A broadcasts 2 messages, the stream's state is deleted from Redis (as an eviction would), and A broadcasts 2 more, which get a new epoch: B's subscriber gets all 4 in order (2 in the old epoch, 2 in the new one), then the next one, and B logs one warning about the new epoch. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_an_epoch_changed_meanwhile_is_followed() {
    let t = RedisPair::start("d146epoch", &[]);
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    let mut broadcasts = t.broadcasts();
    broadcasts.send(1);
    let first = order::receive_cable(&mut subscriber, 1);
    let epoch = |r: &Received| r.epoch.clone();
    let meta = format!("{}:{{s:{}}}:meta", t.scope.prefix, t.stream);
    let received = outage(&t, &mut subscriber, &mut broadcasts, |b| {
        b.send(2);
        assert_eq!(1, t.scope.command(&["DEL", &meta]).expect("DEL").as_int().unwrap_or_default(), "{meta}");
        b.send(2);
    });
    assert_eq!(vec![2, 3, 4, 5, 6], numbers(&received));
    let old = epoch(&first[0]);
    assert_eq!(vec![old.clone(), old.clone()], received[..2].iter().map(epoch).collect::<Vec<_>>());
    assert!(received[2..].iter().all(|r| r.epoch != old && r.epoch == received[2].epoch), "{received:?}");
    assert_eq!(1, t.logged("got a new epoch"), "one warning:\n{}", t.b.process.output());
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// note: Deviation D-146: one client on B subscribed to 40 streams; 3 messages to each stream while B's pub/sub connection is down; once it is back, one more to each: every stream's messages arrive once, in offset order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_many_streams_are_caught_up() {
    const STREAMS: usize = 40;
    let t = RedisPair::start("d146many", &[]);
    let streams: Vec<String> = (0..STREAMS).map(|i| t.scope.name(&format!("s{i}"))).collect();
    let mut client = order::cable_subscriber(&t.b, &order::pubsub_identifier(&streams[0]));
    for stream in &streams[1..] {
        client.send(&serde_json::json!({"command": "subscribe", "identifier": order::pubsub_identifier(stream)}));
        let ack = client.receive_within(RECEIVE_DEADLINE).expect("subscription reply");
        assert_eq!(Some("confirm_subscription"), ack["type"].as_str(), "{ack}");
    }
    let send_all = |n: usize| {
        for stream in &streams {
            order::http_broadcast(&t.a, stream, &order::data("a", 0, n));
        }
    };
    send_all(1);
    let link = t.link();
    link.cut();
    (2..=4).for_each(send_all);
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    for stream in &streams {
        t.scope.wait_numsub(stream, 1, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    }
    send_all(5);
    let mut by_stream: std::collections::BTreeMap<String, Vec<(u64, u64)>> = std::collections::BTreeMap::new();
    let deadline = std::time::Instant::now() + RECEIVE_DEADLINE;
    while by_stream.values().map(Vec::len).sum::<usize>() < STREAMS * 5 && std::time::Instant::now() < deadline {
        let Ok(m) = client.receive_within(RECEIVE_DEADLINE) else { break };
        if m.get("message").is_some() {
            let stream = serde_json::from_str::<serde_json::Value>(m["identifier"].as_str().unwrap_or_default())
                .ok()
                .and_then(|i| i["stream_name"].as_str().map(str::to_owned))
                .unwrap_or_default();
            let r = order::received(&m);
            by_stream.entry(stream).or_default().push((r.data["n"].as_u64().unwrap_or_default(), r.offset));
        }
    }
    assert_eq!(STREAMS, by_stream.len());
    for (stream, got) in by_stream {
        assert_eq!(vec![(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)], got, "{stream}");
    }
}

/// B's broker reaches Redis through `broker_proxy`, its pub/sub through
/// the pair's proxy (a configuration file sets the pub/sub's Redis).
fn split_pair(tag: &str, broker_proxy: &FaultProxy) -> (RedisPair, ConfigFile) {
    let file = std::cell::OnceCell::new();
    let t = RedisPair::start_with(tag, &[], |scope, pubsub_url| {
        let toml = format!(
            "[redis_pubsub.Redis]\nurl = \"{pubsub_url}\"\nmax_reconnect_attempts = 5\nkeepalive_ping_interval = 30\n"
        );
        let config: &ConfigFile = file.get_or_init(|| ConfigFile::new(tag, &toml));
        vec![format!("--redis_url={}", scope.url_via(broker_proxy.addr())), config.flag()]
    });
    (t, file.into_inner().expect("the configuration file"))
}

/// The broker of B: its connections closed and new ones refused.
fn cut_broker(proxy: &FaultProxy) {
    proxy.refuse_new(true);
    assert!(proxy.close_where(b"*") > 0, "B's broker connection is open");
}

/// A subscriber on B; B's broker and pub/sub are cut while A broadcasts 5
/// messages, B's pub/sub comes back (the broker stays unreachable) and A
/// broadcasts one more. Returns the subscriber and the last number.
fn pubsub_back_without_the_broker(t: &RedisPair, broker: &FaultProxy) -> (CableClient, u64) {
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    let mut broadcasts = t.broadcasts();
    broadcasts.send(1);
    order::receive_cable(&mut subscriber, 1);
    let link = t.link();
    cut_broker(broker);
    link.cut();
    broadcasts.send(5);
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    t.resubscribed();
    broadcasts.send(1);
    (subscriber, broadcasts.n)
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146: B's broker and B's pub/sub reach Redis through separate proxies. Both are cut while A broadcasts 5 messages; B's pub/sub comes back first and A broadcasts one more, which B holds while its broker is unreachable (nothing reaches the subscriber for 1.5 s); once the broker is reachable again, within the 10 s bound, B's subscriber gets all 6 in order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_a_broker_unreachable_when_pubsub_returns_is_read_again() {
    let broker = FaultProxy::start(services::redis().addr());
    let (t, _config) = split_pair("d146retry", &broker);
    let (mut subscriber, last) = pubsub_back_without_the_broker(&t, &broker);
    let early = subscriber.receive_within(Duration::from_millis(1500));
    assert!(early.is_err(), "held while the broker is unreachable, got {early:?}");
    broker.refuse_new(false);
    assert_eq!((2..=last).collect::<Vec<u64>>(), numbers(&receive_through(&mut subscriber, last)));
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146: as `deviation_d146_a_broker_unreachable_when_pubsub_returns_is_read_again`, but the broker stays unreachable and B is stopped (SIGTERM) while it tries to read: it exits within 5 s. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_a_server_stops_during_a_catch_up() {
    let broker = FaultProxy::start(services::redis().addr());
    let (mut t, _config) = split_pair("d146stop", &broker);
    let (_subscriber, _) = pubsub_back_without_the_broker(&t, &broker);
    std::thread::sleep(Duration::from_millis(500));
    let stopping = std::time::Instant::now();
    t.b.process.stop(Duration::from_secs(20)).expect("B stops");
    let took = stopping.elapsed();
    assert!(took < Duration::from_secs(5), "stopped after {took:?}");
}
