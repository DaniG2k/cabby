//! upstream file: redis/streamer_test.go
//!
//! Real Redis at `CABBY_TEST_REDIS_URL` (required; upstream skips without Redis).
//! Upstream uses the fixed stream `__test__` (destroying group `__tg__` in
//! `init`); here the stream is unique per test, so no cleanup of earlier runs is
//! needed. Test-side publishing and consumer counting use the testkit's own
//! Redis connection, and consumers are counted per ACL user (upstream counts
//! `cmd=xreadgroup` across all clients of the server).

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use cabby_testkit::reference::redis::{Config, StreamCollector, Streamer};
use cabby_testkit::services::{self, RedisScope, Resp};
use cabby_testkit::{Backend, backend};

const GROUP: &str = "__tg__";
/// Upstream `<-streamer.Ready()` has no deadline.
const READY: Duration = Duration::from_secs(10);
/// Upstream `drainStream(..., 2*time.Second)`.
const DRAIN: Duration = Duration::from_secs(2);
/// Upstream `require.Eventuallyf(..., 3*time.Second, 200*time.Millisecond)`.
const CONSUMERS: Duration = Duration::from_secs(3);

/// `defer streamer.Shutdown(...)`; skipped while a Rust stub is unwinding.
struct ShutdownGuard<'a>(&'a Streamer);

impl Drop for ShutdownGuard<'_> {
    fn drop(&mut self) {
        if backend() == Backend::Go || !std::thread::panicking() {
            let _ = self.0.shutdown();
        }
    }
}

fn config_for(url: String) -> cabby_server::redis::RedisConfig {
    let mut rconfig = Config::new();
    rconfig.url = url;
    rconfig.config()
}

fn setup() -> (RedisScope, String, cabby_server::redis::RedisConfig) {
    let mut scope = services::redis().scope("streamer");
    // Each XADD returns once a running consumer has read the entry: upstream
    // starts a second streamer right after adding entries for the first one,
    // and the second could otherwise read an entry first.
    scope.await_stream_delivery(DRAIN);
    let stream = scope.name("__test__");
    let rconfig = config_for(scope.url());
    (scope, stream, rconfig)
}

mod test_streamer {
    use super::*;

    const BLOCK_MS: i64 = 500;

    /// upstream: redis/streamer_test.go#TestStreamer/Handles_incoming_messages
    /// upstream: redis/streamer_test.go#TestStreamer
    #[test]
    fn handles_incoming_messages() {
        let (scope, stream, rconfig) = setup();
        let received = StreamCollector::new();

        let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, BLOCK_MS);

        streamer.start().expect("Start");
        let _guard = ShutdownGuard(&streamer);

        assert!(streamer.wait_ready(READY), "streamer not ready within {READY:?}");

        scope.xadd(&stream, "payload", "testo").expect("XADD");

        let messages = received.drain(1, DRAIN);
        assert_eq!(1, messages.len(), "haven't received 1 messages on time");

        let msg = &messages[0];

        assert_eq!(Some("testo"), msg.get("payload").map(String::as_str));
    }

    /// upstream: redis/streamer_test.go#TestStreamer/With_multiple_subscribers
    /// upstream: redis/streamer_test.go#TestStreamer
    #[test]
    fn with_multiple_subscribers() {
        let (scope, stream, rconfig) = setup();
        let received = StreamCollector::new();

        let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, BLOCK_MS);
        streamer.start().expect("Start");
        let _guard = ShutdownGuard(&streamer);

        let streamer2 = Streamer::new(&stream, GROUP, &rconfig, &received, BLOCK_MS);
        streamer2.start().expect("Start");
        let _guard2 = ShutdownGuard(&streamer2);

        assert!(streamer.wait_ready(READY), "streamer not ready within {READY:?}");
        assert!(streamer2.wait_ready(READY), "streamer2 not ready within {READY:?}");

        scope.xadd(&stream, "payload", "123_test").expect("XADD");
        scope.xadd(&stream, "payload", "124_test").expect("XADD");
        scope.xadd(&stream, "payload", "125_test").expect("XADD");

        let messages = received.drain(3, DRAIN);
        assert_eq!(3, messages.len(), "haven't received 3 messages on time");
    }
}

/// upstream: redis/streamer_test.go#TestStreamerAcksClaims
///
/// The handler closes the first streamer's client when it gets payload "2", so
/// that entry is never acknowledged and the second streamer must claim it.
/// Each streamer connects as its own ACL user so consumers can be counted per
/// streamer.
/// note: upstream closes the unexported `streamer.client` and sets `reconnectAttempt = MaxReconnectAttempts + 1`; here the handler calls the exported `Client().Close()` and streamer 1's config has `MaxReconnectAttempts = 0`, which makes `maybeReconnect` give up the same way. Upstream's `initClient()` before waiting is implied by the reader starting.
#[test]
fn test_streamer_acks_claims() {
    const BLOCK_MS: i64 = 100;

    let (mut scope, stream, mut rconfig) = setup();
    // Upstream: `streamer.reconnectAttempt = rconfig.MaxReconnectAttempts + 1`.
    rconfig.max_reconnect_attempts = 0;
    let (user2, url2) = scope.extra_user("second");
    let rconfig2 = config_for(url2);

    let received = StreamCollector::new();

    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, BLOCK_MS);
    received.close_client_on_payload(&streamer, "2");

    streamer.start().expect("Start");
    let _guard = ShutdownGuard(&streamer);

    scope.wait_clients_with_cmd(scope.user(), "xreadgroup", 1, CONSUMERS).expect("No stream consumer were created");

    scope.xadd(&stream, "payload", "1").expect("XADD");
    scope.xadd(&stream, "payload", "2").expect("XADD");

    let streamer2 = Streamer::new(&stream, GROUP, &rconfig2, &received, BLOCK_MS);
    streamer2.start().expect("Start");
    let _guard2 = ShutdownGuard(&streamer2);

    scope.wait_clients_with_cmd(&user2, "xreadgroup", 1, CONSUMERS).expect("No stream consumer were created");

    let messages = received.drain(3, DRAIN);
    assert_eq!(3, messages.len(), "haven't received 3 messages on time");

    let payload = |i: usize| messages[i].get("payload").cloned().unwrap_or_default();
    assert_eq!("1", payload(0));
    assert_eq!("2", payload(1));
    // We haven't acked the last message within the first streamer,
    // so the second one must have picked it up
    assert_eq!("2", payload(2));
}

/// Entries added to `stream` for `GROUP` before any streamer runs (the group
/// is created at `$` first), with payloads `"0"`, `"1"`, ...
fn backlog(scope: &RedisScope, stream: &str, entries: usize) {
    scope.command(&["XGROUP", "CREATE", stream, GROUP, "$", "MKSTREAM"]).expect("XGROUP CREATE");
    for i in 0..entries {
        scope.xadd(stream, "payload", &i.to_string()).expect("XADD");
    }
}

/// `XPENDING stream GROUP`: the number of entries delivered and not acknowledged.
fn pending(scope: &RedisScope, stream: &str) -> i64 {
    let summary = scope.command(&["XPENDING", stream, GROUP]).expect("XPENDING");
    summary.items().first().and_then(|n| n.as_int()).unwrap_or(-1)
}

/// regression-for: redis/streamer_test.go#TestStreamerAcksClaims
/// note: Deviation D-109: a backlog is read 1000 entries at a time. The handler closes the client on the first entry, so the streamer stops after its first read and the pending list holds what that read took (upstream: the whole backlog). The first entry's acknowledgement then fails, which ends the batch (D-188; upstream handles the rest of the read without acknowledging it).
#[test]
fn deviation_d109_a_backlog_is_read_in_batches() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: AnyCable reads without COUNT, so one read takes the whole backlog (D-109)");
    }
    const BACKLOG: usize = 2500;
    let scope = services::redis().scope("streamer");
    let stream = scope.name("__test__");
    let mut rconfig = config_for(scope.url());
    rconfig.max_reconnect_attempts = 0;
    backlog(&scope, &stream, BACKLOG);

    let received = StreamCollector::new();
    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, 100);
    received.close_client_on_payload(&streamer, "0");
    streamer.start().expect("Start");
    let _guard = ShutdownGuard(&streamer);

    let first = received.drain(1, DRAIN);
    assert_eq!(1, first.len(), "the backlog was not read");
    let taken = pending(&scope, &stream);
    // Entries handled after the first: none, the failed acknowledgement
    // ends the batch (D-188).
    let rest = received.drain(BACKLOG, Duration::from_millis(500));

    assert_eq!(1000, taken, "entries the first read took");
    assert_eq!(0, rest.len(), "entries handled after the first");
}

/// IDs of `user`'s connections (`CLIENT LIST`).
fn client_ids(scope: &RedisScope, user: &str) -> Vec<String> {
    let list = scope.command(&["CLIENT", "LIST"]).expect("CLIENT LIST").as_text().unwrap_or_default();
    list.lines()
        .filter(|l| l.split(' ').any(|kv| kv.strip_prefix("user=") == Some(user)))
        .filter_map(|l| l.split(' ').find_map(|kv| kv.strip_prefix("id=")).map(str::to_owned))
        .collect()
}

/// Field `name` of an `XINFO` entry (a flat list of names and values).
fn info_field<'a>(entry: &'a Resp, name: &str) -> Option<&'a Resp> {
    entry.items().chunks(2).find(|kv| kv[0].as_text().as_deref() == Some(name)).and_then(|kv| kv.get(1))
}

fn group_exists(scope: &RedisScope, stream: &str) -> bool {
    let Ok(groups) = scope.command(&["XINFO", "GROUPS", stream]) else { return false };
    groups.items().iter().any(|g| info_field(g, "name").and_then(Resp::as_text).as_deref() == Some(GROUP))
}

/// `GROUP`'s consumers, with the number of entries pending for each (`XINFO CONSUMERS`).
fn consumers(scope: &RedisScope, stream: &str) -> Vec<(String, i64)> {
    let reply = scope.command(&["XINFO", "CONSUMERS", stream, GROUP]).expect("XINFO CONSUMERS");
    reply
        .items()
        .iter()
        .map(|c| {
            let name = info_field(c, "name").and_then(Resp::as_text).unwrap_or_default();
            (name, info_field(c, "pending").and_then(Resp::as_int).unwrap_or(-1))
        })
        .collect()
}

/// The consumer that leaves an entry pending in [`left_pending`].
const EXITED: &str = "exited";

/// Adds one entry (payload `"left"`) to `stream`, which consumer [`EXITED`]
/// of `GROUP` reads and never acknowledges, as a consumer that exits after
/// a read: it stays in the group with the entry pending. Returns its ID.
fn left_pending(scope: &RedisScope, stream: &str) -> String {
    backlog(scope, stream, 0);
    let id = scope.xadd(stream, "payload", "left").expect("XADD");
    scope.command(&["XREADGROUP", "GROUP", GROUP, EXITED, "COUNT", "1", "STREAMS", stream, ">"]).expect("XREADGROUP");
    id
}

/// regression-for: redis/streamer_test.go#TestStreamer/Handles_incoming_messages
/// note: Deviation D-111: a value of another type at the stream key makes every group creation fail on a connection that opens. Each attempt opens a connection, which stays open until the next one: within 1.5 s the streamer opens two, the second 250 ms after the first and the third 2 to 4 s later (upstream: one every 250 ms). Then the key is deleted, and the next attempt creates the group; the test waits for it before the shutdown, as upstream's reader stops only while it reads (and its `Shutdown` holds the client lock that a reconnect waits for).
#[test]
fn deviation_d111_failing_commands_are_retried_less_and_less_often() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: AnyCable retries a failing command every 250 ms (D-111)");
    }
    let scope = services::redis().scope("streamer");
    let stream = scope.name("__test__");
    let rconfig = config_for(scope.url());
    scope.command(&["SET", &stream, "not a stream"]).expect("SET");

    let received = StreamCollector::new();
    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, 100);
    streamer.start().expect("Start");
    let _guard = ShutdownGuard(&streamer);

    let mut connections = BTreeSet::new();
    let until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < until {
        connections.extend(client_ids(&scope, scope.user()));
        // Sampling: a connection is open for at least 250 ms.
        std::thread::sleep(Duration::from_millis(20));
    }
    scope.command(&["DEL", &stream]).expect("DEL");
    // The next attempt, 2 to 4 s after the second, creates the group.
    let recovered = services::wait_until("group created after the key was deleted", Duration::from_secs(5), || {
        group_exists(&scope, &stream).then_some(())
    });

    assert_eq!(2, connections.len(), "connections opened within 1.5 s: {connections:?}");
    recovered.unwrap_or_else(|e| panic!("{e}"));
}

/// regression-for: redis/streamer_test.go#TestStreamer/Handles_incoming_messages
/// note: Deviation D-147: with a block time of 0 (`--redisx_read_block_milliseconds=0`) the connection has no response timeout and each read blocks for 2 s (D-191): the streamer keeps the connection it reads on for 12 s and handles an entry added then (Cabby 0.5.9 gave a read at most the block time plus 10 s and reconnected every 10 s); shutdown ends the read and removes the consumer within 2 s. The 12 s are an inherent window: nothing is expected to happen in it.
/// note: not_observable on Go: its Shutdown waits for the reader, which waits in a read without a limit until an entry arrives.
#[test]
fn deviation_d147_a_read_without_a_time_limit_keeps_its_connection() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: Go's Shutdown waits for a read that blocks without a limit");
    }
    let (scope, stream, rconfig) = setup();
    let received = StreamCollector::new();
    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, 0);
    streamer.start().expect("Start");
    let guard = ShutdownGuard(&streamer);
    assert!(streamer.wait_ready(READY), "streamer not ready within {READY:?}");
    scope.wait_clients_with_cmd(scope.user(), "xreadgroup", 1, CONSUMERS).expect("no stream consumer");

    let before = client_ids(&scope, scope.user());
    std::thread::sleep(Duration::from_secs(12));
    let after = client_ids(&scope, scope.user());
    assert_eq!(before, after, "the streamer's connections");

    scope.xadd(&stream, "payload", "late").expect("XADD");
    let messages = received.drain(1, DRAIN);
    assert_eq!(Some("late"), messages.first().and_then(|m| m.get("payload")).map(String::as_str));

    let started = Instant::now();
    drop(guard);
    assert!(started.elapsed() < Duration::from_secs(2), "shutdown took {:?}", started.elapsed());
    let consumers = scope.command(&["XINFO", "CONSUMERS", &stream, GROUP]).expect("XINFO CONSUMERS");
    assert!(consumers.items().is_empty(), "consumers left: {consumers:?}");
}

/// regression-for: redis/streamer_test.go#TestStreamer/Handles_incoming_messages
/// note: D-111 keeps upstream's first retry: a read that fails after reads worked is retried after 250 ms. The group is deleted twice (as by a flush); each time the streamer creates it again within 1.5 s and reads what is added next.
#[test]
fn a_deleted_group_is_created_again_at_the_first_retry() {
    let (scope, stream, rconfig) = setup();
    let received = StreamCollector::new();
    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, 500);
    streamer.start().expect("Start");
    let _guard = ShutdownGuard(&streamer);
    assert!(streamer.wait_ready(READY), "streamer not ready within {READY:?}");

    for round in ["first", "second"] {
        scope.command(&["XGROUP", "DESTROY", &stream, GROUP]).expect("XGROUP DESTROY");
        services::wait_until(&format!("{round}: group created again"), Duration::from_millis(1500), || {
            group_exists(&scope, &stream).then_some(())
        })
        .unwrap_or_else(|e| panic!("{e}"));

        scope.xadd(&stream, "payload", round).expect("XADD");
        let messages = received.drain(1, DRAIN);
        assert_eq!(1, messages.len(), "{round}: haven't received 1 message on time");
        assert_eq!(Some(round), messages[0].get("payload").map(String::as_str));
    }
}

/// regression-for: redis/streamer_test.go#TestStreamerAcksClaims
/// note: Deviation D-191: with a block time of 0, each read blocks for 2 s (`BLOCK 2000`) and a claim pass runs every 2 s, also on a quiet stream. A consumer read an entry and exited without acknowledging it; a streamer with a block time of 0 starts at once, when the entry is not idle for 2 s yet, and nothing more is added: it handles the entry within 7 s (claim idle time 2 s, claim interval 2 s, one read 2 s, 1 s margin). Before, its read waited without a limit (`BLOCK 0`) and the entry waited for the next one added. At shutdown its consumer, with nothing pending, is removed; the one that exited stays.
/// note: not_observable on Go: its reads with a block time of 0 wait until an entry arrives.
#[test]
fn deviation_d191_a_quiet_stream_claims_the_entries_a_consumer_left() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: Go's reads with a block time of 0 wait until an entry arrives (D-191)");
    }
    const RECOVERY: Duration = Duration::from_secs(7);
    let scope = services::redis().scope("streamer");
    let stream = scope.name("__test__");
    let rconfig = config_for(scope.url());
    left_pending(&scope, &stream);
    let left = Instant::now();

    let received = StreamCollector::new();
    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, 0);
    streamer.start().expect("Start");
    let guard = ShutdownGuard(&streamer);

    let messages = received.drain(1, RECOVERY);
    let took = left.elapsed();
    assert_eq!(Some("left"), messages.first().and_then(|m| m.get("payload")).map(String::as_str));
    assert!(took < RECOVERY, "the entry was handled after {took:?}");

    drop(guard);
    assert_eq!(vec![(EXITED.to_owned(), 0)], consumers(&scope, &stream), "consumers after the shutdown");
}

/// regression-for: redis/streamer_test.go#TestStreamerAcksClaims
/// note: Deviation D-188: shutdown removes the consumer, in one script, only when no entry is pending for it. The test claims the entry another consumer left for the streamer's consumer (block time 0, ready), where the streamer's next claim pass would only take it once idle for 2 s, and shuts the streamer down at once: its consumer stays in the group with the entry.
/// note: not_observable on Go: its Shutdown waits for a read that blocks without a limit, then removes the consumer whatever is pending.
#[test]
fn deviation_d188_shutdown_keeps_a_consumer_with_a_pending_entry() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: Go's Shutdown waits for a read that blocks without a limit (D-147)");
    }
    let scope = services::redis().scope("streamer");
    let stream = scope.name("__test__");
    let rconfig = config_for(scope.url());
    let id = left_pending(&scope, &stream);

    let received = StreamCollector::new();
    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, 0);
    streamer.start().expect("Start");
    let guard = ShutdownGuard(&streamer);
    assert!(streamer.wait_ready(READY), "streamer not ready within {READY:?}");
    let consumer = services::wait_until("the streamer's consumer", CONSUMERS, || {
        consumers(&scope, &stream).into_iter().map(|(name, _)| name).find(|name| name != EXITED)
    })
    .unwrap_or_else(|e| panic!("{e}"));
    scope.command(&["XCLAIM", &stream, GROUP, &consumer, "0", &id]).expect("XCLAIM");

    drop(guard);
    let mut left = consumers(&scope, &stream);
    left.sort();
    let mut expected = vec![(EXITED.to_owned(), 0), (consumer, 1)];
    expected.sort();
    assert_eq!(expected, left, "consumers after the shutdown");
    assert!(received.drain(1, Duration::ZERO).is_empty(), "the claimed entry was handled");
}

/// regression-for: redis/streamer_test.go#TestStreamer/Handles_incoming_messages
/// note: Redis 6.2 started with `lua-replicate-commands no` (`CABBY_TEST_REDIS62_URL`) replicates scripts as scripts, and refuses a write after a command it counts as nondeterministic (`XPENDING`) unless the script calls `redis.replicate_commands()`. Cabby removes the consumer at shutdown with one script that runs `XPENDING`, then `XGROUP DELCONSUMER` (D-188): a streamer that handled its one entry leaves no consumer behind.
#[test]
fn shutdown_removes_a_consumer_without_pending_entries_on_redis_6_2() {
    let scope = services::redis62().scope("streamer");
    let stream = scope.name("__test__");
    let rconfig = config_for(scope.url());
    let received = StreamCollector::new();
    let streamer = Streamer::new(&stream, GROUP, &rconfig, &received, 500);
    streamer.start().expect("Start");
    let guard = ShutdownGuard(&streamer);
    assert!(streamer.wait_ready(READY), "streamer not ready within {READY:?}");

    scope.xadd(&stream, "payload", "testo").expect("XADD");
    assert_eq!(1, received.drain(1, DRAIN).len(), "haven't received 1 message on time");

    drop(guard);
    assert_eq!(Vec::<(String, i64)>::new(), consumers(&scope, &stream), "consumers after the shutdown");
}
