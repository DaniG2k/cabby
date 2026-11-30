//! Deviation D-146: the Redis, Postgres and NATS brokers tell where a
//! stream is (its epoch and newest offset, or empty) without reading a
//! message, and the pub/sub catch-up asks them only for streams that keep a
//! subscriber for `SEED_DELAY` without getting a message, in batches.
//!
//! Each broker is wrapped in a counter of the requests the catch-up makes:
//! a stream subscribed and left within the delay costs none, a stream kept
//! costs one request for one stream and no history read, a stream that gets
//! a message before the delay costs none, and a hundred streams subscribed
//! at once cost one request for all of them.
//!
//! AnyCable has no such reads, and no Redis or Postgres broker: not
//! observable on Go.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cabby_core::broker::{Broker, BrokerError, Cacheable, Config, PresenceInfoOptions, StreamPosition};
use cabby_core::common::{PresenceEvent, PresenceInfo, RemoteCommandMessage, StreamMessage};
use cabby_core::pubsub::{CatchUp, Handler, SEED_BATCH, SEED_DELAY};
use cabby_server::postgres::{Metrics, PostgresBroker};
use cabby_testkit::delivery_order as order;
use cabby_testkit::nats::NatsServer;
use cabby_testkit::postgres::PgScope;
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services;
use serde_json::Value;

/// A broker that counts what the catch-up asks of it.
struct Counting {
    inner: Arc<dyn Broker>,
    /// The number of streams in each `stream_positions` request.
    requests: Mutex<Vec<usize>>,
    /// History reads (`history_from`, `history_since`, `peak`).
    reads: AtomicUsize,
}

impl Counting {
    fn requests(&self) -> Vec<usize> {
        self.requests.lock().unwrap().clone()
    }

    fn read(&self) {
        self.reads.fetch_add(1, Ordering::SeqCst);
    }
}

impl Broker for Counting {
    fn start(&self) -> Result<(), BrokerError> {
        self.inner.start()
    }
    fn shutdown(&self) -> Result<(), BrokerError> {
        self.inner.shutdown()
    }
    fn announce(&self) -> String {
        self.inner.announce()
    }
    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        self.inner.handle_broadcast(msg)
    }
    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        self.inner.handle_command(msg)
    }
    fn subscribe(&self, stream: &str) -> String {
        self.inner.subscribe(stream)
    }
    fn unsubscribe(&self, stream: &str) -> String {
        self.inner.unsubscribe(stream)
    }
    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        self.read();
        self.inner.history_from(stream, epoch, offset)
    }
    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        self.read();
        self.inner.history_since(stream, ts)
    }
    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        self.inner.commit_session(sid, session)
    }
    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        self.inner.restore_session(sid)
    }
    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        self.inner.take_session(sid, take)
    }
    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        self.inner.touch_session(sid)
    }
    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        self.inner.delete_session(sid)
    }
    fn supports_presence(&self) -> bool {
        self.inner.supports_presence()
    }
    fn presence_add(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.inner.presence_add(stream, sid, pid, info)
    }
    fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        self.inner.presence_remove(stream, sid)
    }
    fn presence_replace(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.inner.presence_replace(stream, sid, pid, info)
    }
    fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        self.inner.presence_info(stream, opts)
    }
    fn touch_presence(&self, sid: &str) -> Result<(), BrokerError> {
        self.inner.touch_presence(sid)
    }
    fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        self.read();
        self.inner.peak(stream)
    }
    fn shares_history(&self) -> bool {
        self.inner.shares_history()
    }
    fn stream_positions(&self, streams: &[&str]) -> Result<Vec<StreamPosition>, BrokerError> {
        self.requests.lock().unwrap().push(streams.len());
        self.inner.stream_positions(streams)
    }
}

/// The node: drops what it is handed; its broker is the counted one.
struct Node(Arc<Counting>);

impl Handler for Node {
    fn broadcast(&self, _msg: &StreamMessage) {}
    fn execute_remote_command(&self, _cmd: &RemoteCommandMessage) {}
    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        Some(self.0.clone())
    }
}

/// Longer than the seed delay, with room for the request.
fn after_the_delay() {
    std::thread::sleep(SEED_DELAY + Duration::from_millis(700));
}

/// The broker reports streams that never got a message as empty, and a
/// stream with three messages at offset 3 in its epoch, in the order asked.
fn assert_positions(broker: &dyn Broker, tag: &str) {
    let stream = services::unique(tag);
    for n in 0..3 {
        let msg = StreamMessage { stream: stream.clone(), data: order::data("a", 0, n), ..Default::default() };
        broker.handle_broadcast(&msg).expect("broadcast");
    }
    let missing = services::unique(tag);
    let positions = broker.stream_positions(&[&stream, &missing]).expect("positions");
    match &positions[..] {
        [StreamPosition::At { epoch, offset: 3 }, StreamPosition::Empty] => assert!(!epoch.is_empty()),
        other => panic!("{tag}: {other:?}"),
    }
    assert_eq!(Vec::<StreamPosition>::new(), broker.stream_positions(&[]).expect("no streams"));
}

/// What the catch-up asks of `broker` for each kind of first subscription.
fn assert_seed_costs(broker: Arc<dyn Broker>, tag: &str) {
    let counting = Arc::new(Counting { inner: broker, requests: Mutex::default(), reads: AtomicUsize::new(0) });
    let catch_up = CatchUp::new(Arc::new(Node(counting.clone())), cabby_core::logger::Logger::default());
    catch_up.start();
    assert!(catch_up.is_enabled());

    // Left within the delay, and given a message before it: nothing asked.
    let left = services::unique(tag);
    catch_up.subscribed(&left);
    catch_up.unsubscribed(&left);
    let messaged = services::unique(tag);
    catch_up.subscribed(&messaged);
    catch_up.broadcast(&StreamMessage { stream: messaged, offset: 1, epoch: "e".into(), ..Default::default() });
    after_the_delay();
    assert_eq!(Vec::<usize>::new(), counting.requests(), "{tag}: a stream left or messaged costs nothing");

    // Kept: one request for one stream.
    catch_up.subscribed(&services::unique(tag));
    after_the_delay();
    assert_eq!(vec![1], counting.requests(), "{tag}: a stream kept costs one request");

    // A hundred at once: one request for all of them.
    for _ in 0..SEED_BATCH {
        catch_up.subscribed(&services::unique(tag));
    }
    after_the_delay();
    assert_eq!(vec![1, SEED_BATCH], counting.requests(), "{tag}: a hundred streams cost one request");
    assert_eq!(0, counting.reads.load(Ordering::SeqCst), "{tag}: no message is read");
    catch_up.shutdown();
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-146: the Redis broker reports a stream's position from its meta hash (one HMGET per stream, pipelined): empty before any message, the epoch and offset 3 after three; the catch-up asks for no stream left or messaged within the seed delay, one request for a stream kept, and one request for a hundred streams subscribed at once, and reads no message. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_redis_broker_positions_cost_one_small_request() {
    rb::rust_only();
    let scope = services::redis().scope("d146pos");
    let broker = Arc::new(rb::new_broker(&scope, &Config::new(), None));
    broker.start().expect("start");
    assert_positions(broker.as_ref(), &scope.name("s"));
    assert_seed_costs(broker.clone(), &scope.name("seed"));
    broker.shutdown().expect("shutdown");
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-146: as `deviation_d146_redis_broker_positions_cost_one_small_request`, with the Postgres broker (one query by primary key for all the streams asked for). not_observable on Go: AnyCable has no Postgres broker (D-071).
#[test]
fn deviation_d146_postgres_broker_positions_cost_one_small_request() {
    cabby_testkit::postgres::rust_only();
    let scope = PgScope::new("d146pos");
    let broker = Arc::new(
        PostgresBroker::new(None, &Config::new(), &scope.plain_config(), Metrics::none()).expect("PostgresBroker::new"),
    );
    broker.start().expect("start");
    assert_positions(broker.as_ref(), "d146pos");
    assert_seed_costs(broker.clone(), "d146seed");
    broker.shutdown().expect("shutdown");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// note: Deviation D-146: as `deviation_d146_redis_broker_positions_cost_one_small_request`, with the NATS broker (the last sequence of the stream's JetStream stream, one STREAM.INFO request per stream, no consumer). not_observable on Go: AnyCable's NATS broker has no such read.
#[test]
fn deviation_d146_nats_broker_positions_cost_one_small_request() {
    order::rust_only();
    let server = NatsServer::start();
    let mut nats = cabby_core::broker::NatsConfig::new();
    nats.servers = server.url();
    let broker = Arc::new(cabby_core::broker::Nats::new(None, &Config::new(), &nats));
    broker.start().expect("start");
    broker.ready(Duration::from_secs(10)).expect("JetStream ready");
    assert_positions(broker.as_ref(), "d146pos");
    assert_seed_costs(broker.clone(), "d146seed");
    broker.shutdown().expect("shutdown");
}
