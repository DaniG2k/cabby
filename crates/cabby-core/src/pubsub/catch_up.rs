//! Delivers what a server's clients missed while its pub/sub connection was
//! down (deviation D-146).
//!
//! A multi-node subscriber hands every stream message to the node through a
//! [`CatchUp`], which remembers, for each stream with subscribers on this
//! server, the epoch and the highest offset it handed over. When the
//! connection is lost ([`CatchUp::lost`]), those streams start holding their
//! live messages. Once the connection is back and every stream is subscribed
//! again ([`CatchUp::restored`]), each held stream is read from the broker
//! from its position, and what was read is handed over, followed by the held
//! messages that the read did not contain, in that order and under the
//! stream's lock: every message once, in offset order. The missed messages
//! reach clients as ordinary live messages.
//!
//! Holding the live messages is what makes this work: a message that arrives
//! after the resubscription is also in a read made after it, and handing it
//! over first would move the position past the messages the read still has to
//! deliver. Reading starts only once the subscriptions are active, so nothing
//! falls between the read and the live messages.
//!
//! The reads need a broker whose history all servers share
//! ([`Handler::shared_history`]); without one (the memory and SQLite brokers,
//! where each server keeps only its own history) nothing is tracked, held or
//! read. A stream that gets its first subscriber on this server takes its
//! position from the broker (its newest message), so a stream that is quiet
//! until the connection drops is caught up too.
//!
//! [`READERS`] threads read, one stream at a time each: a slow read holds
//! back its own stream only. A read that fails is tried again, with growing
//! waits, until [`CATCH_UP_DEADLINE`] after the connection came back; a
//! stream still unread then (or holding more than [`HOLD_LIMIT`] messages)
//! hands its held messages over without the missed ones. A catch-up logs one
//! line when it is done, plus one warning for the streams whose missed
//! messages are no longer all in the history (or which got a new epoch), and
//! one error for the streams that could not be read.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use super::{Activations, Handler};
use crate::broker::{Broker, BrokerError};
use crate::common::{RemoteCommandMessage, StreamMessage};
use crate::logger::Logger;
use crate::{log_debug, log_error, log_info, log_warn};

/// Streams read at the same time after the connection comes back.
pub const READERS: usize = 4;
/// How long after the connection came back a failed read is tried again.
pub const CATCH_UP_DEADLINE: Duration = Duration::from_secs(10);
/// The most live messages a stream holds while it is caught up.
pub const HOLD_LIMIT: usize = 10_000;
/// The first and the longest wait before a failed read is tried again.
const RETRY_FIRST: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(2);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A message's place in its stream, if it has one.
fn place(msg: &StreamMessage) -> Option<(&str, u64)> {
    (msg.offset > 0 && !msg.epoch.is_empty()).then_some((msg.epoch.as_str(), msg.offset))
}

/// The last message of a stream handed to this server's clients.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Position {
    /// Not known yet: the stream is not caught up.
    #[default]
    Unknown,
    /// The stream had no message when it got its first subscriber here.
    Empty,
    At {
        epoch: String,
        offset: u64,
    },
}

impl Position {
    /// Whether `msg` comes after this position (a message without a place
    /// always does, and so does one of another epoch).
    fn precedes(&self, msg: &StreamMessage) -> bool {
        match (self, place(msg)) {
            (Position::At { epoch, offset }, Some((e, o))) => e != epoch || o > *offset,
            _ => true,
        }
    }

    fn advance(&mut self, msg: &StreamMessage) {
        let Some((e, o)) = place(msg) else { return };
        match self {
            Position::At { epoch, offset } if epoch == e => *offset = (*offset).max(o),
            _ => *self = Position::At { epoch: e.to_owned(), offset: o },
        }
    }
}

/// The tracked streams, in shards so that deliveries to different streams
/// from several threads don't contend on one lock.
struct Lanes {
    shards: [RwLock<HashMap<Box<str>, Arc<Lane>>>; 32],
    hasher: RandomState,
}

impl Lanes {
    fn new() -> Self {
        Self { shards: std::array::from_fn(|_| RwLock::default()), hasher: RandomState::new() }
    }

    fn shard(&self, stream: &str) -> &RwLock<HashMap<Box<str>, Arc<Lane>>> {
        &self.shards[(self.hasher.hash_one(stream) % self.shards.len() as u64) as usize]
    }

    fn get(&self, stream: &str) -> Option<Arc<Lane>> {
        self.shard(stream).read().unwrap_or_else(PoisonError::into_inner).get(stream).cloned()
    }

    /// A new lane for `stream`; `None` when it has one.
    fn add(&self, stream: &str) -> Option<Arc<Lane>> {
        let mut shard = self.shard(stream).write().unwrap_or_else(PoisonError::into_inner);
        if shard.contains_key(stream) {
            return None;
        }
        let lane = Arc::new(Lane::default());
        shard.insert(stream.into(), Arc::clone(&lane));
        Some(lane)
    }

    fn remove(&self, stream: &str) -> Option<Arc<Lane>> {
        self.shard(stream).write().unwrap_or_else(PoisonError::into_inner).remove(stream)
    }

    fn all(&self) -> Vec<(Box<str>, Arc<Lane>)> {
        let mut all = Vec::new();
        for shard in &self.shards {
            let shard = shard.read().unwrap_or_else(PoisonError::into_inner);
            all.extend(shard.iter().map(|(s, l)| (s.clone(), Arc::clone(l))));
        }
        all
    }
}

/// One stream with subscribers on this server.
#[derive(Default)]
struct Lane(Mutex<LaneState>);

#[derive(Default)]
struct LaneState {
    position: Position,
    /// Set from the loss of the connection until the stream is caught up.
    hold: Option<Hold>,
    /// The stream has no subscribers here any more.
    removed: bool,
}

struct Hold {
    /// The catch-up that reads the stream (0: the connection is not back).
    round: u64,
    held: Vec<StreamMessage>,
}

impl LaneState {
    fn waits_for(&self, round: u64) -> bool {
        !self.removed && self.hold.as_ref().is_some_and(|h| h.round == round)
    }
}

/// How many streams had something happen, and one of them for the log.
#[derive(Default)]
struct Tally {
    count: usize,
    example: Option<Box<str>>,
}

impl Tally {
    fn add(&mut self, stream: &str) {
        self.count += 1;
        self.example.get_or_insert_with(|| stream.into());
    }

    fn example(&self) -> &str {
        self.example.as_deref().unwrap_or_default()
    }
}

#[derive(Default)]
struct Report {
    streams: usize,
    messages: usize,
    trimmed: Tally,
    new_epoch: Tally,
    failed: Tally,
    error: Option<String>,
}

/// One catch-up: the streams held when the connection came back.
struct Round {
    id: u64,
    started: Instant,
    /// After it, a failed read is not tried again.
    deadline: Instant,
    /// Streams not done yet.
    left: AtomicUsize,
    /// A read failed: after the deadline, streams are no longer read.
    failing: AtomicBool,
    report: Mutex<Report>,
}

impl Round {
    fn past_deadline(&self) -> bool {
        Instant::now() >= self.deadline
    }
}

struct Read {
    stream: Box<str>,
    lane: Arc<Lane>,
    round: Arc<Round>,
}

struct Seed {
    stream: Box<str>,
    lane: Arc<Lane>,
    /// [`Shared::generation`] when it was queued.
    generation: u64,
}

#[derive(Default)]
struct Queue {
    reads: VecDeque<Read>,
    seeds: VecDeque<Seed>,
    stopped: bool,
}

enum Job {
    Read(Read),
    Seed(Seed),
}

/// What a stream's clients missed, oldest first.
#[derive(Debug, Default, PartialEq, Eq)]
struct Missed {
    messages: Vec<StreamMessage>,
    gap: Option<Gap>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gap {
    /// Some missed messages are no longer in the history.
    Trimmed,
    /// The stream has a new epoch: the messages kept in it are handed over.
    NewEpoch,
}

struct Shared {
    node: Arc<dyn Handler>,
    log: Logger,
    broker: OnceLock<Arc<dyn Broker>>,
    /// Started with a broker to read from, and not stopped.
    enabled: AtomicBool,
    lanes: Lanes,
    queue: Mutex<Queue>,
    work: Condvar,
    /// Counts the losses of the connection: a position read before one is
    /// not used after it.
    generation: AtomicU64,
    /// Lost and not restored since.
    down: AtomicBool,
    rounds: AtomicU64,
    /// [`CATCH_UP_DEADLINE`] (shorter in tests).
    deadline: Duration,
}

/// Remembers what a subscriber handed over and delivers what was missed
/// while its connection was down (see the module docs). Hands everything to
/// the node it wraps; it is the subscriber's [`Handler`].
pub struct CatchUp {
    shared: Arc<Shared>,
}

impl CatchUp {
    /// Hands messages to `node`; nothing is tracked until [`CatchUp::start`].
    pub fn new(node: Arc<dyn Handler>, log: Logger) -> Arc<Self> {
        Self::with_deadline(node, log, CATCH_UP_DEADLINE)
    }

    fn with_deadline(node: Arc<dyn Handler>, log: Logger, deadline: Duration) -> Arc<Self> {
        Arc::new(Self {
            shared: Arc::new(Shared {
                node,
                log,
                broker: OnceLock::new(),
                enabled: AtomicBool::new(false),
                lanes: Lanes::new(),
                queue: Mutex::default(),
                work: Condvar::new(),
                generation: AtomicU64::new(0),
                down: AtomicBool::new(false),
                rounds: AtomicU64::new(0),
                deadline,
            }),
        })
    }

    /// Starts tracking when the node's broker keeps a history all servers
    /// share (once; the subscriber calls it when it starts).
    pub fn start(&self) {
        let shared = &self.shared;
        let Some(broker) = shared.node.shared_history() else { return };
        if shared.broker.set(broker).is_err() || lock(&shared.queue).stopped {
            return;
        }
        for _ in 0..READERS {
            let shared = Arc::clone(shared);
            std::thread::Builder::new()
                .name("cabby-catch-up".to_owned())
                .spawn(move || shared.work())
                .expect("failed to spawn a catch-up thread");
        }
        shared.enabled.store(true, Ordering::Release);
    }

    /// Whether streams are tracked.
    pub fn is_enabled(&self) -> bool {
        self.shared.enabled.load(Ordering::Acquire)
    }

    /// `stream` got its first subscriber on this server.
    pub fn subscribed(&self, stream: &str) {
        let shared = &self.shared;
        if !self.is_enabled() {
            return;
        }
        let Some(lane) = shared.lanes.add(stream) else { return };
        // While the connection is down, the stream's position is taken once it is back.
        if !shared.down.load(Ordering::Acquire) {
            shared.queue_seeds(vec![(stream.into(), lane)]);
        }
    }

    /// `stream` has no subscribers on this server any more.
    pub fn unsubscribed(&self, stream: &str) {
        if let Some(lane) = self.shared.lanes.remove(stream) {
            let mut st = lock(&lane.0);
            st.removed = true;
            st.hold = None;
        }
    }

    /// The connection is lost: the streams with a position hold their live
    /// messages until they are caught up.
    pub fn lost(&self) {
        let shared = &self.shared;
        if !self.is_enabled() {
            return;
        }
        shared.generation.fetch_add(1, Ordering::AcqRel);
        shared.down.store(true, Ordering::Release);
        for (_, lane) in shared.lanes.all() {
            let mut st = lock(&lane.0);
            if st.position != Position::Unknown && st.hold.is_none() {
                st.hold = Some(Hold { round: 0, held: Vec::new() });
            }
        }
    }

    /// The connection is back and every stream is subscribed again: the
    /// held streams are read from their positions (nothing happens unless
    /// the connection was lost).
    pub fn restored(&self) {
        let shared = &self.shared;
        if !self.is_enabled() || !shared.down.swap(false, Ordering::AcqRel) {
            return;
        }
        let id = shared.rounds.fetch_add(1, Ordering::AcqRel) + 1;
        let (mut held, mut unknown) = (Vec::new(), Vec::new());
        for (stream, lane) in shared.lanes.all() {
            let mut st = lock(&lane.0);
            let unknown_position = st.position == Position::Unknown;
            match &mut st.hold {
                Some(hold) => {
                    hold.round = id;
                    drop(st);
                    held.push((stream, lane));
                }
                None if unknown_position => {
                    drop(st);
                    unknown.push((stream, lane));
                }
                None => {}
            }
        }
        shared.queue_seeds(unknown);
        if held.is_empty() {
            return;
        }
        log_info!(shared.log, "pub/sub connection is back, reading the messages missed meanwhile", "streams" => held.len());
        let started = Instant::now();
        let round = Arc::new(Round {
            id,
            started,
            deadline: started + shared.deadline,
            left: AtomicUsize::new(held.len()),
            failing: AtomicBool::new(false),
            report: Mutex::default(),
        });
        let mut queue = lock(&shared.queue);
        if queue.stopped {
            return;
        }
        let reads = held.into_iter().map(|(stream, lane)| Read { stream, lane, round: Arc::clone(&round) });
        queue.reads.extend(reads);
        drop(queue);
        shared.work.notify_all();
    }

    /// Stops tracking and reading; held messages are handed over.
    pub fn shutdown(&self) {
        self.shared.stop();
    }

    #[cfg(test)]
    fn streams(&self) -> usize {
        self.shared.lanes.all().len()
    }
}

impl Drop for CatchUp {
    fn drop(&mut self) {
        self.shared.stop();
    }
}

impl Handler for CatchUp {
    /// The live path: a tracked stream's message is held while the stream
    /// is caught up, and otherwise handed over under the stream's lock.
    fn broadcast(&self, msg: &StreamMessage) {
        let shared = &self.shared;
        let lane = self.is_enabled().then(|| shared.lane(&msg.stream)).flatten();
        let Some(lane) = lane else {
            shared.node.broadcast(msg);
            return;
        };
        let mut st = lock(&lane.0);
        if let Some(hold) = &mut st.hold {
            if hold.held.len() < HOLD_LIMIT {
                hold.held.push(msg.clone());
                return;
            }
            log_warn!(shared.log, "too many live messages held while reading missed ones; delivering them without the missed messages",
                "stream" => &msg.stream, "held" => HOLD_LIMIT);
            let held = st.hold.take().map(|h| h.held).unwrap_or_default();
            shared.hand_over(&mut st, held);
        }
        st.position.advance(msg);
        shared.node.broadcast(msg);
    }

    fn execute_remote_command(&self, cmd: &RemoteCommandMessage) {
        self.shared.node.execute_remote_command(cmd);
    }

    fn activations(&self) -> Option<Arc<Activations>> {
        self.shared.node.activations()
    }

    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        self.shared.node.shared_history()
    }
}

impl Shared {
    fn lane(&self, stream: &str) -> Option<Arc<Lane>> {
        self.lanes.get(stream)
    }

    fn queue_seeds(&self, lanes: Vec<(Box<str>, Arc<Lane>)>) {
        if lanes.is_empty() {
            return;
        }
        let generation = self.generation.load(Ordering::Acquire);
        let mut queue = lock(&self.queue);
        if queue.stopped {
            return;
        }
        queue.seeds.extend(lanes.into_iter().map(|(stream, lane)| Seed { stream, lane, generation }));
        drop(queue);
        self.work.notify_all();
    }

    /// Hands `messages` over, those after the stream's position only.
    fn hand_over(&self, st: &mut LaneState, messages: Vec<StreamMessage>) -> usize {
        let mut n = 0;
        for msg in messages {
            if st.position.precedes(&msg) {
                st.position.advance(&msg);
                self.node.broadcast(&msg);
                n += 1;
            }
        }
        n
    }

    /// Ends the stream's hold for `round`: the missed messages, then the
    /// held ones the read did not contain. `None` when the stream no longer
    /// waits for this round.
    fn finish(&self, lane: &Lane, round: u64, missed: Vec<StreamMessage>) -> Option<usize> {
        let mut st = lock(&lane.0);
        if !st.waits_for(round) {
            return None;
        }
        let held = st.hold.take().map(|h| h.held).unwrap_or_default();
        let delivered = self.hand_over(&mut st, missed);
        self.hand_over(&mut st, held);
        Some(delivered)
    }

    fn work(&self) {
        loop {
            let job = {
                let mut queue = lock(&self.queue);
                loop {
                    if queue.stopped {
                        return;
                    }
                    if let Some(read) = queue.reads.pop_front() {
                        break Job::Read(read);
                    }
                    if let Some(seed) = queue.seeds.pop_front() {
                        break Job::Seed(seed);
                    }
                    queue = self.work.wait(queue).unwrap_or_else(PoisonError::into_inner);
                }
            };
            match job {
                Job::Read(read) => self.catch_up(read),
                Job::Seed(seed) => self.seed(seed),
            }
        }
    }

    /// Waits `delay`, or less if stopped; false when stopped.
    fn pause(&self, delay: Duration) -> bool {
        let queue = lock(&self.queue);
        let (queue, _) =
            self.work.wait_timeout_while(queue, delay, |q| !q.stopped).unwrap_or_else(PoisonError::into_inner);
        !queue.stopped
    }

    fn generation_is(&self, generation: u64) -> bool {
        self.generation.load(Ordering::Acquire) == generation && !self.down.load(Ordering::Acquire)
    }

    /// Takes the position of a stream that just got its first subscriber.
    fn seed(&self, Seed { stream, lane, generation }: Seed) {
        let Some(broker) = self.broker.get() else { return };
        if !self.generation_is(generation) {
            return;
        }
        let read = position(broker.as_ref(), &stream);
        let mut st = lock(&lane.0);
        // A position read across a loss of the connection may be past messages missed since.
        if st.removed || st.position != Position::Unknown || !self.generation_is(generation) {
            return;
        }
        match read {
            Ok(position) => st.position = position,
            Err(e) => {
                log_debug!(self.log, "failed to read a stream's position for pub/sub catch-up", "stream" => &*stream, "error" => e.message);
            }
        }
    }

    fn catch_up(&self, Read { stream, lane, round }: Read) {
        let Some(broker) = self.broker.get() else { return };
        let mut delay = RETRY_FIRST;
        let outcome = loop {
            let from = {
                let st = lock(&lane.0);
                if !st.waits_for(round.id) {
                    break None;
                }
                st.position.clone()
            };
            if round.failing.load(Ordering::Acquire) && round.past_deadline() {
                break Some(Err(BrokerError { message: "gave up after the deadline".to_owned() }));
            }
            match read(broker.as_ref(), &stream, &from) {
                Ok(missed) => break Some(Ok(missed)),
                Err(e) => {
                    round.failing.store(true, Ordering::Release);
                    if Instant::now() + delay >= round.deadline || !self.pause(delay) {
                        break Some(Err(e));
                    }
                    delay = (delay * 2).min(RETRY_MAX);
                }
            }
        };
        let (missed, result) = match outcome {
            None => (Vec::new(), None),
            Some(Ok(Missed { messages, gap })) => (messages, Some(Ok(gap))),
            Some(Err(e)) => (Vec::new(), Some(Err(e))),
        };
        let delivered = self.finish(&lane, round.id, missed);
        {
            let mut report = lock(&round.report);
            match (delivered, result) {
                (Some(n), Some(Ok(gap))) => {
                    report.streams += 1;
                    report.messages += n;
                    match gap {
                        Some(Gap::Trimmed) => report.trimmed.add(&stream),
                        Some(Gap::NewEpoch) => report.new_epoch.add(&stream),
                        None => {}
                    }
                }
                (Some(_), Some(Err(e))) => {
                    report.failed.add(&stream);
                    report.error.get_or_insert(e.message);
                }
                _ => {}
            }
        }
        if round.left.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.report(&round);
        }
    }

    /// Logs what a catch-up did, once it is done.
    fn report(&self, round: &Round) {
        let r = lock(&round.report);
        let took = i64::try_from(round.started.elapsed().as_millis()).unwrap_or(i64::MAX);
        log_info!(self.log, "delivered the messages missed while pub/sub was disconnected",
            "streams" => r.streams, "messages" => r.messages, "took_ms" => took);
        if r.trimmed.count > 0 {
            log_warn!(self.log, "some messages missed while pub/sub was disconnected are no longer in the history, the rest were delivered (raise --history_limit or --history_ttl to keep more)",
                "streams" => r.trimmed.count, "stream" => r.trimmed.example());
        }
        if r.new_epoch.count > 0 {
            log_warn!(self.log, "streams got a new epoch while pub/sub was disconnected, the messages kept in it were delivered",
                "streams" => r.new_epoch.count, "stream" => r.new_epoch.example());
        }
        if r.failed.count > 0 {
            log_error!(self.log, "failed to read the messages missed while pub/sub was disconnected, they were not delivered",
                "streams" => r.failed.count, "stream" => r.failed.example(), "error" => r.error.clone().unwrap_or_default());
        }
    }

    /// Stops the readers and hands every held message over.
    fn stop(&self) {
        self.enabled.store(false, Ordering::Release);
        {
            let mut queue = lock(&self.queue);
            if queue.stopped {
                return;
            }
            queue.stopped = true;
            queue.reads.clear();
            queue.seeds.clear();
        }
        self.work.notify_all();
        for (_, lane) in self.lanes.all() {
            let mut st = lock(&lane.0);
            if let Some(hold) = st.hold.take() {
                self.hand_over(&mut st, hold.held);
            }
        }
    }
}

/// Where `stream` is now: its newest message ([`Broker::peak`], or the last
/// kept one for a broker whose `peak` tells nothing, as NATS).
fn position(broker: &dyn Broker, stream: &str) -> Result<Position, BrokerError> {
    let newest = match broker.peak(stream)? {
        Some(msg) => Some(msg),
        None => broker.history_since(stream, 0)?.and_then(|mut kept| kept.pop()),
    };
    let mut position = Position::Empty;
    if let Some(msg) = newest.filter(|m| place(m).is_some()) {
        position.advance(&msg);
    }
    Ok(position)
}

/// Reads what came after `from` in `stream`.
fn read(broker: &dyn Broker, stream: &str, from: &Position) -> Result<Missed, BrokerError> {
    let kept = || broker.history_since(stream, 0).map(Option::unwrap_or_default);
    match from {
        Position::Unknown => Ok(Missed::default()),
        Position::Empty => Ok(Missed { messages: kept()?, gap: None }),
        Position::At { epoch, offset } => match broker.history_from(stream, epoch, *offset) {
            Ok(messages) => Ok(Missed { messages, gap: None }),
            // The position is no longer in the history (trimmed, expired, or
            // another epoch): what is left.
            Err(_) => left_after(kept()?, epoch, *offset, || broker.peak(stream)),
        },
    }
}

/// The messages of `kept` (every kept message, oldest first, each with its
/// epoch) after (`epoch`, `offset`): the later ones of that epoch, then every
/// message after the last one of it (a newer epoch). `peak` tells, when
/// nothing of the epoch is kept, whether messages after the position existed.
fn left_after(
    mut kept: Vec<StreamMessage>,
    epoch: &str,
    offset: u64,
    peak: impl FnOnce() -> Result<Option<StreamMessage>, BrokerError>,
) -> Result<Missed, BrokerError> {
    let last_of_epoch = kept.iter().rposition(|m| m.epoch == epoch);
    let newer = kept.split_off(last_of_epoch.map_or(0, |i| i + 1));
    let mut messages: Vec<StreamMessage> = kept.into_iter().filter(|m| m.epoch == epoch && m.offset > offset).collect();
    let trimmed = messages.first().is_some_and(|m| m.offset > offset + 1);
    let gap = if !newer.is_empty() {
        Some(Gap::NewEpoch)
    } else if trimmed {
        Some(Gap::Trimmed)
    } else if last_of_epoch.is_none() {
        match peak()? {
            Some(p) if p.epoch == epoch && p.offset > offset => Some(Gap::Trimmed),
            Some(p) if !p.epoch.is_empty() && p.epoch != epoch => Some(Gap::NewEpoch),
            _ => None,
        }
    } else {
        None
    };
    messages.extend(newer);
    Ok(Missed { messages, gap })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use serde_json::Value;

    use super::*;
    use crate::broker::{Cacheable, Config, Memory, PresenceInfoOptions, SystemClock};
    use crate::common::{PresenceEvent, PresenceInfo};

    fn msg(epoch: &str, offset: u64) -> StreamMessage {
        StreamMessage { stream: "s".into(), epoch: epoch.into(), offset, ..Default::default() }
    }

    fn places(missed: &Missed) -> Vec<(String, u64)> {
        missed.messages.iter().map(|m| (m.epoch.clone(), m.offset)).collect()
    }

    fn no_peak() -> Result<Option<StreamMessage>, BrokerError> {
        panic!("not read")
    }

    #[test]
    fn a_position_follows_the_highest_offset_of_its_epoch() {
        let mut p = Position::Unknown;
        assert!(p.precedes(&msg("e", 1)));
        p.advance(&msg("e", 3));
        assert_eq!(Position::At { epoch: "e".into(), offset: 3 }, p);
        p.advance(&msg("e", 2));
        assert_eq!(Position::At { epoch: "e".into(), offset: 3 }, p, "a lower offset does not move it back");
        assert!(!p.precedes(&msg("e", 3)) && p.precedes(&msg("e", 4)) && p.precedes(&msg("f", 1)));
        p.advance(&msg("f", 1));
        assert_eq!(Position::At { epoch: "f".into(), offset: 1 }, p, "another epoch replaces it");
        p.advance(&StreamMessage::default());
        assert_eq!(Position::At { epoch: "f".into(), offset: 1 }, p, "a message without a place leaves it");
        assert!(p.precedes(&StreamMessage::default()));
    }

    #[test]
    fn what_is_left_of_the_epoch_after_the_position() {
        let kept = vec![msg("e", 5), msg("e", 6), msg("e", 7)];
        let missed = left_after(kept, "e", 5, no_peak).unwrap();
        assert_eq!(vec![("e".to_owned(), 6), ("e".to_owned(), 7)], places(&missed));
        assert_eq!(None, missed.gap);
    }

    #[test]
    fn missed_messages_no_longer_kept_are_a_gap() {
        let missed = left_after(vec![msg("e", 8), msg("e", 9)], "e", 5, no_peak).unwrap();
        assert_eq!(vec![("e".to_owned(), 8), ("e".to_owned(), 9)], places(&missed));
        assert_eq!(Some(Gap::Trimmed), missed.gap);

        let peak = || Ok(Some(msg("e", 9)));
        let missed = left_after(Vec::new(), "e", 5, peak).unwrap();
        assert_eq!(
            (Vec::new(), Some(Gap::Trimmed)),
            (places(&missed), missed.gap),
            "nothing kept, but offset 9 existed"
        );
        let missed = left_after(Vec::new(), "e", 5, || Ok(None)).unwrap();
        assert_eq!(Missed::default(), missed, "nothing kept, nothing known");
    }

    #[test]
    fn a_new_epoch_follows_the_rest_of_the_old_one() {
        let kept = vec![msg("old", 9), msg("e", 5), msg("e", 6), msg("f", 7), msg("f", 8)];
        let missed = left_after(kept, "e", 5, no_peak).unwrap();
        let expected: Vec<(String, u64)> = [("e", 6), ("f", 7), ("f", 8)].map(|(e, o)| (e.to_owned(), o)).into();
        assert_eq!(expected, places(&missed));
        assert_eq!(Some(Gap::NewEpoch), missed.gap);

        let missed = left_after(vec![msg("f", 1), msg("f", 2)], "e", 5, no_peak).unwrap();
        assert_eq!(vec![("f".to_owned(), 1), ("f".to_owned(), 2)], places(&missed), "nothing of the old epoch is kept");
        assert_eq!(Some(Gap::NewEpoch), missed.gap);
    }

    // --- A catch-up against a memory broker standing in for a shared one ---

    /// The memory broker, with reads that can fail, or wait for the test,
    /// and are counted.
    struct SharedBroker {
        memory: Memory,
        failures: AtomicUsize,
        blocked: Mutex<HashSet<String>>,
        unblocked: Condvar,
        reads: Mutex<Vec<String>>,
        reading: AtomicUsize,
        most_reading: AtomicUsize,
    }

    impl SharedBroker {
        fn new(history_limit: usize) -> Arc<Self> {
            let mut config = Config::new();
            config.history_limit = history_limit;
            Arc::new(Self {
                memory: Memory::new(None, None, &config, Arc::new(SystemClock)),
                failures: AtomicUsize::new(0),
                blocked: Mutex::default(),
                unblocked: Condvar::new(),
                reads: Mutex::default(),
                reading: AtomicUsize::new(0),
                most_reading: AtomicUsize::new(0),
            })
        }

        /// Stores a message, as another server would, and returns it as
        /// pub/sub delivers it.
        fn store(&self, stream: &str, data: &str) -> StreamMessage {
            let offset = self.memory.add(stream, data);
            StreamMessage {
                stream: stream.into(),
                data: data.into(),
                offset,
                epoch: self.memory.epoch(),
                ..Default::default()
            }
        }

        fn block(&self, stream: &str) {
            lock(&self.blocked).insert(stream.to_owned());
        }

        fn unblock(&self, stream: &str) {
            lock(&self.blocked).remove(stream);
            self.unblocked.notify_all();
        }

        fn reads_of(&self, stream: &str) -> usize {
            lock(&self.reads).iter().filter(|s| *s == stream).count()
        }

        fn read<T>(&self, stream: &str, f: impl FnOnce() -> Result<T, BrokerError>) -> Result<T, BrokerError> {
            let now = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_reading.fetch_max(now, Ordering::SeqCst);
            lock(&self.reads).push(stream.to_owned());
            let blocked = lock(&self.blocked);
            drop(self.unblocked.wait_while(blocked, |b| b.contains(stream)).unwrap_or_else(PoisonError::into_inner));
            let failed = self.failures.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok();
            let result = if failed { Err(BrokerError { message: "connection refused".into() }) } else { f() };
            self.reading.fetch_sub(1, Ordering::SeqCst);
            result
        }
    }

    impl Broker for SharedBroker {
        fn start(&self) -> Result<(), BrokerError> {
            Ok(())
        }
        fn shutdown(&self) -> Result<(), BrokerError> {
            Ok(())
        }
        fn announce(&self) -> String {
            String::new()
        }
        fn handle_broadcast(&self, _msg: &StreamMessage) -> Result<(), BrokerError> {
            Ok(())
        }
        fn handle_command(&self, _msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
            Ok(())
        }
        fn subscribe(&self, stream: &str) -> String {
            stream.to_owned()
        }
        fn unsubscribe(&self, stream: &str) -> String {
            stream.to_owned()
        }
        fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
            self.read(stream, || self.memory.history_from(stream, epoch, offset))
        }
        fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
            self.read(stream, || self.memory.history_since(stream, ts))
        }
        fn commit_session(&self, _sid: &str, _session: &dyn Cacheable) -> Result<(), BrokerError> {
            Ok(())
        }
        fn restore_session(&self, _sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
            Ok(None)
        }
        fn touch_session(&self, _sid: &str) -> Result<(), BrokerError> {
            Ok(())
        }
        fn delete_session(&self, _sid: &str) -> Result<(), BrokerError> {
            Ok(())
        }
        fn supports_presence(&self) -> bool {
            false
        }
        fn presence_add(&self, _: &str, _: &str, _: &str, _: Value) -> Result<Option<PresenceEvent>, BrokerError> {
            Ok(None)
        }
        fn presence_remove(&self, _: &str, _: &str) -> Result<Option<PresenceEvent>, BrokerError> {
            Ok(None)
        }
        fn presence_info(&self, _: &str, _: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
            Ok(PresenceInfo::default())
        }
        fn touch_presence(&self, _sid: &str) -> Result<(), BrokerError> {
            Ok(())
        }
        fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
            self.read(stream, || self.memory.peak(stream))
        }
        fn shares_history(&self) -> bool {
            true
        }
    }

    /// The node: records what it is handed, as (stream, data).
    struct Node {
        broker: Option<Arc<SharedBroker>>,
        handed: Mutex<Vec<(String, String)>>,
    }

    impl Handler for Node {
        fn broadcast(&self, msg: &StreamMessage) {
            lock(&self.handed).push((msg.stream.clone(), msg.data.clone()));
        }
        fn execute_remote_command(&self, _cmd: &RemoteCommandMessage) {}
        fn shared_history(&self) -> Option<Arc<dyn Broker>> {
            self.broker.clone().map(|b| b as Arc<dyn Broker>)
        }
    }

    struct Fixture {
        broker: Arc<SharedBroker>,
        node: Arc<Node>,
        catch_up: Arc<CatchUp>,
    }

    const WAIT: Duration = Duration::from_secs(10);

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting until {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    impl Fixture {
        fn new() -> Self {
            Self::with(100, CATCH_UP_DEADLINE)
        }

        fn with(history_limit: usize, deadline: Duration) -> Self {
            let broker = SharedBroker::new(history_limit);
            let node = Arc::new(Node { broker: Some(broker.clone()), handed: Mutex::default() });
            let catch_up = CatchUp::with_deadline(node.clone(), Logger::default(), deadline);
            catch_up.start();
            assert!(catch_up.is_enabled());
            Self { broker, node, catch_up }
        }

        /// Subscribes to `stream` and waits until its position is known.
        fn subscribe(&self, stream: &str) {
            self.catch_up.subscribed(stream);
            let lane = self.catch_up.shared.lane(stream).expect("a lane");
            wait_until("the position is known", || lock(&lane.0).position != Position::Unknown);
        }

        /// A message stored and delivered live.
        fn live(&self, stream: &str, data: &str) -> StreamMessage {
            let m = self.broker.store(stream, data);
            self.catch_up.broadcast(&m);
            m
        }

        fn handed(&self, stream: &str) -> Vec<String> {
            lock(&self.node.handed).iter().filter(|(s, _)| s == stream).map(|(_, d)| d.clone()).collect()
        }

        fn wait_handed(&self, stream: &str, expected: &[&str]) {
            wait_until(&format!("{stream} gets {expected:?}"), || self.handed(stream).len() >= expected.len());
            assert_eq!(expected, self.handed(stream), "{stream}");
        }

        fn held(&self, stream: &str) -> Option<usize> {
            let lane = self.catch_up.shared.lane(stream)?;
            lock(&lane.0).hold.as_ref().map(|h| h.held.len())
        }
    }

    #[test]
    fn deviation_d146_missed_messages_are_delivered_once_in_order_before_later_ones() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.block("s");
        let missed: Vec<StreamMessage> = (2..=4).map(|n| f.broker.store("s", &n.to_string())).collect();
        f.catch_up.restored();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        // Live again: the last missed message arrives live too, then later ones.
        f.catch_up.broadcast(&missed[2]);
        f.live("s", "5");
        f.live("s", "6");
        assert_eq!(vec!["1"], f.handed("s"), "held while the read is in flight");
        assert_eq!(Some(3), f.held("s"));
        f.broker.unblock("s");
        f.wait_handed("s", &["1", "2", "3", "4", "5", "6"]);
        f.live("s", "7");
        f.wait_handed("s", &["1", "2", "3", "4", "5", "6", "7"]);
        assert_eq!(None, f.held("s"));
    }

    #[test]
    fn deviation_d146_a_stream_quiet_since_it_was_subscribed_is_caught_up() {
        let f = Fixture::new();
        f.broker.store("s", "before");
        f.subscribe("s");
        f.broker.store("t", "before");
        f.subscribe("empty");
        f.catch_up.lost();
        f.broker.store("s", "missed");
        f.broker.store("empty", "missed");
        f.catch_up.restored();
        f.wait_handed("s", &["missed"]);
        f.wait_handed("empty", &["missed"]);
    }

    #[test]
    fn deviation_d146_a_quiet_stream_gets_nothing_and_goes_on_live() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        let reads = f.broker.reads_of("s");
        f.catch_up.lost();
        f.catch_up.restored();
        wait_until("the hold ends", || f.held("s").is_none());
        f.live("s", "2");
        f.wait_handed("s", &["1", "2"]);
        assert_eq!(reads + 1, f.broker.reads_of("s"), "one read from the known position");
    }

    #[test]
    fn deviation_d146_streams_without_subscribers_are_not_read() {
        let f = Fixture::new();
        f.subscribe("gone");
        f.live("gone", "1");
        f.catch_up.unsubscribed("gone");
        let reads = f.broker.reads_of("gone");
        f.catch_up.lost();
        f.broker.store("gone", "2");
        f.broker.store("never", "1");
        f.catch_up.restored();
        let other = f.broker.store("never", "2");
        f.catch_up.broadcast(&other);
        f.wait_handed("never", &["2"]);
        assert_eq!((reads, 0), (f.broker.reads_of("gone"), f.broker.reads_of("never")));
        assert_eq!(0, f.catch_up.streams());
        assert_eq!(vec!["1"], f.handed("gone"));
    }

    #[test]
    fn deviation_d146_what_is_left_is_delivered_when_the_history_lost_some() {
        let f = Fixture::with(3, CATCH_UP_DEADLINE);
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        for n in 2..=8 {
            f.broker.store("s", &n.to_string());
        }
        f.catch_up.restored();
        f.wait_handed("s", &["1", "6", "7", "8"]);
    }

    #[test]
    fn deviation_d146_a_new_epoch_is_delivered_from_what_is_kept() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.memory.set_epoch("new");
        f.broker.store("s", "2");
        f.catch_up.restored();
        // The memory broker reports every kept message in its current epoch.
        f.wait_handed("s", &["1", "1", "2"]);
        f.live("s", "3");
        f.wait_handed("s", &["1", "1", "2", "3"]);
    }

    #[test]
    fn deviation_d146_a_stream_subscribed_during_a_catch_up_is_delivered_at_once() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.block("s");
        f.catch_up.restored();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        f.subscribe("new");
        f.live("new", "1");
        f.live("s", "2");
        f.wait_handed("new", &["1"]);
        assert_eq!(vec!["1"], f.handed("s"));
        f.catch_up.subscribed("s");
        assert_eq!(Some(1), f.held("s"), "a further subscriber leaves the catch-up as it is");
        f.broker.unblock("s");
        f.wait_handed("s", &["1", "2"]);
    }

    #[test]
    fn deviation_d146_shutting_down_mid_catch_up_hands_the_held_messages_over() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.block("s");
        f.broker.store("s", "2");
        f.catch_up.restored();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        f.live("s", "3");
        f.catch_up.shutdown();
        assert_eq!(vec!["1", "3"], f.handed("s"), "the held message, without the read");
        f.live("s", "4");
        f.broker.unblock("s");
        f.wait_handed("s", &["1", "3", "4"]);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(vec!["1", "3", "4"], f.handed("s"), "the read that ends after shutdown delivers nothing");
        assert!(!f.catch_up.is_enabled());
    }

    #[test]
    fn deviation_d146_reads_are_bounded_and_a_slow_one_holds_back_its_stream_only() {
        let f = Fixture::new();
        let streams: Vec<String> = (0..40).map(|i| format!("s{i}")).collect();
        for s in &streams {
            f.subscribe(s);
            f.live(s, "1");
        }
        f.broker.most_reading.store(0, Ordering::SeqCst);
        f.catch_up.lost();
        f.broker.block("s0");
        for s in &streams {
            f.broker.store(s, "2");
        }
        f.catch_up.restored();
        for s in &streams[1..] {
            f.wait_handed(s, &["1", "2"]);
            f.live(s, "3");
            f.wait_handed(s, &["1", "2", "3"]);
        }
        f.live("s0", "3");
        assert_eq!(vec!["1"], f.handed("s0"));
        f.broker.unblock("s0");
        f.wait_handed("s0", &["1", "2", "3"]);
        let most = f.broker.most_reading.load(Ordering::SeqCst);
        assert!((1..=READERS).contains(&most), "{most} reads at once");
    }

    #[test]
    fn deviation_d146_a_failed_read_is_tried_again() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.store("s", "2");
        f.broker.failures.store(5, Ordering::SeqCst);
        f.catch_up.restored();
        f.live("s", "3");
        f.wait_handed("s", &["1", "2", "3"]);
    }

    #[test]
    fn deviation_d146_after_the_deadline_the_held_messages_go_without_the_missed_ones() {
        let f = Fixture::with(100, Duration::from_millis(500));
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.store("s", "2");
        f.broker.failures.store(usize::MAX, Ordering::SeqCst);
        f.catch_up.restored();
        f.live("s", "3");
        f.wait_handed("s", &["1", "3"]);
        f.live("s", "4");
        f.wait_handed("s", &["1", "3", "4"]);
    }

    #[test]
    fn deviation_d146_a_stream_holding_too_much_goes_on_live() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "0");
        f.catch_up.lost();
        f.broker.block("s");
        f.catch_up.restored();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        for n in 1..=HOLD_LIMIT {
            f.live("s", &n.to_string());
        }
        assert_eq!(1, f.handed("s").len());
        f.live("s", "last");
        assert_eq!(HOLD_LIMIT + 2, f.handed("s").len(), "everything held, then the new one");
        f.broker.unblock("s");
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(HOLD_LIMIT + 2, f.handed("s").len(), "the read delivers nothing more");
    }

    #[test]
    fn deviation_d146_a_position_read_across_a_loss_is_not_used() {
        let f = Fixture::new();
        f.broker.block("s");
        f.catch_up.subscribed("s");
        wait_until("the position is read", || f.broker.reads_of("s") > 0);
        f.catch_up.lost();
        f.broker.store("s", "missed");
        f.broker.unblock("s");
        std::thread::sleep(Duration::from_millis(50));
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        assert_eq!(Position::Unknown, lock(&lane.0).position);
        f.catch_up.restored();
        wait_until("the position is read again", || lock(&lane.0).position != Position::Unknown);
        f.live("s", "later");
        f.wait_handed("s", &["later"]);
    }

    #[test]
    fn deviation_d146_without_a_shared_history_nothing_is_tracked() {
        let node = Arc::new(Node { broker: None, handed: Mutex::default() });
        let catch_up = CatchUp::new(node.clone(), Logger::default());
        catch_up.start();
        assert!(!catch_up.is_enabled());
        catch_up.subscribed("s");
        catch_up.lost();
        catch_up.restored();
        catch_up.broadcast(&msg("e", 1));
        assert_eq!(0, catch_up.streams());
        assert_eq!(1, lock(&node.handed).len());
    }
}
