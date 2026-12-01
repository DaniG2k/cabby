//! Deviation D-143: presence in the Redis broker checked against a model.
//!
//! Three brokers on the shared test Redis, each through its own fault proxy,
//! run a random sequence of presence operations: joins, re-joins with new
//! info, a second session of a member on another broker, a member that moves
//! to another broker (its session leaves, a new one joins there), a session
//! restored on any broker (its broker touches the previous session once more,
//! before or after the restore, as it does at a disconnect), leaves,
//! removals of presence a session never joined, sessions that stop touching,
//! a broker stopped or dropped, and faults (a connection cut before a request or
//! between a request and its reply, one broker or every broker cut off for
//! longer than the presence TTL, the scope's keys deleted as `FLUSHALL`
//! would). After each step the test waits (bounded) until it settles, and
//! checks: every broker lists the model's members (each once, with an info
//! one of its live sessions joined with); every announcement carries a
//! number; the announcements each simulated server delivers give the same
//! members, and no server delivers one twice; and no member that kept a
//! touched session was announced as leaving, except where the docs say so
//! (its sessions' broker was cut off for longer than the TTL, or Redis lost
//! its data).
//!
//! The servers receive the announcements as pub/sub delivers them: the first
//! in the order the brokers reported them, the others with the brokers'
//! reports interleaved at random and some of a broker's held back until
//! after other brokers' later ones (pub/sub orders the messages of one
//! publisher only), and with random copies, also of the previous batch's
//! announcements (an announcement delivered again). Each server delivers
//! them through a [`DeliveredPresence`], as a node does;
//! `CABBY_PRESENCE_MODEL_DELIVER_ALL=1` delivers every announcement as it
//! arrives instead, which the checks catch.
//!
//! The seeds are fixed: `CABBY_PRESENCE_MODEL_SEEDS=<n>` runs n seeds from
//! `CABBY_PRESENCE_MODEL_FIRST_SEED` (1 by default), that is seeds 1 to n,
//! and `CABBY_PRESENCE_MODEL_STEPS=<n>` sets the steps per seed (by default
//! one seed of 12 steps, which runs in seconds); a failure names its seed and
//! steps, so it can be replayed.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, Config, DeliveredPresence, Presenter};
use cabby_core::common::{PRESENCE_LEAVE_TYPE, PresenceEvent};
use cabby_testkit::fault_proxy::FaultProxy;
use cabby_testkit::redis_broker::{self as rb, RedisBroker};
use cabby_testkit::services::{self, RedisScope};
use serde_json::json;

const TTL: i64 = 3;
const STREAMS: [&str; 2] = ["room-a", "room-b"];
const USERS: usize = 6;
const BROKERS: usize = 3;
const SETTLE: Duration = Duration::from_secs(25);

/// xorshift64*: the same sequence for a seed everywhere.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % n.max(1)
    }
}

/// An announcement a broker reported: the broker, the stream, the event and
/// its number.
#[derive(Clone)]
struct Reported {
    broker: usize,
    stream: String,
    event: PresenceEvent,
    seq: u64,
}

/// Every announcement any broker reported, in order.
#[derive(Default)]
struct Log(Mutex<Vec<Reported>>);

impl Log {
    fn len(&self) -> usize {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    fn since(&self, from: usize) -> Vec<Reported> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())[from..].to_vec()
    }
}

/// Broker `broker`'s presenter: reports to the log.
struct Reporter {
    broker: usize,
    log: Arc<Log>,
}

impl Presenter for Reporter {
    fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
        self.handle_announcement(stream, msg, 0);
    }
    fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
        self.handle_announcement(stream, msg, 0);
    }
    fn handle_announcement(&self, stream: &str, msg: &PresenceEvent, seq: u64) {
        let reported = Reported { broker: self.broker, stream: stream.to_owned(), event: msg.clone(), seq };
        self.log.0.lock().unwrap_or_else(|e| e.into_inner()).push(reported);
    }
}

/// A server receiving the announcements through pub/sub (see the module
/// docs).
struct Server {
    delivered: DeliveredPresence,
    /// stream -> the members its deliveries give
    members: BTreeMap<String, BTreeSet<String>>,
    /// (stream, member, number) of every delivery
    seen: HashSet<(String, String, u64)>,
    /// A delivery made twice.
    twice: Option<String>,
    /// Per broker, its reports held back until the next batch.
    late: Vec<VecDeque<Reported>>,
}

impl Server {
    fn new() -> Self {
        Self {
            delivered: DeliveredPresence::default(),
            members: BTreeMap::new(),
            seen: HashSet::new(),
            twice: None,
            late: Vec::new(),
        }
    }

    fn receive(&mut self, r: &Reported, deliver_all: bool) {
        if !deliver_all && !self.delivered.admit(&r.stream, &r.event.id, r.seq) {
            return;
        }
        if !self.seen.insert((r.stream.clone(), r.event.id.clone(), r.seq)) {
            self.twice.get_or_insert(format!("{} {} in {} (number {})", r.event.kind, r.event.id, r.stream, r.seq));
        }
        let members = self.members.entry(r.stream.clone()).or_default();
        if r.event.kind == PRESENCE_LEAVE_TYPE {
            members.remove(&r.event.id);
        } else {
            members.insert(r.event.id.clone());
        }
    }

    fn replayed(&self) -> BTreeMap<String, BTreeSet<String>> {
        self.members.iter().filter(|(_, m)| !m.is_empty()).map(|(s, m)| (s.clone(), m.clone())).collect()
    }
}

/// Servers receiving the announcements: the first in the reported order.
const SERVERS: usize = 3;

struct Session {
    sid: String,
    broker: usize,
    /// stream -> (presence ID, info)
    joined: BTreeMap<String, (String, String)>,
    touching: bool,
}

type Members = BTreeMap<String, BTreeMap<String, BTreeSet<String>>>;

struct World {
    scope: RedisScope,
    config: Config,
    options: rb::RedisBrokerConfig,
    proxies: Vec<FaultProxy>,
    brokers: Vec<RedisBroker>,
    log: Arc<Log>,
    sessions: Vec<Session>,
    rng: Rng,
    /// The pub/sub deliveries' randomness (apart, so a seed's steps stay).
    pubsub: Rng,
    servers: Vec<Server>,
    /// How many reported announcements the servers received.
    fed: usize,
    /// The announcements of the previous batch (copies may still arrive).
    previous: Vec<Reported>,
    deliver_all: bool,
    next_sid: usize,
    next_info: usize,
    trace: Vec<String>,
    /// (stream, member) -> every info it was joined with since it was last
    /// absent: the member list keeps the latest join's info, even once that
    /// session is gone (as the memory broker does).
    infos: BTreeMap<(String, String), BTreeSet<String>>,
}

impl World {
    fn new(seed: u64) -> Self {
        let scope = services::redis().scope("pmodel");
        let mut config = Config::new();
        config.presence_ttl = TTL;
        let options = rb::RedisBrokerConfig { timeout: 1, ..rb::options(&scope) };
        let log = Arc::new(Log::default());
        let proxies: Vec<FaultProxy> = (0..BROKERS).map(|_| FaultProxy::start(services::redis().addr())).collect();
        let mut world = World {
            scope,
            config,
            options,
            proxies,
            brokers: Vec::new(),
            log,
            sessions: Vec::new(),
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            pubsub: Rng(seed.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1),
            servers: (0..SERVERS).map(|_| Server::new()).collect(),
            fed: 0,
            previous: Vec::new(),
            deliver_all: std::env::var("CABBY_PRESENCE_MODEL_DELIVER_ALL").is_ok_and(|v| v == "1"),
            next_sid: 0,
            next_info: 0,
            trace: Vec::new(),
            infos: BTreeMap::new(),
        };
        world.brokers = (0..BROKERS).map(|i| world.broker(i)).collect();
        world
    }

    fn broker(&self, i: usize) -> RedisBroker {
        let url = self.scope.url_via(self.proxies[i].addr());
        let presenter: Arc<dyn Presenter> = Arc::new(Reporter { broker: i, log: self.log.clone() });
        let broker = rb::try_new_broker_with_presenter(&url, &self.config, &self.options, None, Some(presenter), None)
            .expect("broker");
        broker.start().expect("start");
        broker
    }

    /// What every broker should list: stream -> member -> the infos its
    /// touched sessions joined with.
    fn expected(&self) -> Members {
        let mut m = Members::new();
        for s in self.sessions.iter().filter(|s| s.touching) {
            for (stream, (pid, info)) in &s.joined {
                let all = m.entry(stream.clone()).or_default().entry(pid.clone()).or_default();
                all.insert(info.clone());
                all.extend(self.infos.get(&(stream.clone(), pid.clone())).into_iter().flatten().cloned());
            }
        }
        m
    }

    fn touch_all(&self) {
        for s in self.sessions.iter().filter(|s| s.touching) {
            let _ = self.brokers[s.broker].touch_presence(&s.sid);
        }
    }

    /// What broker `b` lists, as stream -> member -> info.
    fn listed(&self, b: usize) -> Result<BTreeMap<String, BTreeMap<String, String>>, String> {
        let mut out = BTreeMap::new();
        for stream in STREAMS {
            let info = self.brokers[b].presence_info(stream, None).map_err(|e| e.message)?;
            let mut members = BTreeMap::new();
            for r in info.records {
                let text = r.info.map_or_else(|| "null".to_owned(), |v| v.to_string());
                if members.insert(r.id.clone(), text).is_some() {
                    return Err(format!("{} listed twice in {stream}", r.id));
                }
            }
            if info.total != members.len() {
                return Err(format!("total {} for {} records in {stream}", info.total, members.len()));
            }
            if !members.is_empty() {
                out.insert(stream.to_owned(), members);
            }
        }
        Ok(out)
    }

    /// The arrival order of `batch` at server `i` (not the first): the
    /// brokers' reports interleaved at random, each broker's in order; a
    /// broker's reports of a batch held back at random until the next (they
    /// then come before its later ones, and may come after another broker's
    /// later reports); and random copies of this batch's and the previous
    /// batch's announcements.
    fn arrivals(&mut self, i: usize, batch: &[Reported]) -> Vec<Reported> {
        let mut queues = std::mem::take(&mut self.servers[i].late);
        queues.resize_with(BROKERS, VecDeque::new);
        let mut fresh: Vec<VecDeque<Reported>> = vec![VecDeque::new(); BROKERS];
        for r in batch {
            fresh[r.broker].push_back(r.clone());
        }
        let mut late = vec![VecDeque::new(); BROKERS];
        for (b, mut reports) in fresh.into_iter().enumerate() {
            if queues[b].is_empty() && !reports.is_empty() && self.pubsub.below(4) == 0 {
                late[b] = reports;
            } else {
                queues[b].append(&mut reports);
            }
        }
        self.servers[i].late = late;
        let mut out = Vec::new();
        loop {
            let open: Vec<usize> = (0..BROKERS).filter(|&b| !queues[b].is_empty()).collect();
            if open.is_empty() {
                break;
            }
            let b = open[self.pubsub.below(open.len())];
            out.extend(queues[b].pop_front());
        }
        for r in self.previous.clone().iter().chain(batch) {
            if self.pubsub.below(4) == 0 {
                let at = self.pubsub.below(out.len() + 1);
                out.insert(at, r.clone());
            }
        }
        out
    }

    /// The servers receive what the brokers reported since the last time
    /// (and what was held back then).
    fn feed(&mut self) {
        let batch = self.log.since(self.fed);
        self.fed += batch.len();
        for i in 0..SERVERS {
            let arrivals = if i == 0 { batch.clone() } else { self.arrivals(i, &batch) };
            for r in &arrivals {
                self.servers[i].receive(r, self.deliver_all);
            }
        }
        if !batch.is_empty() {
            self.previous = batch;
        }
    }

    fn mismatch(&mut self) -> Option<String> {
        self.feed();
        let expected = self.expected();
        let ids: BTreeMap<String, BTreeSet<String>> =
            expected.iter().map(|(s, m)| (s.clone(), m.keys().cloned().collect())).collect();
        for b in 0..self.brokers.len() {
            let listed = match self.listed(b) {
                Ok(l) => l,
                Err(e) => return Some(format!("broker {b}: {e}")),
            };
            let listed_ids: BTreeMap<String, BTreeSet<String>> =
                listed.iter().map(|(s, m)| (s.clone(), m.keys().cloned().collect())).collect();
            if listed_ids != ids {
                return Some(format!("broker {b} lists {listed_ids:?}, the model {ids:?}"));
            }
            for (stream, members) in &listed {
                for (pid, info) in members {
                    if !expected[stream][pid].contains(info) {
                        return Some(format!(
                            "broker {b}: {pid} in {stream} has info {info}, not one of {:?}",
                            expected[stream][pid]
                        ));
                    }
                }
            }
        }
        if let Some(r) = self.log.since(0).iter().find(|r| r.seq == 0) {
            return Some(format!("{} {} in {} has no number", r.event.kind, r.event.id, r.stream));
        }
        for (i, server) in self.servers.iter().enumerate() {
            if let Some(twice) = &server.twice {
                return Some(format!("server {i} delivered {twice} twice"));
            }
            let replayed = server.replayed();
            if replayed != ids {
                return Some(format!("server {i}'s deliveries give {replayed:?}, the model {ids:?}"));
            }
        }
        None
    }

    /// Touches (as the sessions' keepalive does) until the brokers agree
    /// with the model.
    fn settle(&mut self) -> Result<(), String> {
        let deadline = Instant::now() + SETTLE;
        loop {
            self.touch_all();
            let Some(problem) = self.mismatch() else { return Ok(()) };
            if Instant::now() >= deadline {
                return Err(problem);
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn new_sid(&mut self) -> String {
        self.next_sid += 1;
        format!("{}-s{}", self.scope.prefix, self.next_sid)
    }

    fn new_info(&mut self) -> String {
        self.next_info += 1;
        json!({"n": self.next_info}).to_string()
    }

    fn live(&self) -> Vec<usize> {
        (0..self.sessions.len()).filter(|&i| self.sessions[i].touching && !self.sessions[i].joined.is_empty()).collect()
    }

    fn join(&mut self, i: usize, stream: &str, pid: &str, info: &str) {
        let s = &self.sessions[i];
        let value: serde_json::Value = serde_json::from_str(info).expect("info");
        // A failed join is kept by the broker and added at the next touch.
        let _ = self.brokers[s.broker].presence_add(stream, &s.sid, pid, value);
        self.sessions[i].joined.insert(stream.to_owned(), (pid.to_owned(), info.to_owned()));
        self.infos.entry((stream.to_owned(), pid.to_owned())).or_default().insert(info.to_owned());
    }

    fn leave(&mut self, i: usize, stream: &str) {
        let s = &self.sessions[i];
        // A failed leave is forgotten by the broker: the presence expires.
        let _ = self.brokers[s.broker].presence_remove(stream, &s.sid);
        self.sessions[i].joined.remove(stream);
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.rng.below(from.len())])
    }

    /// One random step; returns what it did and the members whose leave the
    /// docs allow during it.
    fn step(&mut self) -> (String, HashSet<(String, String)>) {
        let mut allowed = HashSet::new();
        let stream = STREAMS[self.rng.below(STREAMS.len())];
        let kind = self.rng.below(16);
        let live = self.live();
        let what = match kind {
            0..=3 => {
                let (b, pid, info, sid) =
                    (self.rng.below(BROKERS), format!("u{}", self.rng.below(USERS)), self.new_info(), self.new_sid());
                self.sessions.push(Session { sid, broker: b, joined: BTreeMap::new(), touching: true });
                let i = self.sessions.len() - 1;
                let cut = self.rng.below(5);
                let fault = match cut {
                    0 => {
                        self.proxies[b].sever_on(self.sessions[i].sid.as_bytes());
                        " (connection cut before the request)"
                    }
                    1 => {
                        self.proxies[b].cut_after(self.sessions[i].sid.as_bytes());
                        " (reply lost)"
                    }
                    _ => "",
                };
                self.join(i, stream, &pid, &info);
                format!("join {pid} {info} in {stream} on broker {b}{fault}")
            }
            4 => {
                // A second session of a present member, on another broker.
                let Some(i) = self.pick(&live) else { return ("nothing".into(), allowed) };
                let Some((stream, (pid, _))) =
                    self.sessions[i].joined.iter().next().map(|(s, p)| (s.clone(), p.clone()))
                else {
                    return ("nothing".into(), allowed);
                };
                let b = (self.sessions[i].broker + 1 + self.rng.below(BROKERS - 1)) % BROKERS;
                let (sid, info) = (self.new_sid(), self.new_info());
                self.sessions.push(Session { sid, broker: b, joined: BTreeMap::new(), touching: true });
                let j = self.sessions.len() - 1;
                self.join(j, &stream, &pid, &info);
                format!("second session of {pid} in {stream} on broker {b}")
            }
            5 => {
                let Some(i) = self.pick(&live) else { return ("nothing".into(), allowed) };
                let Some((stream, (pid, _))) =
                    self.sessions[i].joined.iter().next().map(|(s, p)| (s.clone(), p.clone()))
                else {
                    return ("nothing".into(), allowed);
                };
                let info = self.new_info();
                self.join(i, &stream, &pid, &info);
                format!("{} joins {stream} again as {pid} with {info}", self.sessions[i].sid)
            }
            6..=7 => {
                let Some(i) = self.pick(&live) else { return ("nothing".into(), allowed) };
                let stream = self.sessions[i].joined.keys().next().cloned().unwrap_or_default();
                let b = self.sessions[i].broker;
                let fault = match self.rng.below(4) {
                    0 => {
                        self.proxies[b].sever_on(self.sessions[i].sid.as_bytes());
                        " (connection cut before the request)"
                    }
                    1 => {
                        self.proxies[b].cut_after(self.sessions[i].sid.as_bytes());
                        " (reply lost)"
                    }
                    _ => "",
                };
                self.leave(i, &stream);
                format!("{} leaves {stream}{fault}", self.sessions[i].sid)
            }
            8 => {
                let Some(i) = self.pick(&live) else { return ("nothing".into(), allowed) };
                let other = STREAMS.iter().find(|s| !self.sessions[i].joined.contains_key(**s));
                let Some(other) = other else { return ("nothing".into(), allowed) };
                let s = &self.sessions[i];
                let e = self.brokers[s.broker].presence_remove(other, &s.sid).expect_err("nothing to remove");
                assert!(
                    ["stream not found", "presence info not found", "presence record not found"]
                        .contains(&e.message.as_str()),
                    "{}",
                    e.message
                );
                format!("{} removes presence it never joined in {other}", s.sid)
            }
            9 => {
                let Some(i) = self.pick(&live) else { return ("nothing".into(), allowed) };
                self.sessions[i].touching = false;
                format!("{} stops touching", self.sessions[i].sid)
            }
            10 => {
                // A broker stops (cleanly, or dropped): its sessions stop
                // touching and expire; a new broker takes its place.
                let b = self.rng.below(BROKERS);
                let clean = self.rng.below(2) == 0;
                for s in self.sessions.iter_mut().filter(|s| s.broker == b) {
                    s.touching = false;
                }
                let fresh = self.broker(b);
                let old = std::mem::replace(&mut self.brokers[b], fresh);
                if clean {
                    let _ = old.shutdown();
                }
                drop(old);
                format!("broker {b} {}", if clean { "shuts down" } else { "is dropped" })
            }
            11 => {
                // One broker cut off for longer than the TTL: its members may
                // leave (and join again when it is back).
                let b = self.rng.below(BROKERS);
                for s in self.sessions.iter().filter(|s| s.broker == b && s.touching) {
                    allowed.extend(s.joined.iter().map(|(st, (pid, _))| (st.clone(), pid.clone())));
                }
                self.proxies[b].freeze();
                self.wait_touching(Duration::from_millis(TTL as u64 * 1000 + 1500));
                self.proxies[b].thaw();
                format!("broker {b} cut off for {} s", TTL as f64 + 1.5)
            }
            12 => {
                for p in &self.proxies {
                    p.freeze();
                }
                self.wait_touching(Duration::from_millis(TTL as u64 * 1000 + 1500));
                for p in &self.proxies {
                    p.thaw();
                }
                format!("every broker cut off for {} s", TTL as f64 + 1.5)
            }
            13 => {
                // A member moves to another broker (a reconnect without a
                // restore): its session leaves, and a new session of it joins
                // on another broker at once. A leave and a join of one member,
                // reported by two brokers, which pub/sub may deliver to a
                // server in the other order.
                let Some(i) = self.pick(&live) else { return ("nothing".into(), allowed) };
                let Some((stream, (pid, _))) =
                    self.sessions[i].joined.iter().next().map(|(s, p)| (s.clone(), p.clone()))
                else {
                    return ("nothing".into(), allowed);
                };
                let from = self.sessions[i].broker;
                let to = (from + 1 + self.rng.below(BROKERS - 1)) % BROKERS;
                // Its leave is announced when that was its last session.
                allowed.insert((stream.clone(), pid.clone()));
                self.leave(i, &stream);
                let (sid, info) = (self.new_sid(), self.new_info());
                self.sessions.push(Session { sid, broker: to, joined: BTreeMap::new(), touching: true });
                let j = self.sessions.len() - 1;
                self.join(j, &stream, &pid, &info);
                format!("{pid} moves from broker {from} to broker {to} in {stream}")
            }
            14 => {
                // A session restored on any broker (a reconnect with its id):
                // the new session takes its presence over without an
                // announcement, and the broker it left touches it once more
                // (the touch at its disconnect), before or after the restore.
                let Some(i) = self.pick(&live) else { return ("nothing".into(), allowed) };
                let (from, to, sid) = (self.sessions[i].broker, self.rng.below(BROKERS), self.new_sid());
                let old = self.sessions[i].sid.clone();
                let streams: Vec<String> = self.sessions[i].joined.keys().cloned().collect();
                let touch_first = self.rng.below(2) == 0;
                let fault = match self.rng.below(4) {
                    0 => {
                        self.proxies[to].sever_on(sid.as_bytes());
                        " (connection cut before the request)"
                    }
                    1 => {
                        self.proxies[to].cut_after(sid.as_bytes());
                        " (reply lost)"
                    }
                    _ => "",
                };
                if touch_first {
                    let _ = self.brokers[from].touch_presence(&old);
                }
                // A failed restore is kept by the broker and done at the next touch.
                let _ = self.brokers[to].restore_presence(&old, &sid, &streams);
                if !touch_first {
                    let _ = self.brokers[from].touch_presence(&old);
                }
                let joined = std::mem::take(&mut self.sessions[i].joined);
                self.sessions[i].touching = false;
                self.sessions.push(Session { sid, broker: to, joined, touching: true });
                let when = if touch_first { "before" } else { "after" };
                format!("{old} restored on broker {to} (touched on broker {from} {when}){fault}")
            }
            _ => {
                // Redis loses the scope's data (as FLUSHALL would); only when
                // every session touches (presence of a gone session is lost
                // with its leave, as the docs say).
                if self.sessions.iter().any(|s| !s.touching && !s.joined.is_empty()) {
                    return ("nothing".into(), allowed);
                }
                for s in self.sessions.iter().filter(|s| s.touching) {
                    allowed.extend(s.joined.iter().map(|(st, (pid, _))| (st.clone(), pid.clone())));
                }
                self.scope.delete_keys();
                "the scope's keys are deleted".to_owned()
            }
        };
        (what, allowed)
    }

    fn wait_touching(&self, d: Duration) {
        let until = Instant::now() + d;
        while Instant::now() < until {
            self.touch_all();
            thread::sleep(Duration::from_millis(100));
        }
    }

    /// Runs the steps; `Err` names the seed's steps up to the failure.
    fn run(&mut self, steps: usize) -> Result<(), String> {
        for n in 0..steps {
            let before: Members = self.expected();
            let from = self.log.len();
            let (what, allowed) = self.step();
            self.trace.push(format!("{n}: {what}"));
            self.settle().map_err(|e| format!("{e}\nsteps:\n{}", self.trace.join("\n")))?;
            let after = self.expected();
            self.infos.retain(|(stream, pid), _| after.get(stream).is_some_and(|m| m.contains_key(pid)));
            for Reported { stream, event: ev, .. } in self.log.since(from) {
                let kept = |m: &Members| m.get(&stream).is_some_and(|s| s.contains_key(&ev.id));
                if ev.kind == PRESENCE_LEAVE_TYPE
                    && kept(&before)
                    && kept(&after)
                    && !allowed.contains(&(stream.clone(), ev.id.clone()))
                {
                    return Err(format!(
                        "{} was announced as leaving {stream} while a session of it kept touching\nsteps:\n{}",
                        ev.id,
                        self.trace.join("\n")
                    ));
                }
            }
        }
        Ok(())
    }
}

fn env(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// regression-for: broker/memory_test.go#TestMemory_Presence
/// regression-for: broker/memory_test.go#TestMemory_expirePresence
/// note: Deviation D-143: random presence operations (restores included) and faults on three Redis brokers (fixed seeds) agree with a model after every step: the brokers' lists, the announcements three simulated servers deliver (each through a node's memory of delivered announcements; one in the reported order, two with the brokers' reports interleaved at random and random copies): the same members, none delivered twice; and no leave for a member that kept a touched session except where the docs allow it. CABBY_PRESENCE_MODEL_SEEDS and CABBY_PRESENCE_MODEL_STEPS run it longer; CABBY_PRESENCE_MODEL_DELIVER_ALL=1 turns the servers' memory off. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn random_operations_and_faults_agree_with_the_model() {
    rb::rust_only();
    let (seeds, steps) = (env("CABBY_PRESENCE_MODEL_SEEDS", 1), env("CABBY_PRESENCE_MODEL_STEPS", 12));
    let first = env("CABBY_PRESENCE_MODEL_FIRST_SEED", 1) as u64;
    let mut failures = Vec::new();
    for seed in first..first + seeds as u64 {
        let started = Instant::now();
        let result = World::new(seed).run(steps);
        match &result {
            Ok(()) => eprintln!("seed {seed}: ok in {:?}", started.elapsed()),
            Err(e) => eprintln!("seed {seed}: FAILED in {:?}: {e}", started.elapsed()),
        }
        if let Err(e) = result {
            failures.push(format!("seed {seed}: {e}"));
        }
    }
    assert!(failures.is_empty(), "{} of {seeds} seeds failed:\n{}", failures.len(), failures.join("\n\n"));
}
