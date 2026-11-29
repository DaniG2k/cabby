//! Deviation D-143: presence in the Redis broker checked against a model.
//!
//! Three brokers on the shared test Redis, each through its own fault proxy,
//! run a random sequence of presence operations: joins, re-joins with new
//! info, a second session of a member on another broker, leaves, removals of
//! presence a session never joined, sessions that stop touching, a broker
//! stopped or dropped, and faults (a connection cut before a request or
//! between a request and its reply, one broker or every broker cut off for
//! longer than the presence TTL, the scope's keys deleted as `FLUSHALL`
//! would). After each step the test waits (bounded) until it settles, and
//! checks: every broker lists the model's members (each once, with an info
//! one of its live sessions joined with); the announcements, replayed in the
//! order the brokers reported them, give the same members; and no member
//! that kept a touched session was announced as leaving, except where the
//! docs say so (its sessions' broker was cut off for longer than the TTL, or
//! Redis lost its data).
//!
//! The seeds are fixed: `CABBY_PRESENCE_MODEL_SEEDS=<n>` runs n seeds from
//! `CABBY_PRESENCE_MODEL_FIRST_SEED` (1 by default), that is seeds 1 to n,
//! and `CABBY_PRESENCE_MODEL_STEPS=<n>` sets the steps per seed (by default
//! one seed of 12 steps, which runs in seconds); a failure names its seed and
//! steps, so it can be replayed.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, Config, Presenter};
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

/// Every announcement any broker reported, in order (as a subscriber that
/// receives all of them through pub/sub sees them).
#[derive(Default)]
struct Log(Mutex<Vec<(String, PresenceEvent)>>);

impl Presenter for Log {
    fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).push((stream.to_owned(), msg.clone()));
    }
    fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).push((stream.to_owned(), msg.clone()));
    }
}

impl Log {
    fn len(&self) -> usize {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    fn since(&self, from: usize) -> Vec<(String, PresenceEvent)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())[from..].to_vec()
    }
}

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
        let presenter: Arc<dyn Presenter> = self.log.clone();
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

    /// The members a client that only listens to announcements shows.
    fn replayed(&self) -> BTreeMap<String, BTreeSet<String>> {
        let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (stream, ev) in self.log.since(0) {
            let members = out.entry(stream).or_default();
            if ev.kind == PRESENCE_LEAVE_TYPE {
                members.remove(&ev.id);
            } else {
                members.insert(ev.id);
            }
        }
        out.retain(|_, m| !m.is_empty());
        out
    }

    fn mismatch(&self) -> Option<String> {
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
        let replayed = self.replayed();
        (replayed != ids).then(|| format!("the announcements give {replayed:?}, the model {ids:?}"))
    }

    /// Touches (as the sessions' keepalive does) until the brokers agree
    /// with the model.
    fn settle(&self) -> Result<(), String> {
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
        let kind = self.rng.below(14);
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
            for (stream, ev) in self.log.since(from) {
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
/// note: Deviation D-143: random presence operations and faults on three Redis brokers (fixed seeds) agree with a model after every step: the brokers' lists, the announcements replayed in order, and no leave for a member that kept a touched session except where the docs allow it. CABBY_PRESENCE_MODEL_SEEDS and CABBY_PRESENCE_MODEL_STEPS run it longer. not_observable on Go: AnyCable rejects --broker=redis.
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
