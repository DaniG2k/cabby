//! Probes of a session's connection for a restore that finds the session
//! still connected (D-195): its client is pinged, and a client that does not
//! answer in time is gone (a connection left half-open when the client moved
//! to another network). See [`super::Session::probe`].

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::broker::Broker;
use cabby_core::common::RemoteCommandMessage;
use serde::{Deserialize, Serialize};

use super::Clock;

/// How long a probed session's client has to answer, from when the ping has
/// been written to the socket. A client that is there answers within a round
/// trip, well under a second on a mobile network, while one coming back on
/// another network presents its session ID about a second after it lost the
/// old one: the probe settles before it gives up. The pong timeout
/// (`--pong_timeout`, off by default) is a bound for a client between periodic
/// pings, of several seconds, and cannot stand for it.
pub(super) const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// How much longer than [`PROBE_TIMEOUT`] a restore waits for the cache entry
/// of a session probed on another server: for the probe to get there through
/// pub/sub, and for the session's disconnect to write the entry (about 70 ms
/// in all between two servers on one machine, with room for busy servers).
pub(super) const PROBE_MARGIN: Duration = Duration::from_millis(300);

/// How long a restore waits for the server a session is connected to to
/// confirm a probe ([`ProbeAnswer::Pending`]): one that does not (stopped, or
/// a server that does not know the command) leaves the session as it is.
pub(super) const PROBE_ACK_TIMEOUT: Duration = Duration::from_millis(150);

/// The least time a session that stayed through a probe is not probed
/// again, however short the sessions TTL.
pub(super) const PROBE_HOLDOFF_FLOOR: Duration = Duration::from_secs(60);

/// How often a restore takes the entry again while a probe is pending.
pub(super) const PROBE_POLL: Duration = Duration::from_millis(100);

/// The remote commands of a probe for a restore on another server (Cabby,
/// between servers only: the node drops them from the application's
/// broadcasts; a server that does not know them ignores them):
/// - [`PROBE_COMMAND`], from the restoring server: probe the session;
/// - [`PROBE_REPLY_COMMAND`], its answer: probing, or the session stays;
/// - [`PROBE_CHECK_COMMAND`], from the session's server before it
///   disconnects the session: does the restore still wait?
/// - [`PROBE_WAITING_COMMAND`], the restoring server's answer when it does.
pub(super) const PROBE_COMMAND: &str = "probe_session";
pub(super) const PROBE_REPLY_COMMAND: &str = "probe_session_reply";
pub(super) const PROBE_CHECK_COMMAND: &str = "probe_session_check";
pub(super) const PROBE_WAITING_COMMAND: &str = "probe_session_waiting";

/// The commands only servers send one another.
pub(super) const SERVER_COMMANDS: [&str; 4] =
    [PROBE_COMMAND, PROBE_REPLY_COMMAND, PROBE_CHECK_COMMAND, PROBE_WAITING_COMMAND];

/// How long after its [`PROBE_CHECK_COMMAND`] the session's server takes the
/// restore's answer, by its own clock. The restore answers only after the
/// question was sent, and then waits this long and [`PROBE_MARGIN`] more by
/// its own clock: the disconnect is decided while it waits, and the entry
/// the disconnect writes comes within the margin, whatever the two servers'
/// clocks read (only how long each waits counts, each by its own clock).
pub(super) const PROBE_CHECK_WINDOW: Duration = Duration::from_millis(150);

/// What a [`PROBE_COMMAND`] carries: the session, its identifiers (to find it
/// in the hub), the run of the server its cache entry names, the run of the
/// server that asks (`from`), which the answer goes to, and the restore's
/// attempt there, which the answer names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ProbeRequest {
    pub(super) sid: String,
    pub(super) identifiers: String,
    pub(super) run: String,
    pub(super) from: String,
    pub(super) attempt: u64,
}

/// How the server a session is connected to answers a [`ProbeRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum ProbeAnswer {
    /// The session is being probed (or is leaving): its entry is written
    /// again once it has gone.
    Pending,
    /// The session stays: its client answered, or the probe could not tell.
    Alive,
}

/// What a [`PROBE_REPLY_COMMAND`] carries: the session, the run of the
/// server that asked, the attempt it answers and the answer.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ProbeReply {
    pub(super) sid: String,
    pub(super) to: String,
    pub(super) attempt: u64,
    pub(super) answer: ProbeAnswer,
}

/// A remote command with `payload` serialized as its JSON payload.
fn command(name: &str, payload: &impl Serialize) -> RemoteCommandMessage {
    let payload = serde_json::to_string(payload).expect("strings serialize");
    RemoteCommandMessage { command: name.to_owned(), payload }
}

impl ProbeRequest {
    pub(super) fn command(&self) -> RemoteCommandMessage {
        command(PROBE_COMMAND, self)
    }

    /// The session's server asks whether the restore still waits.
    pub(super) fn check(&self) -> RemoteCommandMessage {
        command(PROBE_CHECK_COMMAND, self)
    }

    /// The restoring server's answer to [`ProbeRequest::check`]: it waits.
    pub(super) fn waiting(&self) -> RemoteCommandMessage {
        command(PROBE_WAITING_COMMAND, self)
    }

    /// The asking server's run and attempt.
    pub(super) fn attempt_key(&self) -> (String, u64) {
        (self.from.clone(), self.attempt)
    }

    /// The reply to this request.
    pub(super) fn reply(&self, answer: ProbeAnswer) -> RemoteCommandMessage {
        let reply = ProbeReply { sid: self.sid.clone(), to: self.from.clone(), attempt: self.attempt, answer };
        command(PROBE_REPLY_COMMAND, &reply)
    }
}

/// The JSON payload of `cmd`.
pub(super) fn decode<T: for<'de> Deserialize<'de>>(cmd: &RemoteCommandMessage) -> serde_json::Result<T> {
    serde_json::from_str(&cmd.payload)
}

/// Where a probe stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeState {
    /// Asked of another server, which has not confirmed it yet.
    Asked,
    /// The ping is out: its answer is awaited.
    Pending,
    /// The session stays: its client answered, or the probe could not tell
    /// (the connection was not free to read the answer).
    Stays,
    /// The session has gone: its client did not answer, or it closed.
    Gone,
}

impl ProbeState {
    pub(super) fn is_settled(self) -> bool {
        matches!(self, ProbeState::Stays | ProbeState::Gone)
    }
}

type Observer = Box<dyn FnOnce(ProbeState) + Send>;

/// Asks a restore on another server whether it still waits for the probe's
/// disconnect (blocks for its answer, [`PROBE_CHECK_WINDOW`] at most).
pub(super) type Check = Box<dyn FnOnce() -> bool + Send>;

/// A probe's state, for whoever awaits it (a restore) or wants to hear of
/// its outcome (the answer to another server).
pub(super) struct Probe {
    state: Mutex<ProbeInner>,
    changed: Condvar,
}

struct ProbeInner {
    state: ProbeState,
    observers: Vec<Observer>,
    /// A restore's probe: until when the restore has promised to wait (it
    /// answered a [`PROBE_CHECK_COMMAND`]).
    held_until: Option<Instant>,
    /// A probe for restores on other servers: whom to ask before the session
    /// is disconnected.
    checks: Vec<Check>,
    /// A restore on this server awaits the probe: it settles the probe when
    /// it stops, so while the probe is not settled it waits.
    awaited_here: bool,
}

impl Probe {
    pub(super) fn new(state: ProbeState) -> Self {
        let inner =
            ProbeInner { state, observers: Vec::new(), held_until: None, checks: Vec::new(), awaited_here: false };
        Self { state: Mutex::new(inner), changed: Condvar::new() }
    }

    fn lock(&self) -> MutexGuard<'_, ProbeInner> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn state(&self) -> ProbeState {
        self.lock().state
    }

    /// The other server confirmed it: [`ProbeState::Asked`] becomes
    /// [`ProbeState::Pending`].
    pub(super) fn acknowledge(&self) {
        let mut st = self.lock();
        if st.state == ProbeState::Asked {
            st.state = ProbeState::Pending;
            self.changed.notify_all();
        }
    }

    /// Records the outcome (`Stays` or `Gone`); the first one stays. Whether
    /// it was the first.
    pub(super) fn settle(&self, outcome: ProbeState) -> bool {
        self.settle_if(outcome, |_| true)
    }

    /// Records `outcome` if the probe is not settled and `may` allows it.
    fn settle_if(&self, outcome: ProbeState, may: impl FnOnce(&ProbeInner) -> bool) -> bool {
        debug_assert!(outcome.is_settled());
        let observers = {
            let mut st = self.lock();
            if st.state.is_settled() || !may(&st) {
                return false;
            }
            st.state = outcome;
            st.checks.clear();
            self.changed.notify_all();
            std::mem::take(&mut st.observers)
        };
        observers.into_iter().for_each(|observe| observe(outcome));
        true
    }

    /// The restore awaiting this probe stops at `now`: the session stays.
    /// Whether it does: not when the session has gone meanwhile (its entry
    /// comes within a broker round trip), nor while it has promised to wait
    /// ([`Probe::hold`]).
    pub(super) fn give_up(&self, now: Instant) -> bool {
        self.settle_if(ProbeState::Stays, |st| st.held_until.is_none_or(|until| until <= now))
            || self.state() == ProbeState::Stays
    }

    /// The restore awaiting this probe promises to wait until `until`, if it
    /// still waits (the probe is not settled). Whether it does.
    pub(super) fn hold(&self, until: Instant) -> bool {
        let mut st = self.lock();
        if st.state.is_settled() {
            return false;
        }
        st.held_until = Some(st.held_until.map_or(until, |held| held.max(until)));
        true
    }

    /// Until when the restore awaiting this probe has promised to wait.
    pub(super) fn held_until(&self) -> Option<Instant> {
        self.lock().held_until
    }

    /// Adds a restore on another server to ask before the session is
    /// disconnected for this probe.
    pub(super) fn add_check(&self, check: Check) {
        let mut st = self.lock();
        if !st.state.is_settled() {
            st.checks.push(check);
        }
    }

    /// A restore on this server awaits the probe.
    pub(super) fn await_here(&self) {
        self.lock().awaited_here = true;
    }

    /// Whether the session may be disconnected for this probe: a restore on
    /// this server awaits it, no restore on another server is to be asked,
    /// or one of them still waits.
    pub(super) fn confirmed(&self) -> bool {
        let checks = {
            let mut st = self.lock();
            if st.awaited_here {
                return true;
            }
            std::mem::take(&mut st.checks)
        };
        checks.is_empty() || checks.into_iter().any(|check| check())
    }

    /// Runs `observe` with the outcome once there is one (now, if there is).
    pub(super) fn on_settled(&self, observe: Observer) {
        let mut st = self.lock();
        if st.state.is_settled() {
            let outcome = st.state;
            drop(st);
            observe(outcome);
        } else {
            st.observers.push(observe);
        }
    }

    /// Waits up to `max` for the state to change from `from`; the state then.
    pub(super) fn wait_change(&self, from: ProbeState, max: Duration) -> ProbeState {
        let st = self.lock();
        let (st, _) =
            self.changed.wait_timeout_while(st, max, |st| st.state == from).unwrap_or_else(PoisonError::into_inner);
        st.state
    }
}

/// Where a [`PROBE_CHECK_COMMAND`] stands.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CheckState {
    Asked,
    /// The restore answered that it waits, within [`PROBE_CHECK_WINDOW`].
    Waiting,
    /// [`PROBE_CHECK_WINDOW`] passed without its answer.
    Expired,
}

/// The [`PROBE_CHECK_COMMAND`]s this server awaits answers to, by the
/// asking restore's run and attempt.
#[derive(Default)]
pub(super) struct ProbeChecks {
    checks: Mutex<HashMap<(String, u64), CheckState>>,
    changed: Condvar,
}

impl ProbeChecks {
    fn lock(&self) -> MutexGuard<'_, HashMap<(String, u64), CheckState>> {
        self.checks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The check of `key` moves on from [`CheckState::Asked`] to `to`.
    fn update(&self, key: &(String, u64), to: CheckState) {
        if let Some(state) = self.lock().get_mut(key).filter(|state| **state == CheckState::Asked) {
            *state = to;
            self.changed.notify_all();
        }
    }

    /// Asks the restore that sent `request` whether it still waits: whether
    /// its answer comes within [`PROBE_CHECK_WINDOW`] of the question, timed
    /// by `clock`. Gives the command pool seat up while it waits (D-036).
    pub(super) fn ask(self: &Arc<Self>, request: &ProbeRequest, broker: &dyn Broker, clock: &dyn Clock) -> bool {
        let key = request.attempt_key();
        self.lock().insert(key.clone(), CheckState::Asked);
        let (me, expiring) = (self.clone(), key.clone());
        let timer = clock.after(PROBE_CHECK_WINDOW, Box::new(move || me.update(&expiring, CheckState::Expired)));
        let waiting = broker.handle_command(&request.check()).is_ok()
            && cabby_core::utils::blocking::wait(|| {
                let checks = self.lock();
                let checks = self
                    .changed
                    .wait_while(checks, |checks| checks.get(&key) == Some(&CheckState::Asked))
                    .unwrap_or_else(PoisonError::into_inner);
                checks.get(&key) == Some(&CheckState::Waiting)
            });
        timer.stop();
        self.lock().remove(&key);
        waiting
    }

    /// The restore of `key` answered that it waits.
    pub(super) fn answered(&self, key: &(String, u64)) {
        self.update(key, CheckState::Waiting);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_requests_and_replies_travel_as_remote_commands() {
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: r#"{"user":"a"}"#.into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 7,
        };
        let cmd = request.command();
        assert_eq!(PROBE_COMMAND, cmd.command);
        assert_eq!(r#"{"sid":"s1","identifiers":"{\"user\":\"a\"}","run":"r1","from":"r2","attempt":7}"#, cmd.payload);
        assert_eq!(request, decode::<ProbeRequest>(&cmd).expect("decodes"));

        let reply = request.reply(ProbeAnswer::Pending);
        assert_eq!(PROBE_REPLY_COMMAND, reply.command);
        assert_eq!(r#"{"sid":"s1","to":"r2","attempt":7,"answer":"pending"}"#, reply.payload);
        let reply = decode::<ProbeReply>(&request.reply(ProbeAnswer::Alive)).expect("decodes");
        assert_eq!(ProbeReply { sid: "s1".into(), to: "r2".into(), attempt: 7, answer: ProbeAnswer::Alive }, reply);
    }

    #[test]
    fn the_check_and_its_answer_carry_the_request() {
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: "{}".into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 7,
        };
        for (cmd, kind) in [(request.check(), PROBE_CHECK_COMMAND), (request.waiting(), PROBE_WAITING_COMMAND)] {
            assert_eq!(kind, cmd.command);
            assert_eq!(request, decode::<ProbeRequest>(&cmd).expect("decodes"));
        }
        assert_eq!(("r2".to_owned(), 7), request.attempt_key());
    }

    /// A restore that stops settles its probe as the session staying, unless
    /// the session went first or it promised to wait longer.
    #[test]
    fn a_restore_gives_up_unless_it_promised_to_wait_or_the_session_went() {
        let now = Instant::now();
        let promised = Probe::new(ProbeState::Pending);
        assert!(promised.hold(now + Duration::from_millis(450)));
        assert!(!promised.give_up(now), "it promised to wait");
        assert_eq!(ProbeState::Pending, promised.state());
        assert!(promised.give_up(now + Duration::from_millis(450)));
        assert_eq!(ProbeState::Stays, promised.state());
        assert!(!promised.hold(now + Duration::from_secs(1)), "no promise once settled");

        let gone = Probe::new(ProbeState::Pending);
        assert!(gone.settle(ProbeState::Gone));
        assert!(!gone.give_up(now), "the session went first");
        assert_eq!(ProbeState::Gone, gone.state());
    }

    /// Before a disconnect, a restore here, or any restore on another server
    /// that still waits, confirms it; with none to ask, nothing stands in the
    /// way.
    #[test]
    fn a_disconnect_is_confirmed_by_any_restore_that_still_waits() {
        let probe = Probe::new(ProbeState::Pending);
        assert!(probe.confirmed(), "none to ask");
        probe.add_check(Box::new(|| false));
        assert!(!probe.confirmed());
        probe.add_check(Box::new(|| false));
        probe.add_check(Box::new(|| true));
        assert!(probe.confirmed());
        probe.add_check(Box::new(|| false));
        probe.await_here();
        assert!(probe.confirmed(), "a restore here waits");
        assert!(probe.settle(ProbeState::Stays));
        probe.add_check(Box::new(|| false));
        assert!(probe.confirmed(), "a settled probe asks no one");
    }

    #[test]
    fn a_probe_keeps_its_first_outcome_and_tells_its_observers() {
        let probe = Probe::new(ProbeState::Asked);
        let (tx, rx) = std::sync::mpsc::channel();
        let early = tx.clone();
        probe.on_settled(Box::new(move |outcome| early.send(outcome).unwrap()));
        probe.acknowledge();
        assert_eq!(ProbeState::Pending, probe.wait_change(ProbeState::Asked, Duration::ZERO));
        assert!(probe.settle(ProbeState::Gone));
        assert!(!probe.settle(ProbeState::Stays));
        assert_eq!(ProbeState::Gone, probe.state());
        probe.acknowledge();
        assert_eq!(ProbeState::Gone, probe.state());
        probe.on_settled(Box::new(move |outcome| tx.send(outcome).unwrap()));
        assert_eq!(vec![ProbeState::Gone, ProbeState::Gone], rx.try_iter().collect::<Vec<_>>());
    }

    #[test]
    fn a_wait_ends_when_the_state_changes() {
        let probe = std::sync::Arc::new(Probe::new(ProbeState::Pending));
        let settling = probe.clone();
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            settling.settle(ProbeState::Gone);
        });
        assert_eq!(ProbeState::Gone, probe.wait_change(ProbeState::Pending, Duration::from_secs(5)));
        thread.join().unwrap();
    }
}
