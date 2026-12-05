//! Probes of a session's connection for a restore that finds the session
//! still connected (D-195): its client is pinged, and a client that does not
//! answer in time is gone (a connection left half-open when the client moved
//! to another network). See [`super::Session::probe`].

use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cabby_core::common::RemoteCommandMessage;
use serde::{Deserialize, Serialize};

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

/// The remote command that asks the server a session is connected to for a
/// probe of it, and the one that server answers with (Cabby, between servers
/// only: the node drops both from the application's broadcasts). A server
/// that does not know them ignores them.
pub(super) const PROBE_COMMAND: &str = "probe_session";
pub(super) const PROBE_REPLY_COMMAND: &str = "probe_session_reply";

/// The commands only servers send one another.
pub(super) const SERVER_COMMANDS: [&str; 2] = [PROBE_COMMAND, PROBE_REPLY_COMMAND];

/// What a [`PROBE_COMMAND`] carries: the session, its identifiers (to find it
/// in the hub), the run of the server its cache entry names, the run of the
/// server that asks (`from`), which the answer goes to, and the restore's
/// attempt there, which the answer names.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// A probe's state, for whoever awaits it (a restore) or wants to hear of
/// its outcome (the answer to another server).
pub(super) struct Probe {
    state: Mutex<(ProbeState, Vec<Observer>)>,
    changed: Condvar,
}

impl Probe {
    pub(super) fn new(state: ProbeState) -> Self {
        Self { state: Mutex::new((state, Vec::new())), changed: Condvar::new() }
    }

    fn lock(&self) -> MutexGuard<'_, (ProbeState, Vec<Observer>)> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn state(&self) -> ProbeState {
        self.lock().0
    }

    /// The other server confirmed it: [`ProbeState::Asked`] becomes
    /// [`ProbeState::Pending`].
    pub(super) fn acknowledge(&self) {
        let mut st = self.lock();
        if st.0 == ProbeState::Asked {
            st.0 = ProbeState::Pending;
            self.changed.notify_all();
        }
    }

    /// Records the outcome (`Stays` or `Gone`); the first one stays. Whether
    /// it was the first.
    pub(super) fn settle(&self, outcome: ProbeState) -> bool {
        debug_assert!(outcome.is_settled());
        let observers = {
            let mut st = self.lock();
            if st.0.is_settled() {
                return false;
            }
            st.0 = outcome;
            self.changed.notify_all();
            std::mem::take(&mut st.1)
        };
        observers.into_iter().for_each(|observe| observe(outcome));
        true
    }

    /// Runs `observe` with the outcome once there is one (now, if there is).
    pub(super) fn on_settled(&self, observe: Observer) {
        let mut st = self.lock();
        if st.0.is_settled() {
            let outcome = st.0;
            drop(st);
            observe(outcome);
        } else {
            st.1.push(observe);
        }
    }

    /// Waits up to `max` for the state to change from `from`; the state then.
    pub(super) fn wait_change(&self, from: ProbeState, max: Duration) -> ProbeState {
        let st = self.lock();
        let (st, _) = self
            .changed
            .wait_timeout_while(st, max, |(state, _)| *state == from)
            .unwrap_or_else(PoisonError::into_inner);
        st.0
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
