//! Probes of a session's connection for a restore that finds the session
//! still connected (D-195): its client is pinged, and a client that does not
//! answer in time is gone (a connection left half-open when the client moved
//! to another network). See [`super::Session::probe`].

use std::sync::{Condvar, Mutex, PoisonError};
use std::time::Duration;

use cabby_core::common::RemoteCommandMessage;
use serde::{Deserialize, Serialize};

/// How long a probed session's client has to answer. A client that is there
/// answers within a round trip, well under a second on a mobile network,
/// while one coming back on another network presents its session ID about a
/// second after it lost the old one: the probe settles before it gives up.
/// The pong timeout (`--pong_timeout`, off by default) is a bound for a
/// client between periodic pings, of several seconds, and cannot stand for it.
pub(super) const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// How much longer than [`PROBE_TIMEOUT`] a restore waits for the cache entry
/// of a session probed on another server: for the probe to get there through
/// pub/sub, and for the session's disconnect to write the entry (about 70 ms
/// in all between two servers on one machine, with room for busy servers).
pub(super) const PROBE_MARGIN: Duration = Duration::from_millis(300);

/// How often a restore takes the entry again while a probe is pending.
pub(super) const PROBE_POLL: Duration = Duration::from_millis(100);

/// The remote command that asks the server a session is connected to for a
/// probe of it (Cabby, between servers only: the node drops it from the
/// application's broadcasts). A server that does not know it ignores it.
pub(super) const PROBE_COMMAND: &str = "probe_session";

/// What a [`PROBE_COMMAND`] carries: the session, its identifiers (to find it
/// in the hub) and the run of the server its cache entry names.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ProbeRequest {
    pub(super) sid: String,
    pub(super) identifiers: String,
    pub(super) run: String,
}

impl ProbeRequest {
    pub(super) fn command(&self) -> RemoteCommandMessage {
        let payload = serde_json::to_string(self).expect("strings serialize");
        RemoteCommandMessage { command: PROBE_COMMAND.to_owned(), payload }
    }

    pub(super) fn decode(cmd: &RemoteCommandMessage) -> serde_json::Result<Self> {
        serde_json::from_str(&cmd.payload)
    }
}

/// The outcome of a probe, for whoever awaits it: `Some(true)` once the
/// client answered, `Some(false)` once it did not in time or the session
/// closed first.
#[derive(Default)]
pub(super) struct Probe {
    alive: Mutex<Option<bool>>,
    settled: Condvar,
}

impl Probe {
    /// Records the outcome; the first one stays.
    pub(super) fn settle(&self, alive: bool) {
        let mut outcome = self.alive.lock().unwrap_or_else(PoisonError::into_inner);
        if outcome.is_none() {
            *outcome = Some(alive);
            self.settled.notify_all();
        }
    }

    /// Whether the client answers within `max` (at once if it has).
    pub(super) fn answered_within(&self, max: Duration) -> bool {
        let outcome = self.alive.lock().unwrap_or_else(PoisonError::into_inner);
        let (outcome, _) = self
            .settled
            .wait_timeout_while(outcome, max, |alive| *alive != Some(true))
            .unwrap_or_else(PoisonError::into_inner);
        *outcome == Some(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_probe_request_travels_as_a_remote_command() {
        let request = ProbeRequest { sid: "s1".into(), identifiers: r#"{"user":"a"}"#.into(), run: "r1".into() };
        let cmd = request.command();
        assert_eq!(PROBE_COMMAND, cmd.command);
        assert_eq!(r#"{"sid":"s1","identifiers":"{\"user\":\"a\"}","run":"r1"}"#, cmd.payload);
        assert_eq!(request, ProbeRequest::decode(&cmd).expect("decodes"));
    }

    #[test]
    fn a_probe_keeps_its_first_outcome() {
        let probe = Probe::default();
        assert!(!probe.answered_within(Duration::ZERO));
        probe.settle(false);
        probe.settle(true);
        assert!(!probe.answered_within(Duration::from_millis(1)));

        let answered = Probe::default();
        answered.settle(true);
        answered.settle(false);
        assert!(answered.answered_within(Duration::ZERO));
    }
}
