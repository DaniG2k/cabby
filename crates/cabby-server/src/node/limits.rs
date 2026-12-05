//! Per-connection limits (D-200): how many subscriptions a session may hold,
//! and token buckets for its commands and its whispers.
//!
//! Each bucket holds up to `burst` tokens and gains one every `interval`.
//! It is kept as the instant it is full again (the generic cell rate
//! algorithm), so a charge is one comparison and nothing runs between
//! charges. A client refused `3 × burst` times within
//! [`OVERRUN_WINDOW`] of its first refusal is disconnected.

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use super::Config;

/// The disconnect reason sent to a client disconnected for going over its
/// limits, with `reconnect: true`.
pub const RATE_LIMITED_REASON: &str = "rate_limited";

/// How long the refusals that disconnect a client may spread over, from the
/// first one.
pub const OVERRUN_WINDOW: Duration = Duration::from_secs(10);

/// Refusals per token of burst, within [`OVERRUN_WINDOW`], that disconnect
/// the client.
pub const OVERRUNS_PER_BURST: u32 = 3;

/// A token bucket: one token every `interval`, at most `burst` kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rate {
    pub interval: Duration,
    pub burst: u32,
}

impl Rate {
    /// `per_second` tokens a second, at most `burst` kept (`per_second` when
    /// `burst` is 0 or less); `None`, no limit, when `per_second` is 0 or less.
    fn from_settings(per_second: i64, burst: i64) -> Option<Self> {
        let positive = |v: i64| u32::try_from(v.clamp(0, i64::from(u32::MAX))).ok().filter(|v| *v > 0);
        let per_second = positive(per_second)?;
        Some(Self { interval: Duration::from_secs(1) / per_second, burst: positive(burst).unwrap_or(per_second) })
    }

    /// How long a full bucket takes to fill up from empty.
    fn span(self) -> Duration {
        self.interval.checked_mul(self.burst).unwrap_or(Duration::MAX)
    }
}

/// The per-connection limits of a node's sessions; each `None` is off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Limits {
    /// The most subscriptions a session holds.
    pub max_subscriptions: Option<usize>,
    /// Subscribe, unsubscribe, perform, history, presence, join and leave.
    pub commands: Option<Rate>,
    /// Whispers (Pusher client events).
    pub whispers: Option<Rate>,
}

impl Limits {
    /// The limits of the node settings (`0` turns each off).
    pub fn from_config(c: &Config) -> Self {
        Self {
            max_subscriptions: usize::try_from(c.max_subscriptions_per_session).ok().filter(|n| *n > 0),
            commands: Rate::from_settings(c.client_command_rate, c.client_command_burst),
            whispers: Rate::from_settings(c.whisper_rate, c.whisper_burst),
        }
    }

    /// The bucket's rate, if it is limited.
    pub(crate) fn rate(&self, bucket: Bucket) -> Option<Rate> {
        match bucket {
            Bucket::Command => self.commands,
            Bucket::Whisper => self.whispers,
        }
    }
}

/// The token buckets of a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Bucket {
    Command,
    Whisper,
}

/// What charging a token came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Charge {
    Taken,
    Refused,
    /// Refused, and the refusals reached `3 × burst` within the window: the
    /// client is to be disconnected.
    Overrun,
}

/// One bucket of a session.
#[derive(Debug, Default)]
struct BucketState {
    /// When the bucket is full again; none for a bucket never charged.
    full_at: Option<Instant>,
    /// The first refusal of the current window, and the refusals since.
    refusals: Option<(Instant, u32)>,
    /// The charges made, taken or refused (tests observe the bucket).
    #[cfg(test)]
    charged: u32,
}

impl BucketState {
    fn charge(&mut self, rate: Rate, now: Instant) -> Charge {
        #[cfg(test)]
        {
            self.charged += 1;
        }
        let full_at = self.full_at.map_or(now, |at| at.max(now)) + rate.interval;
        if full_at.saturating_duration_since(now) <= rate.span() {
            self.full_at = Some(full_at);
            return Charge::Taken;
        }
        let refusals = match self.refusals {
            Some((first, n)) if now.saturating_duration_since(first) <= OVERRUN_WINDOW => (first, n + 1),
            _ => (now, 1),
        };
        if refusals.1 >= OVERRUNS_PER_BURST.saturating_mul(rate.burst) {
            self.refusals = None;
            return Charge::Overrun;
        }
        self.refusals = Some(refusals);
        Charge::Refused
    }
}

/// A session's token buckets, made at its first charge.
#[derive(Debug, Default)]
pub(crate) struct SessionLimits {
    buckets: Mutex<[BucketState; 2]>,
}

impl SessionLimits {
    /// Charges a token of `bucket`, which has `rate`, at `now`.
    pub(crate) fn charge(&self, bucket: Bucket, rate: Rate, now: Instant) -> Charge {
        self.buckets.lock().unwrap_or_else(PoisonError::into_inner)[bucket as usize].charge(rate, now)
    }

    /// The charges made to `bucket` so far.
    #[cfg(test)]
    pub(crate) fn charged(&self, bucket: Bucket) -> u32 {
        self.buckets.lock().unwrap_or_else(PoisonError::into_inner)[bucket as usize].charged
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    fn rate(per_second: u32, burst: u32) -> Rate {
        Rate { interval: SECOND / per_second, burst }
    }

    /// `n` charges at `now`.
    fn charges(b: &mut BucketState, rate: Rate, now: Instant, n: usize) -> Vec<Charge> {
        (0..n).map(|_| b.charge(rate, now)).collect()
    }

    #[test]
    fn settings_of_zero_or_less_turn_limits_off() {
        let c = Config::new();
        assert_eq!(Limits::default(), Limits::from_config(&c));
        let c = Config {
            max_subscriptions_per_session: -1,
            client_command_rate: -5,
            client_command_burst: 9,
            whisper_rate: 0,
            whisper_burst: 9,
            ..Config::new()
        };
        assert_eq!(Limits::default(), Limits::from_config(&c));
    }

    #[test]
    fn the_burst_defaults_to_the_rate() {
        let c = Config {
            max_subscriptions_per_session: 20,
            client_command_rate: 50,
            whisper_rate: 4,
            whisper_burst: 10,
            ..Config::new()
        };
        assert_eq!(
            Limits {
                max_subscriptions: Some(20),
                commands: Some(Rate { interval: Duration::from_millis(20), burst: 50 }),
                whispers: Some(Rate { interval: Duration::from_millis(250), burst: 10 }),
            },
            Limits::from_config(&c)
        );
    }

    #[test]
    fn a_full_bucket_takes_its_burst_then_refuses() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = rate(1, 3);
        assert_eq!(vec![Charge::Taken; 3], charges(&mut b, r, now, 3));
        assert_eq!(Charge::Refused, b.charge(r, now));
    }

    #[test]
    fn tokens_come_back_at_the_rate_up_to_the_burst() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = rate(2, 4);
        assert_eq!(vec![Charge::Taken; 4], charges(&mut b, r, now, 4));
        assert_eq!(Charge::Refused, b.charge(r, now + Duration::from_millis(499)));
        assert_eq!(Charge::Taken, b.charge(r, now + Duration::from_millis(500)));
        assert_eq!(Charge::Refused, b.charge(r, now + Duration::from_millis(500)));
        // An hour idle refills the burst, no more.
        let later = now + Duration::from_secs(3600);
        assert_eq!(vec![Charge::Taken; 4], charges(&mut b, r, later, 4));
        assert_eq!(Charge::Refused, b.charge(r, later));
    }

    #[test]
    fn three_times_burst_refusals_within_the_window_are_an_overrun() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = Rate { interval: Duration::from_secs(3600), burst: 2 };
        assert_eq!(vec![Charge::Taken; 2], charges(&mut b, r, now, 2));
        assert_eq!(vec![Charge::Refused; 5], charges(&mut b, r, now, 5));
        assert_eq!(Charge::Overrun, b.charge(r, now + OVERRUN_WINDOW));
        // A new window starts.
        assert_eq!(Charge::Refused, b.charge(r, now + OVERRUN_WINDOW));
    }

    #[test]
    fn refusals_spread_over_more_than_the_window_are_no_overrun() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = Rate { interval: Duration::from_secs(3600), burst: 1 };
        assert_eq!(Charge::Taken, b.charge(r, now));
        assert_eq!(vec![Charge::Refused; 2], charges(&mut b, r, now, 2));
        // The third comes after the window of the first: it starts a new one.
        let next = now + OVERRUN_WINDOW + Duration::from_millis(1);
        assert_eq!(vec![Charge::Refused; 2], charges(&mut b, r, next, 2));
        assert_eq!(Charge::Overrun, b.charge(r, next));
    }

    #[test]
    fn session_buckets_are_apart() {
        let (limits, now) = (SessionLimits::default(), Instant::now());
        let r = rate(1, 1);
        assert_eq!(Charge::Taken, limits.charge(Bucket::Command, r, now));
        assert_eq!(Charge::Taken, limits.charge(Bucket::Whisper, r, now));
        assert_eq!(Charge::Refused, limits.charge(Bucket::Command, r, now));
        assert_eq!((2, 1), (limits.charged(Bucket::Command), limits.charged(Bucket::Whisper)));
    }
}
