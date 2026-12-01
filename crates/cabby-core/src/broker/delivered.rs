//! What a node remembers of the presence announcements it delivered
//! (deviation D-143).
//!
//! A broker shared by several nodes (the Redis broker) numbers each join and
//! leave it records with a sequence number that grows with every announcement
//! of a stream, and the number travels with the announcement's broadcast
//! through pub/sub ([`crate::common::StreamMessageMetadata::presence_seq`]).
//! An announcement can reach a node twice (it is delivered at least once),
//! and two announcements of one member made by two nodes can reach a third
//! in either order (pub/sub orders the messages of one publisher only). A
//! node delivers an announcement to its sessions only when its number is
//! above the last one it delivered for that member: a copy is dropped, and so
//! is an announcement older than one already delivered, whose state the
//! newer one replaced. What every node delivers last for a member is then the
//! announcement Redis recorded last, the member's current state.
//!
//! The memory is short and bounded: the last [`CAPACITY`] members announced,
//! each for [`WINDOW`]. A copy or a late announcement that arrives after its
//! member was forgotten is delivered, as before.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The most members remembered.
pub const CAPACITY: usize = 8192;
/// How long a member's last announcement is remembered: well above the
/// lease after which an announcement not acknowledged is delivered again.
pub const WINDOW: Duration = Duration::from_secs(300);

/// (stream, presence ID)
type Member = (String, String);

/// A member's last delivered announcement.
struct Last {
    seq: u64,
    at: Instant,
    /// Its entry in [`State::order`].
    entry: u64,
}

#[derive(Default)]
struct State {
    last: HashMap<Member, Last>,
    /// (when, member, entry), oldest first; an entry superseded by a later
    /// one of its member takes room until it comes out, or until superseded
    /// entries fill half the memory.
    order: VecDeque<(Instant, Member, u64)>,
    next_entry: u64,
}

/// See the module docs.
pub struct DeliveredPresence {
    capacity: usize,
    window: Duration,
    state: Mutex<State>,
}

impl Default for DeliveredPresence {
    fn default() -> Self {
        Self::new(CAPACITY, WINDOW)
    }
}

impl DeliveredPresence {
    pub fn new(capacity: usize, window: Duration) -> Self {
        Self { capacity, window, state: Mutex::new(State::default()) }
    }

    /// Whether to deliver the announcement `seq` of `member` in `stream`:
    /// false when one numbered `seq` or above was delivered within the
    /// window. A delivered announcement is remembered.
    pub fn admit(&self, stream: &str, member: &str, seq: u64) -> bool {
        self.admit_at(stream, member, seq, Instant::now())
    }

    fn admit_at(&self, stream: &str, member: &str, seq: u64, now: Instant) -> bool {
        let mut st = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (stream.to_owned(), member.to_owned());
        if st.last.get(&key).is_some_and(|l| l.seq >= seq && now.saturating_duration_since(l.at) < self.window) {
            return false;
        }
        let State { last, order, next_entry } = &mut *st;
        // Superseded entries go at once when they fill half the memory, so
        // that only remembered members take its room (amortized: at least
        // half the capacity is admitted between two passes).
        if order.len() >= self.capacity && last.len() <= self.capacity / 2 {
            order.retain(|(_, member, entry)| last.get(member).is_some_and(|l| l.entry == *entry));
        }
        // Room for one more, and nothing older than the window.
        while let Some((at, _, _)) = order.front() {
            if order.len() < self.capacity && now.saturating_duration_since(*at) < self.window {
                break;
            }
            if let Some((_, gone, entry)) = order.pop_front()
                && last.get(&gone).is_some_and(|l| l.entry == entry)
            {
                last.remove(&gone);
            }
        }
        *next_entry += 1;
        last.insert(key.clone(), Last { seq, at: now, entry: *next_entry });
        order.push_back((now, key, *next_entry));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deviation D-143: a copy of a delivered announcement is dropped, and so
    /// is an older one of the same member; members and streams are apart.
    #[test]
    fn deviation_d143_a_copy_or_an_older_announcement_is_dropped() {
        let d = DeliveredPresence::default();
        assert!(d.admit("room", "alice", 5));
        assert!(!d.admit("room", "alice", 5), "a copy");
        assert!(!d.admit("room", "alice", 4), "older than the one delivered");
        assert!(d.admit("room", "bob", 4), "another member");
        assert!(d.admit("hall", "alice", 1), "another stream");
        assert!(d.admit("room", "alice", 6));
        assert!(!d.admit("room", "alice", 5));
    }

    /// Announcements of one member that keep coming do not push the other
    /// members out of the memory: only the members it remembers take its
    /// room. A member announced more often than the memory holds members
    /// used to make it forget every other one.
    #[test]
    fn a_member_announced_often_does_not_push_the_others_out() {
        let d = DeliveredPresence::new(4, Duration::from_secs(10));
        let t0 = Instant::now();
        assert!(d.admit_at("s", "a", 1, t0));
        for seq in 1..=20 {
            assert!(d.admit_at("s", "flapping", seq, t0));
        }
        assert!(!d.admit_at("s", "a", 1, t0), "a is still remembered");
        let st = d.state.lock().unwrap();
        assert!(st.order.len() <= 4, "{} entries", st.order.len());
    }

    /// The memory keeps the last `capacity` members, each for the window;
    /// a forgotten member's announcements are delivered again.
    #[test]
    fn the_memory_is_bounded_in_size_and_time() {
        let d = DeliveredPresence::new(2, Duration::from_secs(10));
        let t0 = Instant::now();
        assert!(d.admit_at("s", "a", 1, t0));
        assert!(d.admit_at("s", "b", 1, t0));
        assert!(!d.admit_at("s", "a", 1, t0));
        assert!(!d.admit_at("s", "b", 1, t0));
        assert!(d.admit_at("s", "c", 1, t0), "a, the oldest, makes room");
        assert!(!d.admit_at("s", "b", 1, t0), "b is still remembered");
        assert!(d.admit_at("s", "a", 1, t0), "a was forgotten");
        {
            let st = d.state.lock().unwrap();
            assert!(st.order.len() <= 2 && st.last.len() <= 2, "{} entries, {} members", st.order.len(), st.last.len());
        }

        let d = DeliveredPresence::new(100, Duration::from_secs(10));
        assert!(d.admit_at("s", "a", 1, t0));
        assert!(!d.admit_at("s", "a", 1, t0 + Duration::from_secs(9)));
        assert!(d.admit_at("s", "a", 1, t0 + Duration::from_secs(10)), "past the window");
        assert_eq!(1, d.state.lock().unwrap().order.len(), "the old entry is gone");
    }
}
