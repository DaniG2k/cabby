//! Hands the broadcasts of a stream to the fan-out in offset order when the
//! offsets come from a store over the network (deviation D-144).
//!
//! The Redis, NATS and Postgres brokers store a broadcast with one request,
//! which assigns its offset, and hand it to the fan-out once the reply is
//! back. Concurrent broadcasts to one stream overlap on the network: their
//! replies may come back, and their callers may hand them over, in another
//! order than their offsets. Holding a lock across the request would put the
//! stream's broadcasts one after the other on the network; [`DeliveryOrder`]
//! keeps them concurrent and orders only the hand-offs.
//!
//! Every broadcast takes a ticket before it sends its request
//! ([`DeliveryOrder::begin`]). A stored message waits until every ticket
//! taken before its reply came back has finished: those are the only
//! broadcasts of this server that can get a lower offset, since a request
//! sent after the reply is stored after this message. The waiting messages
//! are then handed over in offset order, by whichever broadcast finished
//! last, under the stream's lane lock (so a fan-out that blocks holds back
//! that stream only). The order relies on the fan-out queueing a message
//! before it returns (a full hub gate makes it wait for room), so a later
//! hand-off cannot overtake it; broadcasts waiting for the lane lock meanwhile
//! hold no thread an async runtime needs ([`blocking::lock`]). A failed
//! broadcast finishes its ticket without a message ([`Ticket`]'s drop).
//!
//! A message waits at most for the slowest broadcast that overlapped it, and
//! nothing waits when a stream has one broadcast at a time. Offsets are
//! compared within the epoch of the moment: broadcasts that straddle an
//! epoch change are handed over in the order of their offsets regardless.
//! Broadcasts stored through other servers are not seen here.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, TryLockError};

use super::{Broadcaster, lock};
use crate::common::StreamMessage;
use crate::utils::blocking;

/// Hands stored broadcasts to `to` in offset order per stream; the streams
/// with broadcasts in flight each have a lane.
pub struct DeliveryOrder {
    to: Option<Arc<dyn Broadcaster>>,
    lanes: Mutex<HashMap<Box<str>, Arc<Lane>>>,
}

/// One stream's tickets and the messages waiting for their hand-off.
#[derive(Default)]
struct Lane {
    /// Tickets taken (numbered from 0), only under the map's lock.
    taken: AtomicU64,
    state: Mutex<LaneState>,
}

#[derive(Default)]
struct LaneState {
    /// Every ticket below has finished.
    low: u64,
    /// Finished tickets above `low`, lowest first.
    finished: BinaryHeap<Reverse<u64>>,
    /// Stored messages by (offset, ticket), with the number of tickets taken
    /// when their reply came back.
    waiting: BTreeMap<(u64, u64), (u64, StreamMessage)>,
}

impl LaneState {
    fn finish(&mut self, ticket: u64) {
        if ticket != self.low {
            self.finished.push(Reverse(ticket));
            return;
        }
        self.low += 1;
        while self.finished.peek() == Some(&Reverse(self.low)) {
            self.finished.pop();
            self.low += 1;
        }
    }

    /// Removes the messages that can be handed over now, in offset order:
    /// those up to the highest (offset, ticket) whose earlier tickets have all
    /// finished.
    fn ready(&mut self) -> Vec<StreamMessage> {
        let Some(&(last, ticket)) =
            self.waiting.iter().rev().find(|(_, (taken, _))| *taken <= self.low).map(|(k, _)| k)
        else {
            return Vec::new();
        };
        let later = self.waiting.split_off(&(last, ticket.saturating_add(1)));
        std::mem::replace(&mut self.waiting, later).into_values().map(|(_, msg)| msg).collect()
    }

    fn idle(&self, taken: u64) -> bool {
        self.low == taken && self.waiting.is_empty()
    }
}

impl DeliveryOrder {
    /// Hands over to `to` (nothing when `None`).
    pub fn new(to: Option<Arc<dyn Broadcaster>>) -> Self {
        Self { to, lanes: Mutex::default() }
    }

    /// Takes a ticket for a broadcast to `stream`, before its request is sent.
    pub fn begin(&self, stream: &str) -> Ticket<'_> {
        let mut lanes = lock(&self.lanes);
        let lane = match lanes.get(stream) {
            Some(lane) => Arc::clone(lane),
            None => Arc::clone(lanes.entry(stream.into()).or_default()),
        };
        let number = lane.taken.fetch_add(1, Ordering::SeqCst);
        Ticket { order: self, lane, number, stream: stream.into(), delivered: false }
    }

    /// Finishes ticket `number` (with its stored message, if any) and hands
    /// over what no longer waits.
    fn finish(&self, stream: &str, lane: &Arc<Lane>, number: u64, stored: Option<StreamMessage>) {
        let idle = {
            // Held across the hand-off, which may wait for a full hub gate.
            let mut st = blocking::lock(&lane.state);
            st.finish(number);
            if let Some(msg) = stored {
                let taken = lane.taken.load(Ordering::SeqCst);
                st.waiting.insert((msg.offset, number), (taken, msg));
            }
            for msg in st.ready() {
                if let Some(to) = &self.to {
                    to.broadcast(&msg);
                }
            }
            st.idle(lane.taken.load(Ordering::SeqCst))
        };
        if idle {
            self.forget(stream, lane);
        }
    }

    /// Drops an idle lane. A lane busy with a hand-off is left to the
    /// broadcast that holds it, which drops it when it finishes idle.
    fn forget(&self, stream: &str, lane: &Arc<Lane>) {
        let mut lanes = lock(&self.lanes);
        if !lanes.get(stream).is_some_and(|l| Arc::ptr_eq(l, lane)) {
            return;
        }
        let idle = match lane.state.try_lock() {
            Ok(st) => st.idle(lane.taken.load(Ordering::SeqCst)),
            Err(TryLockError::Poisoned(e)) => e.into_inner().idle(lane.taken.load(Ordering::SeqCst)),
            Err(TryLockError::WouldBlock) => false,
        };
        if idle {
            lanes.remove(stream);
        }
    }

    #[cfg(test)]
    fn lanes(&self) -> usize {
        lock(&self.lanes).len()
    }
}

/// A broadcast in flight ([`DeliveryOrder::begin`]). Dropping it without
/// [`Ticket::deliver`] finishes it without a message (the store failed).
pub struct Ticket<'a> {
    order: &'a DeliveryOrder,
    lane: Arc<Lane>,
    number: u64,
    stream: Box<str>,
    delivered: bool,
}

impl Ticket<'_> {
    /// Hands `msg` (stored with its offset) over once no broadcast of this
    /// server that may have a lower offset is still in flight, after the
    /// waiting messages with lower offsets.
    pub fn deliver(mut self, msg: StreamMessage) {
        self.delivered = true;
        self.order.finish(&self.stream, &self.lane, self.number, Some(msg));
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        if !self.delivered {
            self.order.finish(&self.stream, &self.lane, self.number, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::RemoteCommandMessage;

    #[derive(Default)]
    struct Handed(Mutex<Vec<(String, u64)>>);

    fn order() -> (DeliveryOrder, Arc<Handed>) {
        let handed = Arc::new(Handed::default());
        (DeliveryOrder::new(Some(handed.clone())), handed)
    }

    impl Handed {
        fn offsets(&self) -> Vec<u64> {
            lock(&self.0).iter().map(|(_, o)| *o).collect()
        }
    }

    impl Broadcaster for Handed {
        fn broadcast(&self, msg: &StreamMessage) {
            lock(&self.0).push((msg.stream.clone(), msg.offset));
        }
        fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
        fn subscribe(&self, _stream: &str) {}
        fn unsubscribe(&self, _stream: &str) {}
    }

    fn stored(stream: &str, offset: u64) -> StreamMessage {
        StreamMessage { stream: stream.into(), offset, ..Default::default() }
    }

    /// Of two waiting messages with one offset (offsets start again at 1 in
    /// a new epoch), only the one whose earlier tickets have all finished is
    /// handed over; the other waits for its own.
    #[test]
    fn a_message_with_the_offset_of_a_ready_one_waits_for_its_own_tickets() {
        let mut st = LaneState { low: 2, ..Default::default() };
        st.waiting.insert((5, 0), (1, stored("s", 5)));
        st.waiting.insert((5, 3), (4, stored("s", 5)));
        assert_eq!(1, st.ready().len());
        assert_eq!(vec![(5, 3)], st.waiting.keys().copied().collect::<Vec<_>>());
    }

    /// Tickets that finish in any order move the low mark past every
    /// finished one, and only those.
    #[test]
    fn tickets_finished_out_of_order_move_the_low_mark() {
        let mut st = LaneState::default();
        for ticket in (1..1000).rev().filter(|t| *t != 500) {
            st.finish(ticket);
        }
        assert_eq!(0, st.low);
        st.finish(0);
        assert_eq!(500, st.low);
        st.finish(500);
        assert_eq!(1000, st.low);
    }

    #[test]
    fn a_lone_broadcast_is_handed_over_at_once_and_leaves_no_lane() {
        let (order, handed) = order();
        order.begin("s").deliver(stored("s", 1));
        order.begin("s").deliver(stored("s", 2));
        assert_eq!(vec![1, 2], handed.offsets());
        assert_eq!(0, order.lanes());
    }

    #[test]
    fn a_message_waits_for_the_broadcasts_that_were_in_flight_when_it_was_stored() {
        let (order, handed) = order();
        let (first, second, third) = (order.begin("s"), order.begin("s"), order.begin("s"));
        third.deliver(stored("s", 3));
        second.deliver(stored("s", 1));
        assert_eq!(Vec::<u64>::new(), handed.offsets(), "the first broadcast is still in flight");
        first.deliver(stored("s", 2));
        assert_eq!(vec![1, 2, 3], handed.offsets());
        assert_eq!(0, order.lanes());
    }

    #[test]
    fn a_broadcast_taken_after_a_reply_does_not_hold_it_back() {
        let (order, handed) = order();
        let (first, second) = (order.begin("s"), order.begin("s"));
        second.deliver(stored("s", 2));
        let later = order.begin("s");
        first.deliver(stored("s", 1));
        assert_eq!(vec![1, 2], handed.offsets(), "the later broadcast is stored after offset 2");
        later.deliver(stored("s", 3));
        assert_eq!(vec![1, 2, 3], handed.offsets());
    }

    #[test]
    fn a_failed_broadcast_releases_the_messages_waiting_for_it() {
        let (order, handed) = order();
        let (failed, stored_one) = (order.begin("s"), order.begin("s"));
        stored_one.deliver(stored("s", 7));
        assert_eq!(Vec::<u64>::new(), handed.offsets());
        drop(failed);
        assert_eq!(vec![7], handed.offsets());
        assert_eq!(0, order.lanes());
    }

    #[test]
    fn streams_do_not_wait_for_each_other() {
        let (order, handed) = order();
        let pending = order.begin("a");
        order.begin("b").deliver(stored("b", 1));
        assert_eq!(vec![1], handed.offsets());
        assert_eq!(1, order.lanes());
        drop(pending);
        assert_eq!(0, order.lanes());
    }

    #[test]
    fn concurrent_broadcasts_are_handed_over_in_offset_order() {
        let (order, handed) = order();
        let next = AtomicU64::new(0);
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    for _ in 0..500 {
                        let ticket = order.begin("s");
                        // The store: offsets in the order of the requests' arrival.
                        let offset = next.fetch_add(1, Ordering::SeqCst) + 1;
                        std::thread::yield_now();
                        ticket.deliver(stored("s", offset));
                    }
                });
            }
        });
        assert_eq!((1..=4000).collect::<Vec<u64>>(), handed.offsets());
        assert_eq!(0, order.lanes());
    }

    /// Broadcasts of one stream whose hand-off waits for a full hub gate (one
    /// handing over under the stream's lane lock, the others waiting for it)
    /// leave a multi-threaded runtime to its other tasks.
    #[test]
    fn hand_offs_waiting_for_the_gate_leave_the_runtime_to_other_tasks() {
        use crate::hub::test_doubles::{ToHub, assert_waiting_publishers_leave_the_runtime, held_hub};
        let held = held_hub();
        let order = DeliveryOrder::new(Some(Arc::new(ToHub(Arc::clone(&held.0)))));
        let offsets = AtomicU64::new(0);
        assert_waiting_publishers_leave_the_runtime(3, held, move |msg| {
            let ticket = order.begin(&msg.stream);
            let offset = offsets.fetch_add(1, Ordering::SeqCst) + 1;
            ticket.deliver(StreamMessage { offset, ..msg });
        });
    }
}
