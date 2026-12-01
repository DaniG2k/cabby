//! Disconnects that start on threads that must not wait: a slow client's on
//! a hub gate (the gate's other deliveries are not held while the session
//! detaches from the node), and those of timers and write drains on the task
//! pool, whose workers keep their thread while they wait. The session closes
//! on that thread; detaching it from the node (the hub, the broker, the
//! Disconnect call, which may each wait on the network) runs on the command
//! pool, where such waits give their seat up (D-036).

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::common::{DISCONNECT_TYPE, SLOW_CLIENT_REASON, StreamMessage};
use cabby_core::encoders::SentFrame;

use super::test_support::{Fixture, wait_until};
use super::{Config, Connection, ConnectionError, Disconnector, NodeError, Session, SessionOption};
use crate::rpc::Context;

const DEADLINE: Duration = Duration::from_secs(5);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A gate that stays shut until opened (and is opened when dropped, so a
/// failing test leaves no thread waiting on it).
#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn pass(&self) {
        let mut open = lock(&self.open);
        while !*open {
            open = self.changed.wait(open).unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn open(&self) {
        *lock(&self.open) = true;
        self.changed.notify_all();
    }
}

struct OpenOnDrop(Vec<Arc<Gate>>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.iter().for_each(|g| g.open());
    }
}

/// A client that takes nothing until its gate opens, then records what it
/// gets: its session's queue fills up.
struct Stalled {
    gate: Arc<Gate>,
    written: Mutex<Vec<serde_json::Value>>,
    closed: Mutex<Option<i32>>,
}

impl Connection for Stalled {
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        self.gate.pass();
        lock(&self.written).push(serde_json::from_slice(msg).unwrap_or_default());
        Ok(())
    }
    fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, code: i32, _reason: &str) {
        *lock(&self.closed) = Some(code);
    }
}

/// A Disconnect call that takes until its gate opens: the inline disconnector
/// waiting for a slow RPC (or a broker round trip on the way there). Records
/// the thread each call runs on.
struct SlowDisconnect {
    gate: Arc<Gate>,
    threads: Mutex<Vec<String>>,
    done: Mutex<usize>,
}

impl SlowDisconnect {
    fn new(gate: Arc<Gate>) -> Arc<Self> {
        Arc::new(Self { gate, threads: Mutex::default(), done: Mutex::default() })
    }

    /// One that returns at once.
    fn quick() -> Arc<Self> {
        let gate = Arc::new(Gate::default());
        gate.open();
        Self::new(gate)
    }

    fn done(&self) -> usize {
        *lock(&self.done)
    }
}

impl Disconnector for SlowDisconnect {
    fn run(&self) -> Result<(), NodeError> {
        Ok(())
    }
    fn shutdown(&self, _ctx: &Context) -> Result<(), NodeError> {
        Ok(())
    }
    fn enqueue(&self, _session: Arc<Session>) -> Result<(), NodeError> {
        lock(&self.threads).push(std::thread::current().name().unwrap_or_default().to_owned());
        self.gate.pass();
        *lock(&self.done) += 1;
        Ok(())
    }
    fn size(&self) -> usize {
        0
    }
}

fn broadcast(f: &Fixture, stream: &str, text: &str) {
    let data = serde_json::json!(text).to_string();
    f.node.broadcast(&StreamMessage { stream: stream.to_owned(), data, ..Default::default() });
}

/// Two streams on the one hub gate: `slow`'s client takes nothing, so its
/// queue overflows and the session is disconnected while its Disconnect call
/// waits. Meanwhile the gate goes on delivering `other`'s messages. The
/// session's close and its disconnect message happen on the gate; detaching
/// it from the node (the hub, the broker, the Disconnect call) runs on the
/// command pool. Before, all of it ran on the gate, which delivered nothing
/// else until the Disconnect call returned.
#[test]
fn a_slow_clients_disconnect_holds_no_other_delivery() {
    let f = Fixture::with_config(Config { hub_gopool_size: 1, ..Config::new() });
    let (client_gate, rpc_gate) = (Arc::new(Gate::default()), Arc::new(Gate::default()));
    let _open = OpenOnDrop(vec![client_gate.clone(), rpc_gate.clone()]);
    let disconnector = SlowDisconnect::new(rpc_gate.clone());
    f.node.set_disconnector(disconnector.clone());

    f.pubsub.activate("a");
    f.pubsub.activate("b");
    let client = Arc::new(Stalled { gate: client_gate.clone(), written: Mutex::default(), closed: Mutex::default() });
    let slow = f.session_over("slow", client.clone(), vec![SessionOption::MaxPendingSize(64)]);
    slow.mark_disconnectable(true);
    f.spawn_subscribe(&slow, "a", None).join().unwrap();
    let other = f.session("other");
    f.spawn_subscribe(&other, "b", None).join().unwrap();
    f.conn("other").wait_frames(1);

    // The client takes nothing: a few broadcasts overflow the queue.
    for i in 0..10 {
        broadcast(&f, "a", &format!("to the slow client {i}"));
    }
    wait_until("the slow client's Disconnect call", || !lock(&disconnector.threads).is_empty());
    assert!(slow.is_closed(), "the session is closed at once");

    broadcast(&f, "b", "hello");
    f.conn("other").wait_frames(2);
    assert_eq!(vec!["message:hello"], f.conn("other").messages(), "delivered while the Disconnect call waits");
    assert_eq!(0, disconnector.done(), "the Disconnect call is still waiting");
    assert_eq!(vec!["cabby-command"], *lock(&disconnector.threads), "detached on the command pool");

    // The client still gets the disconnect message, then the close.
    rpc_gate.open();
    client_gate.open();
    wait_until("the close frame", || lock(&client.closed).is_some());
    let last = lock(&client.written).last().cloned().unwrap_or_default();
    assert_eq!(serde_json::json!({"type": DISCONNECT_TYPE, "reason": SLOW_CLIENT_REASON, "reconnect": true}), last);
    let deadline = Instant::now() + DEADLINE;
    while disconnector.done() == 0 {
        assert!(Instant::now() < deadline, "the Disconnect call returns");
        std::thread::yield_now();
    }
}

/// A connection whose writes fail.
struct Broken;

impl Connection for Broken {
    fn write(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("broken pipe".into()))
    }
    fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("broken pipe".into()))
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("broken pipe".into()))
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, _code: i32, _reason: &str) {}
}

/// A failed write, found by the session's write drain on the task pool:
/// the session is detached from the node on the command pool, once. Before,
/// the drain's worker did it, and waited for the broker meanwhile.
#[test]
fn a_failed_write_detaches_the_session_on_the_command_pool() {
    let f = Fixture::new();
    let disconnector = SlowDisconnect::quick();
    f.node.set_disconnector(disconnector.clone());
    let s = f.session_over("broken", Arc::new(Broken), Vec::new());
    s.mark_disconnectable(true);

    s.send_frame(SentFrame::text(b"{}".to_vec()));
    wait_until("the Disconnect call", || disconnector.done() > 0);
    assert!(s.is_closed());
    assert_eq!(0, f.node.size(), "removed from the hub");
    assert_eq!(vec!["cabby-command"], *lock(&disconnector.threads), "detached on the command pool, once");
}

/// A pong timeout, fired on the task pool: the session is detached from the
/// node on the command pool, once. Before, the timer's worker did it.
#[test]
fn a_pong_timeout_detaches_the_session_on_the_command_pool() {
    let f = Fixture::new();
    let disconnector = SlowDisconnect::quick();
    f.node.set_disconnector(disconnector.clone());
    let timers = vec![
        SessionOption::PingInterval(Duration::from_millis(50)),
        SessionOption::PongTimeout(Duration::from_millis(50)),
    ];
    let s = f.client("silent", timers);
    f.node.authenticated(&s, "silent");
    s.mark_disconnectable(true);

    wait_until("the Disconnect call", || disconnector.done() > 0);
    assert!(s.is_closed());
    assert_eq!(0, f.node.size(), "removed from the hub");
    assert_eq!(vec!["cabby-command"], *lock(&disconnector.threads), "detached on the command pool, once");
}
