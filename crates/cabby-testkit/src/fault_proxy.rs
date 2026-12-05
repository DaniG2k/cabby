//! A TCP proxy that injects faults between a server under test and Redis.
//!
//! Used to pin fixes for upstream issues where a node silently stops receiving
//! pub/sub broadcasts (AnyCable issue 275): the proxy can drop a subscription
//! behind the server's back (by injecting `UNSUBSCRIBE` on its subscriber
//! connection) or sever the Redis side of that connection while leaving the
//! server's socket half-open (no FIN, no RST; it just goes silent).
//!
//! Connections are classified as *subscriber* connections once the client sends
//! a `SUBSCRIBE`/`PSUBSCRIBE`/`SSUBSCRIBE` command through them.
//!
//! [`FaultProxy::freeze`] stalls every connection (a black hole: nothing is
//! forwarded either way, sockets stay open) until [`FaultProxy::thaw`]; it works
//! for any TCP protocol (Redis, NATS).
//!
//! [`FaultProxy::sever_on`] severs one connection at the moment the server
//! sends given bytes: they never arrive, and its socket stays half-open.
//! [`FaultProxy::sever_every_on`] does that to every connection that sends
//! them, until the proxy is dropped. [`FaultProxy::start_dropping`] does it
//! to every request until [`FaultProxy::stop_dropping`]: Redis runs none of
//! them.
//!
//! [`FaultProxy::subscribed_since`] tells when subscriber connections sent
//! their first `SUBSCRIBE` and got the first reply after it.
//!
//! [`FaultProxy::close_where`] closes, on both sides, every connection whose
//! first bytes from the server contain given bytes (a Redis `SUBSCRIBE`, a
//! NATS `SUB` of a given subject, a Postgres `application_name`): the server sees the
//! connection end at once. [`FaultProxy::refuse_new`] closes every new
//! connection as soon as it is accepted, until it is called with `false`: the
//! server's reconnection attempts fail meanwhile, while its other connections
//! go on.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// How many of the first bytes a connection's client sends are kept
/// ([`FaultProxy::close_where`]).
const TRANSCRIPT_LIMIT: usize = 16 * 1024;

struct Conn {
    /// Writes towards Redis are serialized so injected commands never interleave
    /// with the client's own bytes.
    upstream: Mutex<Option<TcpStream>>,
    /// The client's socket, for [`FaultProxy::close_where`].
    client: TcpStream,
    subscriber: AtomicBool,
    /// When the client first sent a (P/S)SUBSCRIBE, and when the first reply
    /// read after it reached the client.
    subscribed_at: OnceLock<Instant>,
    confirmed_at: OnceLock<Instant>,
    severed: AtomicBool,
    /// The first [`TRANSCRIPT_LIMIT`] bytes the client sent.
    transcript: Mutex<Vec<u8>>,
}

/// A subscriber connection's first `SUBSCRIBE` ([`FaultProxy::subscribed_since`]).
#[derive(Clone, Copy, Debug)]
pub struct Subscribed {
    pub at: Instant,
    pub confirmed: Option<Instant>,
}

pub struct FaultProxy {
    addr: SocketAddr,
    conns: Arc<Mutex<Vec<Arc<Conn>>>>,
    stop: Arc<AtomicBool>,
    frozen: Arc<AtomicBool>,
    /// See [`FaultProxy::start_dropping`].
    dropping: Arc<AtomicBool>,
    /// See [`FaultProxy::sever_on`]; taken when it happens.
    sever_on: Arc<Mutex<Option<Vec<u8>>>>,
    /// See [`FaultProxy::sever_every_on`]; kept.
    sever_every_on: Arc<Mutex<Option<Vec<u8>>>>,
    /// See [`FaultProxy::cut_after`]; taken when it happens.
    cut_after: Arc<Mutex<Option<Vec<u8>>>>,
    /// See [`FaultProxy::refuse_new`].
    refusing: Arc<AtomicBool>,
}

/// Waits while the proxy is frozen.
fn hold(frozen: &AtomicBool) {
    while frozen.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Whether a client chunk carries a (P/S)SUBSCRIBE command (not UNSUBSCRIBE).
fn is_subscribe(chunk: &[u8]) -> bool {
    let upper: Vec<u8> = chunk.iter().map(u8::to_ascii_uppercase).collect();
    upper.windows(9).enumerate().any(|(i, w)| w == b"SUBSCRIBE" && !(i >= 2 && &upper[i - 2..i] == b"UN"))
}

/// Awaits `bytes` (see [`take_match`]). They must not be empty: a chunk
/// cannot be searched for nothing, so the caller is told at once instead of
/// the forwarding thread failing on the next chunk.
fn await_bytes(slot: &Mutex<Option<Vec<u8>>>, bytes: &[u8]) {
    assert!(!bytes.is_empty(), "the fault proxy needs bytes to look for");
    *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(bytes.to_vec());
}

/// Whether the chunk contains the awaited bytes; `once`: they are then
/// awaited no more.
fn take_match(sever_on: &Mutex<Option<Vec<u8>>>, chunk: &[u8], once: bool) -> bool {
    let mut awaited = sever_on.lock().unwrap_or_else(|e| e.into_inner());
    let found = awaited.as_ref().is_some_and(|b| chunk.windows(b.len()).any(|w| w == b));
    if found && once {
        *awaited = None;
    }
    found
}

impl Conn {
    /// Closes the upstream side; the client's stays open and silent.
    fn sever(&self) {
        self.severed.store(true, Ordering::SeqCst);
        if let Some(s) = self.upstream.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    /// Keeps the start of what the client sent.
    fn record(&self, chunk: &[u8]) {
        let mut transcript = self.transcript.lock().unwrap_or_else(|e| e.into_inner());
        let room = TRANSCRIPT_LIMIT.saturating_sub(transcript.len());
        transcript.extend_from_slice(&chunk[..chunk.len().min(room)]);
    }

    fn sent(&self, bytes: &[u8]) -> bool {
        let transcript = self.transcript.lock().unwrap_or_else(|e| e.into_inner());
        transcript.windows(bytes.len()).any(|w| w == bytes)
    }
}

impl FaultProxy {
    /// Starts forwarding `127.0.0.1:<ephemeral>` to `upstream`.
    pub fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("binding fault proxy");
        let addr = listener.local_addr().expect("proxy addr");
        let conns: Arc<Mutex<Vec<Arc<Conn>>>> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let frozen = Arc::new(AtomicBool::new(false));
        let dropping = Arc::new(AtomicBool::new(false));
        let sever_on: Arc<Mutex<Option<Vec<u8>>>> = Arc::default();
        let sever_every_on: Arc<Mutex<Option<Vec<u8>>>> = Arc::default();
        let cut_after: Arc<Mutex<Option<Vec<u8>>>> = Arc::default();
        let refusing = Arc::new(AtomicBool::new(false));
        let (c, st, fz) = (Arc::clone(&conns), Arc::clone(&stop), Arc::clone(&frozen));
        let (sv, se) = (Arc::clone(&sever_on), Arc::clone(&sever_every_on));
        let (ca, dr, rf) = (Arc::clone(&cut_after), Arc::clone(&dropping), Arc::clone(&refusing));
        std::thread::spawn(move || {
            for client in listener.incoming() {
                if st.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(client) = client else { continue };
                if rf.load(Ordering::SeqCst) {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                }
                hold(&fz);
                let Ok(server) = TcpStream::connect_timeout(&upstream, Duration::from_secs(5)) else {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                };
                let conn = Arc::new(Conn {
                    upstream: Mutex::new(Some(server.try_clone().expect("clone upstream"))),
                    client: client.try_clone().expect("clone client"),
                    subscriber: AtomicBool::new(false),
                    subscribed_at: OnceLock::new(),
                    confirmed_at: OnceLock::new(),
                    severed: AtomicBool::new(false),
                    transcript: Mutex::default(),
                });
                c.lock().unwrap_or_else(|e| e.into_inner()).push(Arc::clone(&conn));
                // client -> Redis
                let (mut from_client, cn) = (client.try_clone().expect("clone client"), Arc::clone(&conn));
                let (f, sv, se) = (Arc::clone(&fz), Arc::clone(&sv), Arc::clone(&se));
                let (ca, dr) = (Arc::clone(&ca), Arc::clone(&dr));
                std::thread::spawn(move || {
                    let mut buf = [0u8; 16 * 1024];
                    while let Ok(n @ 1..) = from_client.read(&mut buf) {
                        hold(&f);
                        if cn.severed.load(Ordering::SeqCst) {
                            continue; // half-open: swallow everything
                        }
                        cn.record(&buf[..n]);
                        if dr.load(Ordering::SeqCst)
                            || take_match(&sv, &buf[..n], true)
                            || take_match(&se, &buf[..n], false)
                        {
                            cn.sever();
                            continue;
                        }
                        if take_match(&ca, &buf[..n], true) {
                            // Redis gets the request; its reply never reaches the client.
                            cn.severed.store(true, Ordering::SeqCst);
                            if let Some(s) = cn.upstream.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                                let _ = s.write_all(&buf[..n]);
                            }
                            std::thread::sleep(Duration::from_millis(50));
                            cn.sever();
                            continue;
                        }
                        if is_subscribe(&buf[..n]) {
                            cn.subscriber.store(true, Ordering::SeqCst);
                            let _ = cn.subscribed_at.set(Instant::now());
                        }
                        let mut up = cn.upstream.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(s) = up.as_mut()
                            && s.write_all(&buf[..n]).is_err()
                        {
                            break;
                        }
                    }
                    if !cn.severed.load(Ordering::SeqCst)
                        && let Some(s) = cn.upstream.lock().unwrap_or_else(|e| e.into_inner()).as_ref()
                    {
                        let _ = s.shutdown(Shutdown::Write);
                    }
                });
                // Redis -> client
                let (mut from_server, mut to_client, cn) = (server, client, conn);
                let f = Arc::clone(&fz);
                std::thread::spawn(move || {
                    let mut buf = [0u8; 16 * 1024];
                    while let Ok(n @ 1..) = from_server.read(&mut buf) {
                        hold(&f);
                        // The client sends a SUBSCRIBE only after the replies
                        // to the commands that open its connection.
                        let reply_to_subscribe = cn.subscribed_at.get().is_some();
                        if cn.severed.load(Ordering::SeqCst) || to_client.write_all(&buf[..n]).is_err() {
                            break;
                        }
                        if reply_to_subscribe {
                            let _ = cn.confirmed_at.set(Instant::now());
                        }
                    }
                    // A severed connection stays open towards the client, silently.
                    if !cn.severed.load(Ordering::SeqCst) {
                        let _ = to_client.shutdown(Shutdown::Write);
                    }
                });
            }
        });
        Self { addr, conns, stop, frozen, dropping, sever_on, sever_every_on, cut_after, refusing }
    }

    /// Stops forwarding on every connection, both ways, and holds new
    /// connections, until [`FaultProxy::thaw`]: the server sees a stalled peer.
    pub fn freeze(&self) {
        self.frozen.store(true, Ordering::SeqCst);
    }

    /// Resumes forwarding (data held meanwhile is delivered).
    pub fn thaw(&self) {
        self.frozen.store(false, Ordering::SeqCst);
    }

    /// Until [`FaultProxy::stop_dropping`], drops every request the server
    /// sends and severs its connection (as [`FaultProxy::sever_on`]): Redis
    /// runs none of them, and the server's sockets stay open and silent.
    pub fn start_dropping(&self) {
        self.dropping.store(true, Ordering::SeqCst);
    }

    /// Forwards the requests of new connections again.
    pub fn stop_dropping(&self) {
        self.dropping.store(false, Ordering::SeqCst);
    }

    /// Forwards the next chunk the server sends that contains `bytes` (in one
    /// chunk), then severs that connection, once: Redis runs the request, and
    /// its reply never reaches the server, whose side stays open and silent.
    pub fn cut_after(&self, bytes: &[u8]) {
        await_bytes(&self.cut_after, bytes);
    }

    /// Severs the connection on which the server next sends `bytes` (in one
    /// chunk), once: the upstream side closes without getting them, the
    /// server's side stays open and silent.
    pub fn sever_on(&self, bytes: &[u8]) {
        await_bytes(&self.sever_on, bytes);
    }

    /// Severs every connection on which the server sends `bytes` (in one
    /// chunk), as [`FaultProxy::sever_on`] does once, until the proxy is
    /// dropped.
    pub fn sever_every_on(&self, bytes: &[u8]) {
        await_bytes(&self.sever_every_on, bytes);
    }

    /// Waits until [`FaultProxy::sever_on`] has happened.
    pub fn await_severed(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while self.sever_on.lock().unwrap_or_else(|e| e.into_inner()).is_some() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        true
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    fn subscribers(&self) -> Vec<Arc<Conn>> {
        let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        conns
            .iter()
            .filter(|c| c.subscriber.load(Ordering::SeqCst) && !c.severed.load(Ordering::SeqCst))
            .cloned()
            .collect()
    }

    /// Waits until at least one live subscriber connection exists.
    pub fn await_subscriber(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if !self.subscribers().is_empty() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }

    /// The connections whose client sent its first (P/S)SUBSCRIBE after
    /// `since`, in that order: when it sent it, and when the first reply after
    /// it reached the client (`None`: none yet).
    pub fn subscribed_since(&self, since: Instant) -> Vec<Subscribed> {
        let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        let mut subscribed: Vec<Subscribed> = conns
            .iter()
            .filter_map(|c| {
                let at = *c.subscribed_at.get()?;
                (at >= since).then(|| Subscribed { at, confirmed: c.confirmed_at.get().copied() })
            })
            .collect();
        subscribed.sort_by_key(|s| s.at);
        subscribed
    }

    /// Sends a Redis command (RESP array) to Redis on every live subscriber
    /// connection, as if the server had sent it. Returns how many connections
    /// received it.
    pub fn inject_command(&self, args: &[&str]) -> usize {
        let mut cmd = format!("*{}\r\n", args.len());
        for a in args {
            cmd.push_str(&format!("${}\r\n{a}\r\n", a.len()));
        }
        let mut n = 0;
        for c in self.subscribers() {
            let mut up = c.upstream.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(s) = up.as_mut()
                && s.write_all(cmd.as_bytes()).is_ok()
            {
                n += 1;
            }
        }
        n
    }

    /// Closes the Redis side of every live subscriber connection while keeping
    /// the server's side open and silent (a half-open connection). Returns how
    /// many connections were severed.
    pub fn sever_subscribers(&self) -> usize {
        let subs = self.subscribers();
        for c in &subs {
            c.sever();
        }
        subs.len()
    }

    /// Closes both sides of every live connection whose first bytes from the
    /// server contain `bytes`; returns how many were closed.
    pub fn close_where(&self, bytes: &[u8]) -> usize {
        assert!(!bytes.is_empty(), "close_where needs bytes to look for");
        let matching: Vec<Arc<Conn>> = {
            let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
            conns.iter().filter(|c| !c.severed.load(Ordering::SeqCst) && c.sent(bytes)).cloned().collect()
        };
        for c in &matching {
            c.sever();
            let _ = c.client.shutdown(Shutdown::Both);
        }
        matching.len()
    }

    /// While `refuse` is true, every new connection is closed as soon as it
    /// is accepted.
    pub fn refuse_new(&self, refuse: bool) {
        self.refusing.store(refuse, Ordering::SeqCst);
    }
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.frozen.store(false, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
    }
}

#[cfg(test)]
mod tests {
    /// Empty bytes are refused when they are set, in the caller's thread
    /// (they used to make the forwarding thread panic on the next chunk).
    #[test]
    fn awaited_bytes_must_not_be_empty() {
        let proxy = super::FaultProxy::start(std::net::SocketAddr::from(([127, 0, 0, 1], 9)));
        type Setter = fn(&super::FaultProxy, &[u8]);
        let setters: [Setter; 3] =
            [super::FaultProxy::sever_on, super::FaultProxy::sever_every_on, super::FaultProxy::cut_after];
        for set in setters {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| set(&proxy, b"")));
            assert!(r.is_err(), "empty bytes were accepted");
            set(&proxy, b"PUBLISH");
        }
    }

    #[test]
    fn classifies_subscribe_commands() {
        assert!(super::is_subscribe(b"*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\na\r\n"));
        assert!(super::is_subscribe(b"*2\r\n$10\r\nPSUBSCRIBE\r\n$1\r\na\r\n"));
        assert!(!super::is_subscribe(b"*2\r\n$11\r\nUNSUBSCRIBE\r\n$1\r\na\r\n"));
        assert!(!super::is_subscribe(b"*3\r\n$7\r\nPUBLISH\r\n$1\r\na\r\n$1\r\nb\r\n"));
    }
}
