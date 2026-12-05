//! A TCP proxy between the server under test and its backend (Redis, PostgreSQL)
//! that injects faults on demand, for `soak --fault-schedule` ([`crate::faults`]).
//!
//! * [`FaultProxy::freeze`] stalls every connection until [`FaultProxy::thaw`]:
//!   nothing is forwarded either way and the sockets stay open, as with a backend
//!   that stops answering. New connections are accepted and held until the thaw.
//!   What a side sends meanwhile is held (up to [`HELD_MAX`] bytes a direction,
//!   then its writes wait) and forwarded at the thaw, unless that side closed the
//!   connection first: a connection the server gave up on during the freeze is
//!   closed at the thaw with nothing forwarded, so its commands never reach the
//!   backend late.
//! * [`FaultProxy::sever`] closes every connection on both sides at once: the server
//!   sees its connections end, as when the backend restarts.
//! * [`FaultProxy::refuse_new`] closes every new connection as soon as it is accepted
//!   while it is set, so the server's reconnection attempts fail meanwhile. The
//!   listener stays open: a connection attempt succeeds and then ends at once,
//!   rather than being refused by the operating system.
//! * [`FaultProxy::route_to`] sends new connections to another upstream (open ones
//!   stay where they are), as a load balancer that takes a server out does, for
//!   the `rolling` scenario ([`crate::scenarios::rolling`]).

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::cancel::Generation;
use crate::net::ACCEPT_BACKOFF;
use crate::runtime::rt;

/// Deadline of a connection to the backend.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Most bytes held per direction of a connection while frozen.
pub const HELD_MAX: usize = 1 << 20;
/// Size of one read.
const CHUNK: usize = 16 * 1024;

struct State {
    /// Where new connections go ([`FaultProxy::route_to`]).
    upstream: Mutex<SocketAddr>,
    frozen: watch::Sender<bool>,
    refusing: AtomicBool,
    /// The connections opened since the last [`FaultProxy::sever`].
    generation: Generation,
    /// Connections open through the proxy ([`FaultProxy::open`]).
    open: Arc<AtomicU64>,
    stop: CancellationToken,
}

pub struct FaultProxy {
    addr: SocketAddr,
    state: Arc<State>,
}

impl FaultProxy {
    /// Starts forwarding `127.0.0.1:<ephemeral>` to `upstream`.
    pub fn start(upstream: SocketAddr) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let state = Arc::new(State {
            upstream: Mutex::new(upstream),
            frozen: watch::channel(false).0,
            refusing: AtomicBool::new(false),
            generation: Generation::default(),
            open: Arc::default(),
            stop: CancellationToken::new(),
        });
        let s = Arc::clone(&state);
        rt().spawn(async move {
            let Ok(listener) = tokio::net::TcpListener::from_std(listener) else { return };
            loop {
                let accepted = tokio::select! {
                    () = s.stop.cancelled() => return,
                    a = listener.accept() => a,
                };
                let Ok((client, _)) = accepted else {
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                };
                if s.refusing.load(Ordering::SeqCst) {
                    continue; // dropped: closed at once
                }
                let open = Open::new(Arc::clone(&s.open));
                let upstream = *s.upstream.lock().unwrap_or_else(|e| e.into_inner());
                rt().spawn(forward(
                    client,
                    upstream,
                    s.frozen.subscribe(),
                    s.generation.current(),
                    s.stop.clone(),
                    open,
                ));
            }
        });
        Ok(Self { addr, state })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Connections the server holds through the proxy now (held ones included).
    pub fn open(&self) -> u64 {
        self.state.open.load(Ordering::SeqCst)
    }

    /// Stops forwarding on every connection, both ways, and holds new connections,
    /// until [`FaultProxy::thaw`].
    pub fn freeze(&self) {
        self.state.frozen.send_replace(true);
    }

    /// Resumes forwarding; what was held is delivered, except on connections
    /// that a side closed meanwhile.
    pub fn thaw(&self) {
        self.state.frozen.send_replace(false);
    }

    /// Closes every open connection on both sides.
    pub fn sever(&self) {
        self.state.generation.renew();
    }

    /// Sends the connections accepted from now on to `upstream`.
    pub fn route_to(&self, upstream: SocketAddr) {
        *self.state.upstream.lock().unwrap_or_else(|e| e.into_inner()) = upstream;
    }

    /// While `refuse` is true, every new connection is closed as soon as it is
    /// accepted.
    pub fn refuse_new(&self, refuse: bool) {
        self.state.refusing.store(refuse, Ordering::SeqCst);
    }
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        self.state.stop.cancel();
    }
}

/// Counts a connection in [`FaultProxy::open`] while it lives.
struct Open(Arc<AtomicU64>);

impl Open {
    fn new(count: Arc<AtomicU64>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Serves one accepted connection until either side closes it, the proxy severs it
/// or stops.
async fn forward(
    client: TcpStream,
    upstream: SocketAddr,
    mut frozen: watch::Receiver<bool>,
    generation: CancellationToken,
    stop: CancellationToken,
    _open: Open,
) {
    let run = async {
        let (mut client, mut held, mut buf) = (client, Vec::new(), vec![0u8; CHUNK]);
        // A connection accepted while frozen, and given up on before the thaw,
        // never reaches the backend.
        if !hold(&mut client, &mut held, &mut buf, &mut frozen).await {
            return;
        }
        let Ok(Ok(server)) = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(upstream)).await else {
            return;
        };
        let _ = (client.set_nodelay(true), server.set_nodelay(true));
        let ((cr, cw), (sr, sw)) = (client.into_split(), server.into_split());
        tokio::join!(pump(cr, sw, frozen.clone(), held, buf), pump(sr, cw, frozen, Vec::new(), vec![0u8; CHUNK]));
    };
    // Dropping the halves closes both sockets.
    tokio::select! {
        () = run => {}
        () = generation.cancelled() => {}
        () = stop.cancelled() => {}
    }
}

/// Waits until the proxy is not frozen, holding what `from` sends meanwhile in
/// `held` (up to [`HELD_MAX`] bytes; then `from`'s writes wait). Returns `false`
/// at the thaw when `from` closed or failed while frozen (its side gave up on
/// the connection: what it sent is never forwarded), or when the proxy stopped.
async fn hold<R: AsyncRead + Unpin>(
    from: &mut R,
    held: &mut Vec<u8>,
    buf: &mut [u8],
    frozen: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        if !*frozen.borrow_and_update() {
            return true;
        }
        if held.len() >= HELD_MAX {
            return frozen.wait_for(|f| !*f).await.is_ok();
        }
        tokio::select! {
            changed = frozen.changed() => if changed.is_err() { return false },
            n = from.read(buf) => match n {
                Ok(0) | Err(_) => {
                    // Even the close waits for the thaw.
                    let _ = frozen.wait_for(|f| !*f).await;
                    return false;
                }
                Ok(n) => held.extend_from_slice(&buf[..n]),
            },
        }
    }
}

/// Copies `from` to `to`, starting with `held`, while the proxy is not frozen;
/// while it is, what `from` sends is held ([`hold`]). Passes on the end of the
/// stream; a side that closes while frozen has nothing forwarded.
async fn pump<R, W>(mut from: R, mut to: W, mut frozen: watch::Receiver<bool>, mut held: Vec<u8>, mut buf: Vec<u8>)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        if !hold(&mut from, &mut held, &mut buf, &mut frozen).await {
            return; // dropping `to` closes it
        }
        if !held.is_empty() {
            if to.write_all(&held).await.is_err() {
                return;
            }
            held.clear();
        }
        match from.read(&mut buf).await {
            Ok(0) | Err(_) => {
                // A close that comes after a freeze began waits for the thaw too.
                let _ = frozen.wait_for(|f| !*f).await;
                break;
            }
            // Forwarded at once unless a freeze began meanwhile.
            Ok(n) => held.extend_from_slice(&buf[..n]),
        }
    }
    let _ = to.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::block_on;

    /// An echo server on loopback.
    fn echo() -> SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.set_nonblocking(true).expect("non-blocking");
        let addr = listener.local_addr().expect("addr");
        rt().spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("listener");
            while let Ok((mut s, _)) = listener.accept().await {
                rt().spawn(async move {
                    let (mut r, mut w) = s.split();
                    let _ = tokio::io::copy(&mut r, &mut w).await;
                });
            }
        });
        addr
    }

    /// What [`sink`] saw: bytes received and connections that ended.
    #[derive(Default)]
    struct Seen {
        received: AtomicU64,
        ended: AtomicU64,
    }

    /// A server on loopback that counts the bytes it receives and the
    /// connections that end.
    fn sink() -> (SocketAddr, Arc<Seen>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.set_nonblocking(true).expect("non-blocking");
        let addr = listener.local_addr().expect("addr");
        let seen = Arc::new(Seen::default());
        let s = Arc::clone(&seen);
        rt().spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("listener");
            while let Ok((mut conn, _)) = listener.accept().await {
                let s = Arc::clone(&s);
                rt().spawn(async move {
                    let mut buf = [0u8; 1024];
                    while let Ok(n @ 1..) = conn.read(&mut buf).await {
                        s.received.fetch_add(n as u64, Ordering::SeqCst);
                    }
                    s.ended.fetch_add(1, Ordering::SeqCst);
                });
            }
        });
        (addr, seen)
    }

    /// Polls `f` every 10 ms for up to 1 s.
    async fn eventually(f: impl Fn() -> bool) -> bool {
        for _ in 0..100 {
            if f() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        f()
    }

    async fn round_trip(s: &mut TcpStream, timeout: Duration) -> Option<Vec<u8>> {
        s.write_all(b"ping").await.ok()?;
        let mut buf = [0u8; 4];
        tokio::time::timeout(timeout, s.read_exact(&mut buf)).await.ok()?.ok()?;
        Some(buf.to_vec())
    }

    #[test]
    fn freezes_severs_and_refuses() {
        let proxy = FaultProxy::start(echo()).expect("proxy");
        block_on(async {
            let mut s = TcpStream::connect(proxy.addr()).await.expect("connect");
            assert_eq!(Some(b"ping".to_vec()), round_trip(&mut s, Duration::from_secs(2)).await);
            assert_eq!(1, proxy.open());

            proxy.freeze();
            assert_eq!(None, round_trip(&mut s, Duration::from_millis(200)).await, "frozen");
            proxy.thaw();
            // The held request and the new one are both answered.
            let mut buf = [0u8; 8];
            s.write_all(b"ping").await.expect("write");
            tokio::time::timeout(Duration::from_secs(2), s.read_exact(&mut buf)).await.expect("thawed").expect("read");
            assert_eq!(b"pingping", &buf);

            proxy.sever();
            let mut one = [0u8; 1];
            let n = tokio::time::timeout(Duration::from_secs(2), s.read(&mut one)).await.expect("severed");
            assert!(matches!(n, Ok(0) | Err(_)), "the connection ends: {n:?}");
            for _ in 0..100 {
                if proxy.open() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(0, proxy.open());

            proxy.refuse_new(true);
            let mut r = TcpStream::connect(proxy.addr()).await.expect("accepted");
            let n = tokio::time::timeout(Duration::from_secs(2), r.read(&mut one)).await.expect("refused");
            assert!(matches!(n, Ok(0) | Err(_)), "closed at once: {n:?}");
            proxy.refuse_new(false);
            let mut s = TcpStream::connect(proxy.addr()).await.expect("connect");
            assert_eq!(Some(b"ping".to_vec()), round_trip(&mut s, Duration::from_secs(2)).await);
            assert_eq!(1, proxy.open(), "the refused connection is not counted");
        });
    }

    /// What a connection sent during a freeze is not forwarded when it closed
    /// before the thaw, on a connection that was open before the freeze and on
    /// one accepted during it; on a connection still open, it is.
    #[test]
    fn connections_given_up_while_frozen_forward_nothing() {
        let (upstream, seen) = sink();
        let received = || seen.received.load(Ordering::SeqCst);
        let proxy = FaultProxy::start(upstream).expect("proxy");
        block_on(async {
            let mut before = TcpStream::connect(proxy.addr()).await.expect("connect");
            let mut kept = TcpStream::connect(proxy.addr()).await.expect("connect");
            before.write_all(b"1").await.expect("write");
            assert!(eventually(|| received() == 1).await, "forwarded before the freeze");

            proxy.freeze();
            let mut during = TcpStream::connect(proxy.addr()).await.expect("accepted while frozen");
            for s in [&mut before, &mut during, &mut kept] {
                s.write_all(b"late").await.expect("write");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop((before, during));
            tokio::time::sleep(Duration::from_millis(100)).await;
            proxy.thaw();
            assert!(eventually(|| proxy.open() == 1).await, "the connections given up on are closed at the thaw");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(5, received(), "only the open connection's bytes arrive");
            drop(kept);
        });
    }

    /// A connection closed during a freeze without sending anything stays open on
    /// the backend's side until the thaw.
    #[test]
    fn a_close_waits_for_the_thaw() {
        let (upstream, seen) = sink();
        let proxy = FaultProxy::start(upstream).expect("proxy");
        block_on(async {
            let client = TcpStream::connect(proxy.addr()).await.expect("connect");
            assert!(eventually(|| proxy.open() == 1).await);
            tokio::time::sleep(Duration::from_millis(100)).await; // connected to the backend
            proxy.freeze();
            drop(client);
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(0, seen.ended.load(Ordering::SeqCst), "the close is not forwarded while frozen");
            proxy.thaw();
            assert!(eventually(|| seen.ended.load(Ordering::SeqCst) == 1).await, "closed at the thaw");
            assert_eq!(0, seen.received.load(Ordering::SeqCst));
        });
    }
}
