//! A TCP proxy between the server under test and its backend (Redis, PostgreSQL)
//! that injects faults on demand, for `soak --fault-schedule` ([`crate::faults`]).
//!
//! * [`FaultProxy::freeze`] stalls every connection until [`FaultProxy::thaw`]:
//!   nothing is forwarded either way and the sockets stay open, as with a backend
//!   that stops answering. New connections are accepted and held until the thaw.
//! * [`FaultProxy::sever`] closes every connection on both sides at once: the server
//!   sees its connections end, as when the backend restarts.
//! * [`FaultProxy::refuse_new`] closes every new connection as soon as it is accepted
//!   while it is set, so the server's reconnection attempts fail meanwhile.

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::runtime::rt;

/// Deadline of a connection to the backend.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

struct State {
    frozen: watch::Sender<bool>,
    refusing: AtomicBool,
    /// The connections opened since the last [`FaultProxy::sever`] end when it is
    /// cancelled; `sever` puts a new one in its place.
    generation: Mutex<CancellationToken>,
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
            frozen: watch::channel(false).0,
            refusing: AtomicBool::new(false),
            generation: Mutex::new(CancellationToken::new()),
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
                let Ok((client, _)) = accepted else { continue };
                if s.refusing.load(Ordering::SeqCst) {
                    continue; // dropped: closed at once
                }
                let generation = s.generation.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let open = Open::new(Arc::clone(&s.open));
                rt().spawn(forward(client, upstream, s.frozen.subscribe(), generation, s.stop.clone(), open));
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

    /// Resumes forwarding; data read before the freeze is delivered.
    pub fn thaw(&self) {
        self.state.frozen.send_replace(false);
    }

    /// Closes every open connection on both sides.
    pub fn sever(&self) {
        let old = std::mem::take(&mut *self.state.generation.lock().unwrap_or_else(|e| e.into_inner()));
        old.cancel();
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
        if frozen.wait_for(|f| !*f).await.is_err() {
            return;
        }
        let Ok(Ok(server)) = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(upstream)).await else {
            return;
        };
        let _ = (client.set_nodelay(true), server.set_nodelay(true));
        let ((cr, cw), (sr, sw)) = (client.into_split(), server.into_split());
        tokio::join!(pump(cr, sw, frozen.clone()), pump(sr, cw, frozen));
    };
    // Dropping the halves closes both sockets.
    tokio::select! {
        () = run => {}
        () = generation.cancelled() => {}
        () = stop.cancelled() => {}
    }
}

/// Copies `from` to `to` while the proxy is not frozen; a chunk read just before a
/// freeze waits for the thaw. Passes on the end of the stream.
async fn pump(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, mut frozen: watch::Receiver<bool>) {
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        if frozen.wait_for(|f| !*f).await.is_err() {
            return;
        }
        let n = match from.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        if frozen.wait_for(|f| !*f).await.is_err() || to.write_all(&buf[..n]).await.is_err() {
            return;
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
}
