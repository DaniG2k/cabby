//! The accept loop of the fake TCP servers ([`crate::fake_sentinel`],
//! [`crate::fake_redis_cluster`]): a loopback listener that serves each
//! connection on a thread of its own, and stops when dropped.

use std::collections::HashMap;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

type Connections = Arc<Mutex<HashMap<u64, TcpStream>>>;

fn lock(conns: &Mutex<HashMap<u64, TcpStream>>) -> MutexGuard<'_, HashMap<u64, TcpStream>> {
    conns.lock().unwrap_or_else(|e| e.into_inner())
}

/// A running server. Dropping it stops accepting, joins the accept thread and
/// closes the connections still open, which ends their threads.
pub(crate) struct LoopbackServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    conns: Connections,
    accept: Option<JoinHandle<()>>,
}

impl LoopbackServer {
    /// Listens on `127.0.0.1:<any port>` (`what` names the server in a panic) and
    /// runs `serve` for each connection on its own thread.
    pub(crate) fn start(what: &str, serve: impl Fn(TcpStream) + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| panic!("binding {what}: {e}"));
        let addr = listener.local_addr().unwrap_or_else(|e| panic!("address of {what}: {e}"));
        let stop = Arc::new(AtomicBool::new(false));
        let conns = Connections::default();
        let serve = Arc::new(serve);
        let (st, cs) = (Arc::clone(&stop), Arc::clone(&conns));
        let accept = std::thread::spawn(move || {
            for (id, conn) in (0u64..).zip(listener.incoming()) {
                if st.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(conn) = conn else { continue };
                let Ok(handle) = conn.try_clone() else { continue };
                lock(&cs).insert(id, handle);
                let (serve, cs) = (Arc::clone(&serve), Arc::clone(&cs));
                std::thread::spawn(move || {
                    serve(conn);
                    lock(&cs).remove(&id);
                });
            }
        });
        Self { addr, stop, conns, accept: Some(accept) }
    }

    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wakes the blocking accept.
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_secs(1));
        if let Some(t) = self.accept.take() {
            let _ = t.join();
        }
        for conn in lock(&self.conns).values() {
            let _ = conn.shutdown(Shutdown::Both);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};

    use super::*;

    /// A dropped server closes the connections still open. (That a new connect is
    /// refused is not checked: a child process another test starts holds a copy
    /// of the listener until its exec.)
    #[test]
    fn a_dropped_server_closes_its_connections() {
        let server = LoopbackServer::start("an echo server", |mut conn| {
            let mut buf = [0; 64];
            while let Ok(n @ 1..) = conn.read(&mut buf) {
                if conn.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
        });
        let addr = server.addr();
        let mut client = TcpStream::connect(addr).expect("connect");
        client.set_read_timeout(Some(Duration::from_secs(5))).expect("timeout");
        client.write_all(b"ping").expect("write");
        let mut buf = [0; 4];
        client.read_exact(&mut buf).expect("echo");
        assert_eq!(b"ping", &buf);

        drop(server);
        assert_eq!(0, client.read(&mut buf).expect("closed, not timed out"), "the connection is closed");
    }
}
