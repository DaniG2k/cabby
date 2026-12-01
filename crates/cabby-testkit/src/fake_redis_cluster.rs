//! A fake single-node Redis Cluster for pub/sub: it owns every slot, answers
//! the connection handshakes of the `redis` crate and rueidis (RESP2 and
//! RESP3), `CLUSTER SLOTS`, `PING`, `SUBSCRIBE`/`UNSUBSCRIBE` and `PUBLISH`
//! (delivered to its subscribers), and records every `PUBLISH` with the name
//! of the connection that sent it (`CLIENT SETNAME`, or `SETNAME` in `HELLO`).
//! It also answers `INFO` and `SCRIPT LOAD` (for the Redis broker's start)
//! and can report a second master at another address
//! ([`FakeRedisCluster::with_second_master`]).
//!
//! A real cluster node routes keyed commands by slot; clients check that a
//! pipeline stays within one slot. That client-side check is what the fake
//! exercises: a server publishing a batch of channels in one pipeline fails
//! against any cluster (review finding H6).

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::loopback_server::LoopbackServer;

type Writer = Arc<Mutex<TcpStream>>;

struct Client {
    writer: Writer,
    resp3: bool,
    name: Option<String>,
}

#[derive(Default)]
struct State {
    /// Channel -> subscribed connections (by id).
    subscribers: HashMap<Vec<u8>, Vec<u64>>,
    clients: HashMap<u64, Client>,
    published: Vec<String>,
    /// The name of the connection of each of `published`.
    publishers: Vec<Option<String>>,
    /// Command names (with the subcommand for `CLUSTER` and `CLIENT`).
    commands: Vec<String>,
}

/// A running fake node; stops (and closes its connections) when dropped.
pub struct FakeRedisCluster {
    server: LoopbackServer,
    state: Arc<Mutex<State>>,
}

/// The slots the fake owns, and those of a second master.
#[derive(Clone, Copy)]
enum Slots {
    All,
    Half { second: SocketAddr },
}

fn bulk(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(format!("${}\r\n", b.len()).as_bytes());
    out.extend_from_slice(b);
    out.extend_from_slice(b"\r\n");
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Reads one command: a RESP array of bulk strings, or an inline command.
fn read_command(r: &mut impl BufRead) -> Option<Vec<Vec<u8>>> {
    let mut line = Vec::new();
    if r.read_until(b'\n', &mut line).ok()? == 0 {
        return None;
    }
    let line = line.strip_suffix(b"\r\n").unwrap_or(&line).to_vec();
    let Some(n) = line.strip_prefix(b"*") else {
        return Some(line.split(|b| *b == b' ').filter(|p| !p.is_empty()).map(<[u8]>::to_vec).collect());
    };
    let n: usize = std::str::from_utf8(n).ok()?.parse().ok()?;
    let mut args = Vec::with_capacity(n);
    for _ in 0..n {
        let mut head = Vec::new();
        r.read_until(b'\n', &mut head).ok()?;
        let len: usize = std::str::from_utf8(head.strip_prefix(b"$")?.strip_suffix(b"\r\n")?).ok()?.parse().ok()?;
        let mut arg = vec![0; len + 2];
        r.read_exact(&mut arg).ok()?;
        arg.truncate(len);
        args.push(arg);
    }
    Some(args)
}

impl FakeRedisCluster {
    /// Starts the node; each `PUBLISH` takes `publish_delay` (so that clients
    /// queue up publications and batch them).
    pub fn start(publish_delay: Duration) -> Self {
        Self::start_with(publish_delay, Slots::All)
    }

    /// A node that owns slots 0 to 8191 and reports slots 8192 to 16383 on
    /// a master at `second` (an address that refuses connections, a frozen
    /// fault proxy).
    pub fn with_second_master(second: SocketAddr) -> Self {
        Self::start_with(Duration::ZERO, Slots::Half { second })
    }

    fn start_with(publish_delay: Duration, slots: Slots) -> Self {
        let state: Arc<Mutex<State>> = Arc::default();
        let st = Arc::clone(&state);
        let next_id = AtomicU64::new(1);
        let server = LoopbackServer::start("the fake cluster", move |conn| {
            let id = next_id.fetch_add(1, Ordering::SeqCst);
            // The node's own address, for CLUSTER SLOTS.
            let Ok(addr) = conn.local_addr() else { return };
            serve(id, conn, addr, slots, &st, publish_delay);
        });
        Self { server, state }
    }

    pub fn addr(&self) -> SocketAddr {
        self.server.addr()
    }

    /// The channels of every `PUBLISH` received, in arrival order.
    pub fn published(&self) -> Vec<String> {
        lock(&self.state).published.clone()
    }

    /// The client name of the connection of every `PUBLISH`, in arrival order.
    pub fn publisher_names(&self) -> Vec<Option<String>> {
        lock(&self.state).publishers.clone()
    }

    /// Every command received (`CLUSTER SLOTS`, `PUBLISH`, ...), in arrival order.
    pub fn commands(&self) -> Vec<String> {
        lock(&self.state).commands.clone()
    }
}

/// One `CLUSTER SLOTS` range: `[first, last, [ip, port, id]]`.
fn slot_range(out: &mut Vec<u8>, first: u16, last: u16, node: SocketAddr, id: u8) {
    out.extend_from_slice(format!("*3\r\n:{first}\r\n:{last}\r\n*3\r\n").as_bytes());
    bulk(out, node.ip().to_string().as_bytes());
    out.extend_from_slice(format!(":{}\r\n", node.port()).as_bytes());
    bulk(out, &[id; 40]);
}

fn serve(id: u64, conn: TcpStream, addr: SocketAddr, slots: Slots, state: &Mutex<State>, publish_delay: Duration) {
    let writer: Writer = Arc::new(Mutex::new(conn.try_clone().expect("clone fake cluster connection")));
    lock(state).clients.insert(id, Client { writer: Arc::clone(&writer), resp3: false, name: None });
    let mut reader = BufReader::new(conn);
    while let Some(args) = read_command(&mut reader) {
        let Some(name) = args.first().map(|a| a.to_ascii_uppercase()) else { continue };
        let resp3 = {
            let mut st = lock(state);
            let mut cmd = String::from_utf8_lossy(&name).into_owned();
            if matches!(name.as_slice(), b"CLUSTER" | b"CLIENT")
                && let Some(sub) = args.get(1)
            {
                cmd.push(' ');
                cmd.push_str(&String::from_utf8_lossy(sub).to_ascii_uppercase());
            }
            st.commands.push(cmd);
            st.clients.get(&id).is_some_and(|c| c.resp3)
        };
        let mut out = Vec::new();
        match name.as_slice() {
            b"HELLO" => {
                let v3 = args.get(1).is_some_and(|v| v == b"3");
                let name = args.iter().position(|a| a.eq_ignore_ascii_case(b"SETNAME")).and_then(|i| args.get(i + 1));
                if let Some(c) = lock(state).clients.get_mut(&id) {
                    c.resp3 = v3;
                    if let Some(name) = name {
                        c.name = Some(String::from_utf8_lossy(name).into_owned());
                    }
                }
                // 6.2: rueidis probes with CLUSTER SLOTS (CLUSTER SHARDS from 7.0).
                out.extend_from_slice(if v3 { b"%3\r\n" } else { b"*6\r\n" });
                for (k, v) in [("server", "redis"), ("version", "6.2.0")] {
                    bulk(&mut out, k.as_bytes());
                    bulk(&mut out, v.as_bytes());
                }
                bulk(&mut out, b"proto");
                out.extend_from_slice(if v3 { b":3\r\n" } else { b":2\r\n" });
            }
            b"CLIENT" if args.get(1).is_some_and(|a| a.eq_ignore_ascii_case(b"SETNAME")) => {
                if let (Some(c), Some(name)) = (lock(state).clients.get_mut(&id), args.get(2)) {
                    c.name = Some(String::from_utf8_lossy(name).into_owned());
                }
                out.extend_from_slice(b"+OK\r\n");
            }
            b"AUTH" | b"SELECT" | b"READONLY" | b"READWRITE" | b"CLIENT" => out.extend_from_slice(b"+OK\r\n"),
            b"PING" => out.extend_from_slice(b"+PONG\r\n"),
            b"CLUSTER" if args.get(1).is_some_and(|a| a.eq_ignore_ascii_case(b"SLOTS")) => match slots {
                Slots::All => {
                    out.extend_from_slice(b"*1\r\n");
                    slot_range(&mut out, 0, 16383, addr, b'a');
                }
                Slots::Half { second } => {
                    out.extend_from_slice(b"*2\r\n");
                    slot_range(&mut out, 0, 8191, addr, b'a');
                    slot_range(&mut out, 8192, 16383, second, b'b');
                }
            },
            b"INFO" => {
                let section = args.get(1).map(|a| a.to_ascii_lowercase());
                let text: &[u8] = match section.as_deref() {
                    Some(b"server") => b"# Server\r\nredis_version:7.4.0\r\nrun_id:6dd4\r\n",
                    Some(b"replication") => b"# Replication\r\nrole:master\r\nmaster_replid:7fd9\r\n",
                    _ => b"",
                };
                bulk(&mut out, text);
            }
            b"SCRIPT" if args.get(1).is_some_and(|a| a.eq_ignore_ascii_case(b"LOAD")) => bulk(&mut out, &[b'0'; 40]),
            b"SUBSCRIBE" | b"UNSUBSCRIBE" => {
                let sub = name.as_slice() == b"SUBSCRIBE";
                let mut st = lock(state);
                let channels: Vec<Vec<u8>> = if args.len() > 1 {
                    args[1..].to_vec()
                } else {
                    st.subscribers.iter().filter(|(_, ids)| ids.contains(&id)).map(|(c, _)| c.clone()).collect()
                };
                for ch in channels {
                    let ids = st.subscribers.entry(ch.clone()).or_default();
                    ids.retain(|i| *i != id);
                    if sub {
                        ids.push(id);
                    }
                    let count = st.subscribers.values().filter(|ids| ids.contains(&id)).count();
                    out.extend_from_slice(if resp3 { b">3\r\n" } else { b"*3\r\n" });
                    bulk(&mut out, if sub { b"subscribe" } else { b"unsubscribe" });
                    bulk(&mut out, &ch);
                    out.extend_from_slice(format!(":{count}\r\n").as_bytes());
                }
            }
            b"PUBLISH" if args.len() == 3 => {
                std::thread::sleep(publish_delay);
                let mut st = lock(state);
                st.published.push(String::from_utf8_lossy(&args[1]).into_owned());
                let name = st.clients.get(&id).and_then(|c| c.name.clone());
                st.publishers.push(name);
                let ids = st.subscribers.get(&args[1]).cloned().unwrap_or_default();
                for sid in &ids {
                    let Some(c) = st.clients.get(sid) else { continue };
                    let mut msg = Vec::new();
                    msg.extend_from_slice(if c.resp3 { b">3\r\n" } else { b"*3\r\n" });
                    bulk(&mut msg, b"message");
                    bulk(&mut msg, &args[1]);
                    bulk(&mut msg, &args[2]);
                    let _ = lock(&c.writer).write_all(&msg);
                }
                out.extend_from_slice(format!(":{}\r\n", ids.len()).as_bytes());
            }
            _ => {
                out.extend_from_slice(b"-ERR unknown command '");
                out.extend_from_slice(&args[0]);
                out.extend_from_slice(b"'\r\n");
            }
        }
        if lock(&writer).write_all(&out).is_err() {
            break;
        }
    }
    let mut st = lock(state);
    st.clients.remove(&id);
    for ids in st.subscribers.values_mut() {
        ids.retain(|i| *i != id);
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    /// Dropping the fake closes its connections.
    #[test]
    fn a_dropped_cluster_stops() {
        let cluster = FakeRedisCluster::start(Duration::ZERO);
        let addr = cluster.addr();
        let mut client = TcpStream::connect(addr).expect("connect");
        client.set_read_timeout(Some(Duration::from_secs(5))).expect("timeout");
        client.write_all(b"PING\r\n").expect("write");
        let mut reply = [0; 7];
        client.read_exact(&mut reply).expect("reply");
        assert_eq!(b"+PONG\r\n", &reply);
        assert_eq!(vec!["PING".to_owned()], cluster.commands());

        drop(cluster);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).expect("closed, not timed out");
    }
}
