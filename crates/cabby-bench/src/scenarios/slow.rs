//! Clients of the task pool scenarios ([`super::timers`], [`super::disconnect`]):
//! SSE and WebSocket clients with a small receive buffer that may stop reading,
//! so the server's writes to them wait, readers that time what they receive, and
//! a minimal HTTP broadcaster.
//!
//! Every message these scenarios broadcast to measure latency carries its dispatch
//! time on the harness's monotonic clock (`{"seq":<n>,"t":<ns>}`); a reader finds
//! `"t":` in what it receives, whatever the framing (an SSE `data:` line or an
//! Action Cable message).

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::Semaphore;
use tungstenite::Message;

use crate::histogram::Histogram;
use crate::net::{Ws, loopback};
use crate::runtime::now_ns;

/// The stream every client of these scenarios subscribes to.
pub(crate) const STREAM: &str = "stress";

/// How long a client may take to connect and subscribe.
const SETUP_TIMEOUT: Duration = Duration::from_secs(20);

/// Connections opened at the same time during a burst.
const CONNECT_CONCURRENCY: usize = 256;

/// The transport of the clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transport {
    Sse,
    Ws,
}

impl Transport {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "sse" => Ok(Transport::Sse),
            "ws" => Ok(Transport::Ws),
            other => Err(format!("unknown transport {other:?}: sse or ws")),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Transport::Sse => "sse",
            Transport::Ws => "ws",
        }
    }
}

/// A connected, subscribed client: its stream (read by a reader task, or held
/// unread) and a duplicate of its socket to close it from outside.
pub(crate) struct Opened {
    pub conn: Conn,
    pub raw: std::net::TcpStream,
}

pub(crate) enum Conn {
    Sse(TcpStream),
    Ws(Box<Ws>),
}

/// A TCP connection to the server; `rcvbuf` > 0 sets a small receive buffer
/// before connecting, so few unread bytes fill the connection.
pub(crate) async fn tcp(port: u16, rcvbuf: u32) -> io::Result<(TcpStream, std::net::TcpStream)> {
    let socket = TcpSocket::new_v4()?;
    if rcvbuf > 0 {
        socket.set_recv_buffer_size(rcvbuf)?;
    }
    let stream = socket.connect(loopback(port)).await?;
    stream.set_nodelay(true)?;
    let std_stream = stream.into_std()?;
    let raw = std_stream.try_clone()?;
    Ok((TcpStream::from_std(std_stream)?, raw))
}

/// Opens one client subscribed to [`STREAM`].
pub(crate) async fn open(transport: Transport, port: u16, rcvbuf: u32) -> Result<Opened, String> {
    let (stream, raw) = tcp(port, rcvbuf).await.map_err(|e| format!("connect: {e}"))?;
    let conn = tokio::time::timeout(SETUP_TIMEOUT, async {
        match transport {
            Transport::Sse => open_sse(stream, port).await.map(Conn::Sse),
            Transport::Ws => open_ws(stream, port).await.map(|ws| Conn::Ws(Box::new(ws))),
        }
    })
    .await
    .map_err(|_| format!("no subscription within {SETUP_TIMEOUT:?}"))??;
    Ok(Opened { conn, raw })
}

/// `GET /events?stream=..` and its response head (the session is subscribed when
/// the response starts).
async fn open_sse(mut stream: TcpStream, port: u16) -> Result<TcpStream, String> {
    let req =
        format!("GET /events?stream={STREAM} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAccept: text/event-stream\r\n\r\n");
    stream.write_all(req.as_bytes()).await.map_err(|e| format!("sse request: {e}"))?;
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    // Byte by byte: what follows the head stays in the socket for the reader.
    while !head.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte).await {
            Ok(1) => head.push(byte[0]),
            Ok(_) => return Err("sse: closed before the response head".into()),
            Err(e) => return Err(format!("sse response: {e}")),
        }
        if head.len() > 16 * 1024 {
            return Err("sse: response head too long".into());
        }
    }
    let status = String::from_utf8_lossy(&head);
    if !status.split_whitespace().nth(1).is_some_and(|s| s == "200") {
        return Err(format!("sse: {}", status.lines().next().unwrap_or_default()));
    }
    Ok(stream)
}

/// The WebSocket handshake, the welcome, and a confirmed subscription.
async fn open_ws(stream: TcpStream, port: u16) -> Result<Ws, String> {
    let url = format!("ws://127.0.0.1:{port}/cable");
    subscribe_ws(stream, &url, &crate::client::stream_identifier(STREAM)).await
}

/// The WebSocket handshake to `url` on `stream`, the welcome, and a confirmed
/// subscription to `identifier`.
pub(crate) async fn subscribe_ws(stream: TcpStream, url: &str, identifier: &str) -> Result<Ws, String> {
    let (mut ws, _) = tokio_tungstenite::client_async(url, stream).await.map_err(|e| format!("ws: {e}"))?;
    wait_for(&mut ws, "welcome").await?;
    let command = serde_json::json!({"command": "subscribe", "identifier": identifier}).to_string();
    ws.send(Message::text(command)).await.map_err(|e| format!("ws subscribe: {e}"))?;
    wait_for(&mut ws, "confirm_subscription").await?;
    Ok(ws)
}

async fn wait_for(ws: &mut Ws, kind: &str) -> Result<(), String> {
    let needle = format!("\"type\":\"{kind}\"");
    while let Some(msg) = ws.next().await {
        match msg.map_err(|e| format!("ws: {e}"))? {
            Message::Text(t) if t.contains(needle.as_str()) => return Ok(()),
            Message::Text(t) if t.contains("\"type\":\"reject_subscription\"") => {
                return Err("ws: subscription rejected".into());
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
    Err(format!("ws: closed before {kind}"))
}

/// Opens `n` clients at once (at most [`CONNECT_CONCURRENCY`] connecting at the
/// same time); returns those that subscribed, and the first error.
pub(crate) async fn open_many(transport: Transport, port: u16, rcvbuf: u32, n: usize) -> (Vec<Opened>, Option<String>) {
    let gate = Arc::new(Semaphore::new(CONNECT_CONCURRENCY));
    let tasks: Vec<_> = (0..n)
        .map(|_| {
            let gate = Arc::clone(&gate);
            tokio::spawn(async move {
                let _permit = gate.acquire().await;
                open(transport, port, rcvbuf).await
            })
        })
        .collect();
    let mut opened = Vec::with_capacity(n);
    let mut error = None;
    for t in tasks {
        match t.await {
            Ok(Ok(o)) => opened.push(o),
            Ok(Err(e)) => {
                error.get_or_insert(e);
            }
            Err(e) => {
                error.get_or_insert(e.to_string());
            }
        }
    }
    (opened, error)
}

/// The dispatch time stamped in a message: the digits after the first `"t":`.
pub(crate) fn stamp(text: &str) -> Option<u64> {
    let rest = &text[text.find("\"t\":")? + 4..];
    let digits: &str = &rest[..rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len())];
    digits.parse().ok()
}

/// Every complete SSE event (`\n\n`-terminated) in `buf`; the rest stays.
pub(crate) fn take_events(buf: &mut String) -> Vec<String> {
    let mut events = Vec::new();
    while let Some(end) = buf.find("\n\n") {
        events.push(buf[..end].to_owned());
        buf.drain(..end + 2);
    }
    events
}

/// What the readers saw.
#[derive(Default)]
pub(crate) struct ReaderStats {
    pub latency: Histogram,
    /// Stamped messages received.
    pub delivered: AtomicU64,
    /// Readers whose connection ended.
    pub closed: AtomicU64,
    /// When set (harness clock, ns), each close records its delay from then.
    pub close_from: AtomicU64,
    pub close_latency: Histogram,
}

impl ReaderStats {
    fn received(&self, text: &str) {
        if let Some(t) = stamp(text) {
            self.latency.record(Duration::from_nanos(now_ns().saturating_sub(t)));
            self.delivered.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn closed(&self) {
        let from = self.close_from.load(Ordering::SeqCst);
        if from > 0 {
            self.close_latency.record(Duration::from_nanos(now_ns().saturating_sub(from)));
        }
        self.closed.fetch_add(1, Ordering::Relaxed);
    }
}

/// Reads `conn` until it ends, recording stamped messages and the close.
pub(crate) async fn read(conn: Conn, stats: Arc<ReaderStats>) {
    match conn {
        Conn::Sse(mut stream) => {
            let mut buf = String::new();
            let mut chunk = vec![0u8; 64 * 1024];
            loop {
                match stream.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
                        for event in take_events(&mut buf) {
                            stats.received(&event);
                        }
                    }
                }
            }
        }
        Conn::Ws(mut ws) => {
            while let Some(Ok(msg)) = ws.next().await {
                match msg {
                    Message::Text(t) => stats.received(&t),
                    Message::Close(_) => break,
                    _ => {}
                }
            }
        }
    }
    stats.closed();
}

/// The body of a broadcast of `data` to [`STREAM`].
pub(crate) fn broadcast_body(data: &str) -> String {
    serde_json::json!({"stream": STREAM, "data": data}).to_string()
}

/// A stamped message (`{"seq":..,"t":..}`).
pub(crate) fn stamped(seq: u64) -> String {
    format!("{{\"seq\":{seq},\"t\":{}}}", now_ns())
}

/// A message of about `bytes` bytes without a stamp, to fill unread connections.
pub(crate) fn filler(seq: u64, bytes: usize) -> String {
    format!("{{\"fill\":{seq},\"pad\":\"{}\"}}", "x".repeat(bytes))
}

/// POSTs one broadcast to the server's broadcast endpoint and waits for the answer.
pub(crate) async fn broadcast(port: u16, data: &str) -> Result<(), String> {
    let body = broadcast_body(data);
    let req = format!(
        "POST /broadcast HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let fut = async {
        let mut s = TcpStream::connect(loopback(port)).await.map_err(|e| format!("broadcast: {e}"))?;
        s.write_all(req.as_bytes()).await.map_err(|e| format!("broadcast: {e}"))?;
        let mut answer = Vec::new();
        let _ = s.read_to_end(&mut answer).await;
        let text = String::from_utf8_lossy(&answer);
        match text.split_whitespace().nth(1) {
            Some(code) if code.starts_with('2') => Ok(()),
            _ => Err(format!("broadcast: {}", text.lines().next().unwrap_or("no answer"))),
        }
    };
    tokio::time::timeout(Duration::from_secs(10), fut)
        .await
        .map_err(|_| "broadcast: no answer within 10s".to_owned())?
}

/// Seconds since `start`, as a float.
pub(crate) fn secs(start: Instant) -> f64 {
    start.elapsed().as_secs_f64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_in_any_framing() {
        assert_eq!(Some(123), stamp("data: {\"seq\":4,\"t\":123}"));
        assert_eq!(Some(9), stamp(r#"{"identifier":"{\"channel\":\"$pubsub\"}","message":{"seq":1,"t":9}}"#));
        assert_eq!(None, stamp("data: {\"fill\":1,\"pad\":\"xx\"}"));
        assert_eq!(None, stamp(r#"{"type":"ping","message":1}"#));
    }

    #[test]
    fn splits_sse_events() {
        let mut buf = "event: a\ndata: 1\n\ndata: {\"t\":5}\n\ndata: par".to_owned();
        assert_eq!(vec!["event: a\ndata: 1".to_owned(), "data: {\"t\":5}".to_owned()], take_events(&mut buf));
        assert_eq!("data: par", buf);
    }

    #[test]
    fn broadcast_bodies() {
        let body: serde_json::Value = serde_json::from_str(&broadcast_body(&filler(2, 3))).unwrap();
        assert_eq!("stress", body["stream"]);
        assert_eq!("{\"fill\":2,\"pad\":\"xxx\"}", body["data"]);
        assert!(stamp(&stamped(1)).is_some());
        assert_eq!(Ok(Transport::Sse), Transport::parse("sse"));
        assert!(Transport::parse("tcp").is_err());
    }
}
