//! Shared parts of the `streams`, `pusher_fanout` and `churn` scenarios (run
//! through `cargo xtask stress`, `docs/stress-testing.md`): WebSocket clients of
//! both protocols, keep-alive HTTP publishers on a tick grid, and a latency
//! timeline fine enough to show a stall that comes back once a second.
//!
//! Every timed broadcast carries its dispatch time on the harness's monotonic
//! clock, `{"t":<ns>}` ([`stamped`]); a reader finds it in an Action Cable message
//! (`"t":`) and in a Pusher event, whose data is a JSON string (`\"t\":`). No two
//! broadcasts carry the same stamp, so a frame that arrives twice on one
//! connection is a duplicate delivery ([`Timeline::receive`]): it counts once, and
//! as a duplicate, and cannot hide a lost delivery.

use std::collections::HashSet;
use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tungstenite::Message;

use super::ms;
use crate::histogram::{Histogram, HistogramSnapshot};
use crate::net::{Ws, loopback};
use crate::pusher::{self, PusherApp};
use crate::rng::Rng;
use crate::runtime::now_ns;

/// How long a client may take to connect and subscribe.
pub(crate) const SETUP_TIMEOUT: Duration = Duration::from_secs(30);
/// Connections opened at the same time while clients are set up.
pub(crate) const CONNECT_CONCURRENCY: usize = 128;
/// Width of a timeline window; ten of them fold one second.
pub(crate) const WINDOW: Duration = Duration::from_millis(100);
const PHASES: usize = 10;

// ------------------------------------------------------------------ timeline

/// Delivery latencies, overall, by phase within the second (the receive time's
/// 100 ms slot modulo 1 s) and as the worst latency of every 100 ms window. A
/// pause of the server that comes back once a second lands in one or two phases,
/// whose p99 and max then stand out from the others.
pub(crate) struct Timeline {
    pub all: Histogram,
    phases: Vec<Histogram>,
    /// Worst latency (ns) of each window since `start_ns`.
    windows: Vec<AtomicU64>,
    start_ns: u64,
    /// Distinct deliveries.
    pub delivered: AtomicU64,
    /// Frames a connection had already received.
    duplicates: AtomicU64,
}

/// [`Timeline`]'s delivery counts at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Deliveries {
    pub delivered: u64,
    pub duplicates: u64,
}

impl Deliveries {
    /// The `expected`, `delivered` and `duplicates` summary lines.
    pub fn write(&self, out: &mut String, expected: u64) {
        out.push_str(&format!("expected={expected}\n"));
        out.push_str(&format!("delivered={}\n", self.delivered));
        out.push_str(&format!("duplicates={}\n", self.duplicates));
    }

    /// Whether every expected delivery arrived, none of them twice.
    pub fn complete(&self, expected: u64) -> bool {
        self.delivered >= expected && self.duplicates == 0
    }
}

/// The frames one connection received (64-bit hashes), for [`Timeline::receive`].
pub(crate) type Seen = HashSet<u64>;

impl Timeline {
    /// A timeline covering `span` from now (later deliveries count overall and by
    /// phase, not by window).
    pub fn new(span: Duration) -> Self {
        let n = (span.as_nanos() / WINDOW.as_nanos()) as usize + 1;
        Self {
            all: Histogram::new(),
            phases: (0..PHASES).map(|_| Histogram::new()).collect(),
            windows: (0..n).map(|_| AtomicU64::new(0)).collect(),
            start_ns: now_ns(),
            delivered: AtomicU64::new(0),
            duplicates: AtomicU64::new(0),
        }
    }

    /// Takes a frame one connection received (`seen`: the frames it received
    /// before): a stamped frame is recorded the first time and counted as a
    /// duplicate after. Returns whether it was stamped.
    pub fn receive(&self, seen: &mut Seen, text: &str) -> bool {
        let Some(sent) = stamp(text) else { return false };
        if seen.insert(BuildHasherDefault::<DefaultHasher>::default().hash_one(text)) {
            self.record(sent);
        } else {
            self.duplicates.fetch_add(1, Ordering::Relaxed);
        }
        true
    }

    pub fn deliveries(&self) -> Deliveries {
        Deliveries {
            delivered: self.delivered.load(Ordering::Relaxed),
            duplicates: self.duplicates.load(Ordering::Relaxed),
        }
    }

    /// Records a message dispatched at `sent_ns` (harness clock) received now.
    pub fn record(&self, sent_ns: u64) {
        let now = now_ns();
        let lat = now.saturating_sub(sent_ns);
        let d = Duration::from_nanos(lat);
        self.all.record(d);
        let slot = now / WINDOW.as_nanos() as u64;
        self.phases[(slot % PHASES as u64) as usize].record(d);
        let w = (now.saturating_sub(self.start_ns) / WINDOW.as_nanos() as u64) as usize;
        if let Some(cell) = self.windows.get(w) {
            cell.fetch_max(lat.max(1), Ordering::Relaxed);
        }
        self.delivered.fetch_add(1, Ordering::Relaxed);
    }

    /// The summary lines of the timeline named `name`.
    pub fn write(&self, out: &mut String, name: &str) {
        write_latency(out, name, &self.all.snapshot());
        let phases: Vec<HistogramSnapshot> = self.phases.iter().map(Histogram::snapshot).collect();
        let p99: Vec<f64> = phases.iter().map(|p| ms(p.quantile(0.99))).collect();
        let max: Vec<f64> = phases.iter().map(|p| ms(p.max)).collect();
        out.push_str(&format!("{name}_phase_p99_ms={}\n", join(&p99)));
        out.push_str(&format!("{name}_phase_max_ms={}\n", join(&max)));
        out.push_str(&format!("{name}_phase_p99_worst_ms={:.2}\n", p99.iter().copied().fold(0.0, f64::max)));
        out.push_str(&format!("{name}_phase_p99_median_ms={:.2}\n", median(&p99)));
        let mut windows: Vec<f64> =
            self.windows.iter().map(|w| w.load(Ordering::Relaxed)).filter(|w| *w > 0).map(|w| w as f64 / 1e6).collect();
        windows.sort_by(f64::total_cmp);
        out.push_str(&format!("{name}_windows={}\n", windows.len()));
        out.push_str(&format!("{name}_window_max_p50_ms={:.2}\n", quantile(&windows, 0.5)));
        out.push_str(&format!("{name}_window_max_p90_ms={:.2}\n", quantile(&windows, 0.9)));
        out.push_str(&format!("{name}_window_max_p99_ms={:.2}\n", quantile(&windows, 0.99)));
    }
}

fn join(v: &[f64]) -> String {
    v.iter().map(|x| format!("{x:.2}")).collect::<Vec<_>>().join(",")
}

/// The median of `v` (unsorted), 0 when empty.
pub(crate) fn median(v: &[f64]) -> f64 {
    let mut s = v.to_vec();
    s.sort_by(f64::total_cmp);
    quantile(&s, 0.5)
}

/// The q-quantile of sorted `v` (nearest rank), 0 when empty.
pub(crate) fn quantile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((q * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

/// `<name>_count`, `_p50_ms`, `_p95_ms`, `_p99_ms`, `_p999_ms`, `_max_ms`.
pub(crate) fn write_latency(out: &mut String, name: &str, h: &HistogramSnapshot) {
    out.push_str(&format!("{name}_count={}\n", h.count));
    for (q, label) in [(0.5, "p50"), (0.95, "p95"), (0.99, "p99"), (0.999, "p999")] {
        out.push_str(&format!("{name}_{label}_ms={:.2}\n", ms(h.quantile(q))));
    }
    out.push_str(&format!("{name}_max_ms={:.2}\n", ms(h.max)));
}

// ------------------------------------------------------------------ payloads

/// A stamped payload: `{"t":<now ns>}`. Stamps strictly increase, so no two
/// broadcasts carry the same one.
pub(crate) fn stamped() -> String {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = now_ns();
    let prev = LAST.update(Ordering::Relaxed, Ordering::Relaxed, |last| now.max(last + 1));
    format!("{{\"t\":{}}}", now.max(prev + 1))
}

/// The dispatch time stamped in a received frame of either protocol.
pub(crate) fn stamp(text: &str) -> Option<u64> {
    let at = match text.find("\"t\":") {
        Some(i) => i + 4,
        None => text.find("t\\\":")? + 4,
    };
    let rest = &text[at..];
    rest[..rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len())].parse().ok()
}

/// The `$pubsub` identifier of `stream` as JSON text.
pub(crate) fn identifier(stream: &str) -> String {
    crate::client::stream_identifier(stream)
}

/// An Action Cable command for `identifier`, with extra JSON fields.
pub(crate) fn command(cmd: &str, identifier: &str, extra: &str) -> String {
    let mut out = format!("{{\"command\":\"{cmd}\",\"identifier\":");
    crate::gojson::push_str(&mut out, identifier);
    out.push_str(extra);
    out.push('}');
    out
}

/// `n` distinct indexes of `0..universe` (all of them when `n >= universe`).
pub(crate) fn pick(rng: &mut Rng, universe: usize, n: usize) -> Vec<usize> {
    if n >= universe {
        return (0..universe).collect();
    }
    let mut chosen = std::collections::BTreeSet::new();
    while chosen.len() < n {
        chosen.insert(rng.below(universe as u64) as usize);
    }
    chosen.into_iter().collect()
}

// ------------------------------------------------------------------ clients

/// Which protocol a client speaks.
#[derive(Clone)]
pub(crate) enum Proto {
    Cable,
    Pusher(Arc<PusherApp>),
}

async fn dial(port: u16, path: &str) -> Result<Ws, String> {
    let stream = TcpStream::connect(loopback(port)).await.map_err(|e| format!("connect: {e}"))?;
    stream.set_nodelay(true).map_err(|e| e.to_string())?;
    let url = format!("ws://127.0.0.1:{port}{path}");
    let (ws, _) = tokio_tungstenite::client_async(url, stream).await.map_err(|e| format!("ws: {e}"))?;
    Ok(ws)
}

/// Reads text frames until one contains `needle`; pings are answered (Pusher).
async fn wait_text(ws: &mut Ws, needle: &str) -> Result<(), String> {
    while let Some(msg) = ws.next().await {
        match msg.map_err(|e| format!("ws: {e}"))? {
            Message::Text(t) if t.contains(needle) => return Ok(()),
            Message::Text(t) if t.contains("reject_subscription") || t.contains("subscription_error") => {
                return Err(format!("subscription rejected: {t}"));
            }
            Message::Text(t) if t.contains(pusher::PING) => {
                ws.send(Message::text(pusher::PONG_FRAME)).await.map_err(|e| e.to_string())?;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
    Err(format!("closed before {needle}"))
}

/// Connects and waits for the welcome.
pub(crate) async fn connect(proto: &Proto, port: u16) -> Result<Ws, String> {
    let fut = async {
        match proto {
            Proto::Cable => {
                let mut ws = dial(port, "/cable").await?;
                wait_text(&mut ws, "\"type\":\"welcome\"").await?;
                Ok(ws)
            }
            Proto::Pusher(app) => {
                let mut ws = dial(port, &app.websocket_path()).await?;
                wait_text(&mut ws, pusher::CONNECTION_ESTABLISHED).await?;
                Ok(ws)
            }
        }
    };
    tokio::time::timeout(SETUP_TIMEOUT, fut).await.map_err(|_| format!("no welcome within {SETUP_TIMEOUT:?}"))?
}

/// The subscribe frame for `stream`.
pub(crate) fn subscribe_frame(proto: &Proto, stream: &str) -> String {
    match proto {
        Proto::Cable => command("subscribe", &identifier(stream), ""),
        Proto::Pusher(_) => pusher::subscribe_frame(stream),
    }
}

/// The text of a subscription's confirmation.
pub(crate) fn confirmation(proto: &Proto) -> &'static str {
    match proto {
        Proto::Cable => "confirm_subscription",
        Proto::Pusher(_) => pusher::SUBSCRIPTION_SUCCEEDED,
    }
}

/// Subscribes to `streams` and waits for every confirmation.
pub(crate) async fn subscribe_all(proto: &Proto, ws: &mut Ws, streams: &[String]) -> Result<(), String> {
    for s in streams {
        ws.send(Message::text(subscribe_frame(proto, s))).await.map_err(|e| format!("subscribe: {e}"))?;
    }
    let fut = async {
        for _ in streams {
            wait_text(ws, confirmation(proto)).await?;
        }
        Ok(())
    };
    tokio::time::timeout(SETUP_TIMEOUT, fut).await.map_err(|_| format!("no confirmation within {SETUP_TIMEOUT:?}"))?
}

/// A connected client subscribed to `streams`.
pub(crate) async fn open(proto: &Proto, port: u16, streams: &[String]) -> Result<Ws, String> {
    let mut ws = connect(proto, port).await?;
    subscribe_all(proto, &mut ws, streams).await?;
    Ok(ws)
}

/// Opens one client per entry of `subsets` (at most [`CONNECT_CONCURRENCY`] at
/// once); returns the clients in order, and the first error.
pub(crate) async fn open_many(proto: &Proto, port: u16, subsets: &[Vec<String>]) -> (Vec<Ws>, Option<String>) {
    let gate = Arc::new(tokio::sync::Semaphore::new(CONNECT_CONCURRENCY));
    let tasks: Vec<_> = subsets
        .iter()
        .map(|streams| {
            let (gate, proto, streams) = (Arc::clone(&gate), proto.clone(), streams.clone());
            tokio::spawn(async move {
                let _permit = gate.acquire().await;
                open(&proto, port, &streams).await
            })
        })
        .collect();
    let mut opened = Vec::with_capacity(subsets.len());
    let mut error = None;
    for t in tasks {
        match t.await {
            Ok(Ok(ws)) => opened.push(ws),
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

/// Reads `ws` until it ends or `stop` is cancelled, recording stamped messages in
/// `timeline` and answering Pusher pings.
pub(crate) async fn read(ws: Ws, timeline: Arc<Timeline>, stop: tokio_util::sync::CancellationToken) {
    let (mut tx, mut rx) = ws.split();
    let mut seen = Seen::new();
    loop {
        let msg = tokio::select! {
            () = stop.cancelled() => break,
            m = rx.next() => m,
        };
        match msg {
            Some(Ok(Message::Text(t))) => {
                if !timeline.receive(&mut seen, &t) && t.contains(pusher::PING) {
                    let _ = tx.send(Message::text(pusher::PONG_FRAME)).await;
                }
            }
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
            _ => {}
        }
    }
    let _ = tx.send(Message::Close(None)).await;
}

// ------------------------------------------------------------------ publishing

/// A keep-alive HTTP/1.1 connection to the server for POSTs.
pub(crate) struct Poster {
    port: u16,
    conn: Option<SendRequest<Full<Bytes>>>,
}

impl Poster {
    pub fn new(port: u16) -> Self {
        Self { port, conn: None }
    }

    async fn ready(&mut self) -> Result<&mut SendRequest<Full<Bytes>>, String> {
        let reusable = match self.conn.as_mut() {
            Some(c) => !c.is_closed() && c.ready().await.is_ok(),
            None => false,
        };
        if !reusable {
            let stream = TcpStream::connect(loopback(self.port)).await.map_err(|e| e.to_string())?;
            stream.set_nodelay(true).map_err(|e| e.to_string())?;
            let (sender, conn) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|e| e.to_string())?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            self.conn = Some(sender);
        }
        self.conn.as_mut().ok_or_else(|| "no connection".to_owned())
    }

    /// POSTs `body` to `path`; whether the server answered 2xx.
    pub async fn post(&mut self, path: &str, body: String) -> bool {
        let fut = async {
            let req = http::Request::post(path)
                .header(http::header::HOST, format!("127.0.0.1:{}", self.port))
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body)))
                .map_err(|e| e.to_string())?;
            let sender = self.ready().await?;
            let resp = match sender.send_request(req).await {
                Ok(r) => r,
                Err(e) => {
                    self.conn = None;
                    return Err(e.to_string());
                }
            };
            let status = resp.status();
            if resp.into_body().collect().await.is_err() {
                self.conn = None;
            }
            Ok::<bool, String>(status.is_success())
        };
        matches!(tokio::time::timeout(Duration::from_secs(10), fut).await, Ok(Ok(true)))
    }
}

/// A body of Action Cable broadcasts (`[{"stream","data"}, ...]`).
pub(crate) fn cable_broadcasts(items: &[(String, String)]) -> String {
    let mut out = String::from("[");
    for (i, (stream, data)) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"stream\":");
        crate::gojson::push_str(&mut out, stream);
        out.push_str(",\"data\":");
        crate::gojson::push_str(&mut out, data);
        out.push('}');
    }
    out.push(']');
    out
}

/// What one POST of a publishing schedule carries: its path, its body, and the
/// deliveries it should produce.
pub(crate) struct Post {
    pub path: String,
    pub body: String,
    pub expected: u64,
}

/// Totals of [`publish`].
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Published {
    pub posts: u64,
    pub failed: u64,
    /// Ticks that fired 5 ms or more after their time.
    pub late: u64,
    pub expected: u64,
    pub seconds: f64,
}

/// Runs `workers` publishers for `duration`: tick `i` of `rate` per second goes to
/// worker `i % workers`, which sleeps until the tick, builds the POST with
/// `make(i, rng)` (so the stamp is the dispatch time) and waits for the answer
/// before its next tick (a late tick fires at once).
pub(crate) async fn publish<F>(
    port: u16,
    workers: usize,
    rate: f64,
    duration: Duration,
    seed: u64,
    make: F,
) -> Published
where
    F: Fn(u64, &mut Rng) -> Post + Send + Sync + 'static,
{
    let make = Arc::new(make);
    let start = tokio::time::Instant::now();
    let total = (duration.as_secs_f64() * rate).round() as u64;
    let interval = Duration::from_secs_f64(1.0 / rate);
    let tasks: Vec<_> = (0..workers as u64)
        .map(|w| {
            let make = Arc::clone(&make);
            tokio::spawn(async move {
                let mut poster = Poster::new(port);
                let mut rng = Rng::new(seed ^ (w + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
                let mut out = Published::default();
                let mut i = w;
                while i < total {
                    let due = start + interval.mul_f64(i as f64);
                    let now = tokio::time::Instant::now();
                    if now < due {
                        tokio::time::sleep_until(due).await;
                    } else if now - due >= Duration::from_millis(5) {
                        out.late += 1;
                    }
                    let post = make(i, &mut rng);
                    out.posts += 1;
                    if poster.post(&post.path, post.body).await {
                        out.expected += post.expected;
                    } else {
                        out.failed += 1;
                    }
                    i += workers as u64;
                }
                out
            })
        })
        .collect();
    let mut sum = Published::default();
    for t in tasks {
        if let Ok(p) = t.await {
            sum.posts += p.posts;
            sum.failed += p.failed;
            sum.late += p.late;
            sum.expected += p.expected;
        }
    }
    sum.seconds = start.elapsed().as_secs_f64();
    sum
}

/// Waits until `timeline` has `expected` deliveries or `timeout` passed.
pub(crate) fn drain(timeline: &Timeline, expected: u64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while timeline.delivered.load(Ordering::Relaxed) < expected && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `key=value` lines of the server's resources over a measured window.
pub(crate) struct ServerWindow {
    pub cpu: Duration,
    pub seconds: f64,
}

impl ServerWindow {
    pub fn write(&self, out: &mut String) {
        out.push_str(&format!("server_cpu_seconds={:.2}\n", self.cpu.as_secs_f64()));
        out.push_str(&format!("server_cpu_cores={:.2}\n", self.cpu.as_secs_f64() / self.seconds.max(1e-9)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_in_both_protocols() {
        assert_eq!(
            Some(42),
            stamp(r#"{"identifier":"{\"channel\":\"$pubsub\",\"stream_name\":\"t\"}","message":{"t":42}}"#)
        );
        assert_eq!(Some(7), stamp(r#"{"event":"bench","channel":"c1","data":"{\"t\":7}"}"#));
        assert_eq!(None, stamp(r#"{"type":"ping","message":1}"#));
        assert!(stamp(&stamped()).is_some());
    }

    #[test]
    fn timeline_phases_and_windows() {
        let t = Timeline::new(Duration::from_secs(1));
        for _ in 0..10 {
            t.record(now_ns().saturating_sub(2_000_000));
        }
        let mut out = String::new();
        t.write(&mut out, "latency");
        assert!(out.contains("latency_count=10\n"), "{out}");
        assert!(out.contains("latency_phase_p99_ms="), "{out}");
        assert!(out.contains("latency_windows=1\n") || out.contains("latency_windows=2\n"), "{out}");
        assert_eq!(10, t.delivered.load(Ordering::Relaxed));
    }

    #[test]
    fn quantiles_and_picks() {
        assert_eq!(0.0, quantile(&[], 0.5));
        assert_eq!(2.0, quantile(&[1.0, 2.0, 3.0], 0.5));
        assert_eq!(3.0, quantile(&[1.0, 2.0, 3.0], 0.99));
        assert_eq!(2.0, median(&[3.0, 1.0, 2.0]));
        let mut rng = Rng::new(1);
        let p = pick(&mut rng, 10, 4);
        assert_eq!(4, p.len());
        assert!(p.windows(2).all(|w| w[0] < w[1]) && p.iter().all(|i| *i < 10));
        assert_eq!(vec![0, 1, 2], pick(&mut rng, 3, 5));
    }

    #[test]
    fn bodies() {
        assert_eq!(
            r#"[{"stream":"a","data":"{\"t\":1}"},{"stream":"b","data":"x"}]"#,
            cable_broadcasts(&[("a".into(), "{\"t\":1}".into()), ("b".into(), "x".into())])
        );
        assert_eq!(
            r#"{"command":"history","identifier":"{\"channel\":\"$pubsub\",\"stream_name\":\"s\"}","history":{"since":5}}"#,
            command("history", &identifier("s"), ",\"history\":{\"since\":5}")
        );
    }

    /// A frame that arrives twice on one connection counts once, and as a
    /// duplicate: it does not make up for a lost delivery. The same broadcast on
    /// another channel is another delivery.
    #[test]
    fn a_repeated_frame_is_a_duplicate_not_a_delivery() {
        let t = Timeline::new(Duration::from_secs(1));
        let mut seen = Seen::new();
        let on_c1 = r#"{"event":"bench","channel":"c1","data":"{\"t\":7}"}"#;
        let on_c2 = r#"{"event":"bench","channel":"c2","data":"{\"t\":7}"}"#;
        for frame in [on_c1, on_c1, on_c2] {
            assert!(t.receive(&mut seen, frame));
        }
        assert!(!t.receive(&mut seen, r#"{"event":"pusher:ping","data":{}}"#));
        let d = t.deliveries();
        assert_eq!(Deliveries { delivered: 2, duplicates: 1 }, d);
        assert!(!d.complete(3), "a lost delivery is not hidden");
        assert!(!d.complete(2), "a duplicate fails the run");
        assert!(Deliveries { delivered: 2, duplicates: 0 }.complete(2));
        let mut out = String::new();
        d.write(&mut out, 3);
        assert_eq!("expected=3\ndelivered=2\nduplicates=1\n", out);
    }

    #[test]
    fn stamps_strictly_increase() {
        let stamps: Vec<u64> = (0..1000).map(|_| stamp(&stamped()).expect("stamped")).collect();
        assert!(stamps.windows(2).all(|w| w[0] < w[1]), "{stamps:?}");
    }
}
