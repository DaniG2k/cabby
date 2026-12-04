//! Fake AnyCable HTTP RPC application (upstream `lib/rpc_server.go`).
//!
//! Runs in the harness process so the injected RPC latency is the same for every
//! server under test. It accepts every connection (identifier `{"id":<bench_sid>}`),
//! confirms every subscription (streaming from `bench:<identifier>`) and acknowledges
//! every disconnect, each after a jittered delay.
//!
//! Two Cabby additions, both chosen by the client so it knows what to expect (the
//! soak scenario, [`crate::scenarios::soak`]):
//!
//! * a connection whose URL carries `bench_reject=1` is rejected like a failed Rails
//!   authentication (`status: FAILURE` with the `disconnect` / `unauthorized`
//!   transmission);
//! * a channel identifier with a `stream` field (`{"channel":"..","stream":"s"}`)
//!   streams from that stream (`stream_from "s"`) instead of `bench:<identifier>`.
//!
//! Two fault controls, for `soak --fault-schedule` ([`crate::faults`]):
//! [`RpcServer::set_down`] stops the application as a restart does (its listener
//! closes, so connections are refused, and the connections it serves are dropped)
//! until it is called with `false`, when it listens on the same port again;
//! [`RpcServer::set_error_share`] answers that share of calls with a 500.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::cancel::Generation;
use crate::gojson;
use crate::net::ACCEPT_BACKOFF;
use crate::runtime::rt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RpcMethod {
    Connect,
    Command,
    Disconnect,
}

impl RpcMethod {
    pub const ALL: [RpcMethod; 3] = [RpcMethod::Connect, RpcMethod::Command, RpcMethod::Disconnect];

    pub fn as_str(self) -> &'static str {
        match self {
            RpcMethod::Connect => "connect",
            RpcMethod::Command => "command",
            RpcMethod::Disconnect => "disconnect",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// Reports whether the client already closed the session with this id.
pub type SessionClosedFn = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Per-method latency falls back to `latency` when zero; each call sleeps
/// `latency × (1 ± jitter)`, uniform, `jitter` in [0, 1].
#[derive(Clone, Default)]
pub struct RpcServerConfig {
    pub latency: Duration,
    pub connect_latency: Duration,
    pub command_latency: Duration,
    pub disconnect_latency: Duration,
    pub jitter: f64,
    /// When set, Connect and Command calls that start after the close are counted
    /// in [`RpcMethodStats::after_close`].
    pub session_closed: Option<SessionClosedFn>,
}

impl RpcServerConfig {
    pub fn latency_for(&self, m: RpcMethod) -> Duration {
        let l = match m {
            RpcMethod::Connect => self.connect_latency,
            RpcMethod::Command => self.command_latency,
            RpcMethod::Disconnect => self.disconnect_latency,
        };
        if l.is_zero() { self.latency } else { l }
    }

    fn jittered(&self, m: RpcMethod) -> Duration {
        let d = self.latency_for(m);
        if self.jitter > 0.0 && !d.is_zero() {
            let factor = 1.0 + self.jitter * (2.0 * crate::rng::unit() - 1.0);
            return d.mul_f64(factor.max(0.0));
        }
        d
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RpcMethodStats {
    pub started: i64,
    pub completed: i64,
    pub in_flight: i64,
    /// Calls that started after the client had closed the session (Connect and
    /// Command only).
    pub after_close: i64,
}

#[derive(Default)]
struct Counters {
    started: AtomicI64,
    completed: AtomicI64,
    after_close: AtomicI64,
}

/// Counts a call as completed when its handler finishes or is dropped (the
/// server closed, or the caller hung up), like upstream's deferred increment.
struct CompletedGuard<'a>(&'a Counters);

impl Drop for CompletedGuard<'_> {
    fn drop(&mut self) {
        self.0.completed.fetch_add(1, Ordering::SeqCst);
    }
}

struct Shared {
    cfg: RpcServerConfig,
    counters: [Counters; 3],
    next_id: AtomicI64,
    stop: CancellationToken,
    /// [`RpcServer::set_down`].
    down: watch::Sender<bool>,
    /// The connections served since the application last went down; going down
    /// ends them.
    generation: Generation,
    /// [`RpcServer::set_error_share`], as `f64` bits.
    error_share: AtomicU64,
    /// Calls answered with an injected 500.
    injected_errors: AtomicI64,
}

pub struct RpcServer {
    shared: Arc<Shared>,
    url: String,
}

impl RpcServer {
    /// Starts on a loopback port.
    pub fn new(cfg: RpcServerConfig) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binding the fake RPC server");
        listener.set_nonblocking(true).expect("non-blocking listener");
        let addr = listener.local_addr().expect("RPC server address");
        let url = format!("http://{addr}");
        let shared = Arc::new(Shared {
            cfg,
            counters: Default::default(),
            next_id: AtomicI64::new(0),
            stop: CancellationToken::new(),
            down: watch::channel(false).0,
            generation: Generation::default(),
            error_share: AtomicU64::new(0f64.to_bits()),
            injected_errors: AtomicI64::new(0),
        });
        rt().spawn(Arc::clone(&shared).listen(listener, addr));
        Self { shared, url }
    }

    /// Base URL to pass as the server's RPC host.
    pub fn url(&self) -> String {
        self.url.clone()
    }

    /// Stops the server, interrupting in-flight calls.
    pub fn close(&self) {
        self.shared.stop.cancel();
    }

    /// Down: the listener closes (new connections are refused) and the connections
    /// served are dropped, with their calls in flight. Up again: the application
    /// listens on the same port.
    pub fn set_down(&self, down: bool) {
        // Down first: a connection accepted meanwhile sees it and is dropped.
        self.shared.down.send_replace(down);
        if down {
            self.shared.generation.renew();
        }
    }

    /// From now on, each call is answered with a 500 with probability `share`
    /// (0 turns this off).
    pub fn set_error_share(&self, share: f64) {
        self.shared.error_share.store(share.clamp(0.0, 1.0).to_bits(), Ordering::SeqCst);
    }

    /// Calls answered with an injected 500 so far.
    pub fn injected_errors(&self) -> i64 {
        self.shared.injected_errors.load(Ordering::SeqCst)
    }

    pub fn stats(&self, m: RpcMethod) -> RpcMethodStats {
        let c = &self.shared.counters[m.index()];
        let completed = c.completed.load(Ordering::SeqCst);
        let started = c.started.load(Ordering::SeqCst);
        RpcMethodStats {
            started,
            completed,
            in_flight: started - completed,
            after_close: c.after_close.load(Ordering::SeqCst),
        }
    }
}

impl Drop for RpcServer {
    fn drop(&mut self) {
        self.close();
    }
}

fn response(status: u16, body: String) -> http::Response<Full<Bytes>> {
    let mut resp = http::Response::new(Full::new(Bytes::from(body)));
    *resp.status_mut() = http::StatusCode::from_u16(status).unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    let content_type = if status == 200 { "application/json" } else { "text/plain; charset=utf-8" };
    resp.headers_mut().insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static(content_type));
    resp
}

impl Shared {
    /// Accepts connections while the application is up; going down closes the
    /// listener, coming back binds `addr` again.
    async fn listen(self: Arc<Self>, listener: std::net::TcpListener, addr: SocketAddr) {
        let mut listener = tokio::net::TcpListener::from_std(listener).ok();
        let mut down = self.down.subscribe();
        loop {
            let Some(l) = listener.take() else {
                tokio::select! {
                    () = self.stop.cancelled() => return,
                    r = down.wait_for(|d| !*d) => if r.is_err() { return },
                }
                // The port was ours a moment ago; a bind that fails is tried again.
                listener = tokio::net::TcpListener::bind(addr).await.ok();
                if listener.is_none() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                continue;
            };
            let accepted = tokio::select! {
                () = self.stop.cancelled() => return,
                _ = down.wait_for(|d| *d) => continue, // drops the listener
                c = l.accept() => c,
            };
            let Ok((stream, _)) = accepted else {
                listener = Some(l);
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            };
            if *down.borrow() {
                continue; // accepted as it went down: dropped, with the listener
            }
            listener = Some(l);
            let _ = stream.set_nodelay(true);
            let generation = self.generation.current();
            let s = Arc::clone(&self);
            rt().spawn(async move {
                let svc = service_fn(|req| {
                    let s = Arc::clone(&s);
                    async move { Ok::<_, Infallible>(s.handle(req).await) }
                });
                let conn = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc);
                // Closing the server, or taking it down, drops the connection and
                // its in-flight calls.
                tokio::select! {
                    _ = conn => {}
                    () = s.stop.cancelled() => {}
                    () = generation.cancelled() => {}
                }
            });
        }
    }

    async fn handle(&self, req: http::Request<Incoming>) -> http::Response<Full<Bytes>> {
        let m = match req.uri().path() {
            "/connect" => RpcMethod::Connect,
            "/command" => RpcMethod::Command,
            "/disconnect" => RpcMethod::Disconnect,
            _ => return response(404, "404 page not found\n".into()),
        };
        let c = &self.counters[m.index()];
        c.started.fetch_add(1, Ordering::SeqCst);
        let _done = CompletedGuard(c);

        let body = match req.into_body().collect().await {
            Ok(b) => b.to_bytes(),
            Err(e) => return response(422, format!("{e}\n")),
        };
        // Upstream decodes the first JSON value of the body.
        let mut values = serde_json::Deserializer::from_slice(&body).into_iter::<serde::de::IgnoredAny>();
        match values.next() {
            Some(Ok(_)) => {}
            Some(Err(e)) => return response(422, format!("{e}\n")),
            None => return response(422, "EOF\n".into()),
        }

        if m != RpcMethod::Disconnect
            && let Some(f) = &self.cfg.session_closed
            && f(&session_id(m, &body))
        {
            c.after_close.fetch_add(1, Ordering::SeqCst);
        }

        let d = self.cfg.jittered(m);
        if !d.is_zero() {
            tokio::select! {
                () = tokio::time::sleep(d) => {}
                () = self.stop.cancelled() => {}
            }
        }

        let share = f64::from_bits(self.error_share.load(Ordering::SeqCst));
        if share > 0.0 && crate::rng::unit() < share {
            self.injected_errors.fetch_add(1, Ordering::SeqCst);
            return response(500, "injected failure\n".into());
        }
        let out = match m {
            RpcMethod::Connect => Ok(self.connect(&body)),
            RpcMethod::Command => command(&body),
            RpcMethod::Disconnect => Ok(r#"{"status":1}"#.to_owned()),
        };
        match out {
            // Go's json.Encoder terminates the value with a newline.
            Ok(json) => response(200, json + "\n"),
            Err(e) => response(422, format!("{e}\n")),
        }
    }

    /// Uses the client's session id (the `bench_sid` URL parameter) as the
    /// connection identifier; without it, makes one up.
    fn connect(&self, body: &[u8]) -> String {
        if connect_param(body, "bench_reject").as_deref() == Some("1") {
            return format!(
                r#"{{"status":2,"transmissions":[{}]}}"#,
                gojson::string(r#"{"type":"disconnect","reason":"unauthorized","reconnect":false}"#)
            );
        }
        let mut id = session_id(RpcMethod::Connect, body);
        if id.is_empty() {
            id = format!("rpc-{}", self.next_id.fetch_add(1, Ordering::SeqCst) + 1);
        }
        let identifiers = format!("{{\"id\":{}}}", gojson::string(&id));
        format!(
            r#"{{"status":1,"identifiers":{},"transmissions":[{}]}}"#,
            gojson::string(&identifiers),
            gojson::string(r#"{"type":"welcome"}"#)
        )
    }
}

#[derive(Deserialize, Default)]
struct CommandRequest {
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    identifier: Option<String>,
}

fn command(body: &[u8]) -> Result<String, String> {
    let req: CommandRequest = serde_json::Deserializer::from_slice(body)
        .into_iter::<CommandRequest>()
        .next()
        .unwrap_or_else(|| Ok(CommandRequest::default()))
        .map_err(|e| e.to_string())?;
    let identifier = req.identifier.unwrap_or_default();
    Ok(match req.command.as_deref().unwrap_or_default() {
        "subscribe" => {
            // Go marshals the map with sorted keys.
            let confirm = format!(r#"{{"identifier":{},"type":"confirm_subscription"}}"#, gojson::string(&identifier));
            let stream = identifier_stream(&identifier).unwrap_or_else(|| format!("bench:{identifier}"));
            format!(
                r#"{{"status":1,"streams":[{}],"transmissions":[{}]}}"#,
                gojson::string(&stream),
                gojson::string(&confirm)
            )
        }
        "unsubscribe" => r#"{"status":1,"stop_streams":true}"#.to_owned(),
        _ => r#"{"status":1}"#.to_owned(),
    })
}

/// The `stream` field of a channel identifier (JSON object text), if any.
fn identifier_stream(identifier: &str) -> Option<String> {
    #[derive(Deserialize)]
    struct Id {
        #[serde(default)]
        stream: Option<String>,
    }
    serde_json::from_str::<Id>(identifier).ok()?.stream.filter(|s| !s.is_empty())
}

/// Query parameter `key` of the connection URL in a Connect request body.
fn connect_param(body: &[u8], key: &str) -> Option<String> {
    #[derive(Deserialize)]
    struct Env {
        #[serde(default)]
        url: Option<String>,
    }
    #[derive(Deserialize)]
    struct Req {
        #[serde(default)]
        env: Option<Env>,
    }
    let req = serde_json::from_slice::<Req>(body).ok()?;
    query_param(&req.env?.url?, key)
}

/// The session id of an RPC request body: the `bench_sid` URL parameter for Connect,
/// the `id` connection identifier otherwise (empty when absent).
pub fn session_id(m: RpcMethod, body: &[u8]) -> String {
    if m == RpcMethod::Connect {
        return connect_param(body, "bench_sid").unwrap_or_default();
    }
    #[derive(Deserialize)]
    struct Req {
        #[serde(default)]
        connection_identifiers: Option<String>,
    }
    #[derive(Deserialize)]
    struct Ids {
        #[serde(default)]
        id: Option<String>,
    }
    let Ok(req) = serde_json::from_slice::<Req>(body) else { return String::new() };
    let Some(ids) = req.connection_identifiers else { return String::new() };
    serde_json::from_str::<Ids>(&ids).ok().and_then(|i| i.id).unwrap_or_default()
}

/// The first value of query parameter `key` in `url`, percent-decoded.
fn query_param(url: &str, key: &str) -> Option<String> {
    let query = url.split_once('?')?.1;
    let query = query.split_once('#').map_or(query, |(q, _)| q);
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (percent_decode(k)? == key).then(|| percent_decode(v)).flatten()
    })
}

/// Go `url.QueryUnescape`, when the result is UTF-8.
fn percent_decode(s: &str) -> Option<String> {
    String::from_utf8(cabby_core::gourl::query_unescape(s).ok()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_ids() {
        assert_eq!("a b", session_id(RpcMethod::Connect, br#"{"env":{"url":"ws://h/cable?x=1&bench_sid=a%20b"}}"#));
        assert_eq!("", session_id(RpcMethod::Connect, br#"{"env":{"url":"ws://h/cable"}}"#));
        assert_eq!("7", session_id(RpcMethod::Command, br#"{"connection_identifiers":"{\"id\":\"7\"}"}"#));
        assert_eq!("", session_id(RpcMethod::Disconnect, br#"{"identifiers":"{\"id\":\"7\"}"}"#));
    }

    #[test]
    fn subscribe_confirms_and_streams() {
        let out = command(br#"{"command":"subscribe","identifier":"x"}"#).expect("command");
        assert_eq!(
            r#"{"status":1,"streams":["bench:x"],"transmissions":["{\"identifier\":\"x\",\"type\":\"confirm_subscription\"}"]}"#,
            out
        );
    }

    #[test]
    fn identifier_streams_and_rejections() {
        let out = command(br#"{"command":"subscribe","identifier":"{\"channel\":\"C\",\"stream\":\"s-1\"}"}"#)
            .expect("command");
        assert!(out.contains(r#""streams":["s-1"]"#), "{out}");
        let rpc = RpcServer::new(RpcServerConfig::default());
        let rejected = rpc.shared.connect(br#"{"env":{"url":"ws://h/cable?bench_sid=1&bench_reject=1"}}"#);
        assert!(rejected.starts_with(r#"{"status":2,"#) && rejected.contains("unauthorized"), "{rejected}");
        let accepted = rpc.shared.connect(br#"{"env":{"url":"ws://h/cable?bench_sid=1"}}"#);
        assert!(accepted.starts_with(r#"{"status":1,"#), "{accepted}");
    }

    /// The status line of a Disconnect call, or the connection error.
    fn call(url: &str) -> Result<String, String> {
        use std::io::{Read, Write};
        let addr = url.trim_start_matches("http://");
        let mut s = std::net::TcpStream::connect(addr).map_err(|e| e.to_string())?;
        s.set_read_timeout(Some(Duration::from_secs(2))).map_err(|e| e.to_string())?;
        let req = "POST /disconnect HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
        s.write_all(req.as_bytes()).map_err(|e| e.to_string())?;
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        Ok(out.lines().next().unwrap_or_default().to_owned())
    }

    #[test]
    fn fault_controls() {
        let rpc = RpcServer::new(RpcServerConfig::default());
        assert_eq!(Ok("HTTP/1.1 200 OK".to_owned()), call(&rpc.url()));
        rpc.set_error_share(1.0);
        assert_eq!(Ok("HTTP/1.1 500 Internal Server Error".to_owned()), call(&rpc.url()));
        assert_eq!(1, rpc.injected_errors());
        rpc.set_error_share(0.0);

        rpc.set_down(true);
        let refused = (0..50).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            call(&rpc.url()).is_err()
        });
        assert!(refused, "connections are refused while down");
        rpc.set_down(false);
        let back = (0..50).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            call(&rpc.url()) == Ok("HTTP/1.1 200 OK".to_owned())
        });
        assert!(back, "answers again on the same port");
    }
}
