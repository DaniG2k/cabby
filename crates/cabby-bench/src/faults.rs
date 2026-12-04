//! Fault schedules of `soak --fault-schedule` ([`crate::scenarios::soak`]): what
//! goes wrong, when, and how a fault window is judged once it has cleared.
//!
//! # Spec
//!
//! A comma-separated list of faults, each `<kind>[=<share>%]@<start>[+<length>]`,
//! times in Go duration syntax from the start of the load:
//!
//! | kind | length | what happens |
//! |---|---|---|
//! | `redis-freeze`, `postgres-freeze` | required | every connection to the backend stalls (nothing forwarded, sockets open) |
//! | `redis-sever`, `postgres-sever` | optional | every connection to the backend closes; new ones are refused for the length |
//! | `redis-failover` | none | `SENTINEL FAILOVER` of the Sentinel set's master |
//! | `rpc-down` | required | the fake RPC application stops (connections refused and dropped), then comes back |
//! | `rpc-5xx=<p>%` | required | that share of RPC calls is answered with a 500 |
//! | `stop-reading=<p>%` | required | that share of `-c` extra clients subscribe to a stream fed with 16 KiB broadcasts, then never read; the bench closes them at the end |
//!
//! For example `redis-freeze@60s+30s,rpc-5xx=20%@150s+60s`. The backend faults need
//! `--backend-url` of the same kind ([`BackendUrl`]).
//!
//! # Windows
//!
//! Each fault has a window: `pre` is the settle time before it starts, `during` runs
//! from its start until a settle time after it ended (the recovery), `post` is the
//! settle time after that ([`Fault::phases`]). Losses and client errors are
//! tolerated inside `[start - grace, end + settle)` ([`Fault::tolerance`]) and
//! counted against that window; outside every window they fail the run.
//!
//! A window passes ([`WindowReport::failures`]) when the fault was applied, one of
//! its server counters moved ([`Fault::counters`]), the server's RSS after the
//! recovery is within 10% of its RSS when the fault started, it holds at most
//! [`BACKEND_SLACK`] more backend connections than then (through the proxy), and, for
//! `stop-reading`, no other session was closed by the server, the server closed
//! the stalled sessions, and the p99 delivery latency of the other clients during
//! the window stayed under twice its `pre` value.

use std::net::{SocketAddr, ToSocketAddrs};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::scenarios::parse_go_duration;

/// The backend behind the server's broker and pub/sub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Redis,
    Postgres,
    /// A Redis Sentinel set (`redis+sentinel://`).
    RedisSentinel,
}

impl Backend {
    /// The server's `--broker` and `--pubsub` adapter.
    pub fn adapter(self) -> &'static str {
        match self {
            Backend::Redis | Backend::RedisSentinel => "redis",
            Backend::Postgres => "postgres",
        }
    }
}

/// `--backend-url`: `redis://[user:pass@]host:port[/db]`,
/// `postgres://user:pass@host:port/db` (both reached through the bench's fault
/// proxy) or `redis+sentinel://host:port/<master set>` (the server asks that
/// Sentinel; no proxy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendUrl {
    pub backend: Backend,
    /// `user:pass@` or empty.
    userinfo: String,
    /// `host:port` of the backend (or of the Sentinel).
    pub host_port: String,
    /// What follows the authority: `/db`, `/<master set>` or empty.
    path: String,
}

impl BackendUrl {
    pub fn parse(url: &str) -> Result<Self, String> {
        let (scheme, rest) = url.split_once("://").ok_or_else(|| format!("--backend-url {url:?}: no scheme"))?;
        let backend = match scheme {
            "redis" => Backend::Redis,
            "postgres" | "postgresql" => Backend::Postgres,
            "redis+sentinel" => Backend::RedisSentinel,
            other => return Err(format!("--backend-url: unknown scheme {other:?} (redis, postgres, redis+sentinel)")),
        };
        let (authority, path) = rest.find('/').map_or((rest, ""), |i| rest.split_at(i));
        let (userinfo, host_port) = match authority.rfind('@') {
            Some(i) => (&authority[..=i], &authority[i + 1..]),
            None => ("", authority),
        };
        if !host_port.rsplit_once(':').is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok()) {
            return Err(format!("--backend-url {url:?}: host:port expected"));
        }
        if backend == Backend::RedisSentinel && path.trim_start_matches('/').is_empty() {
            return Err(format!("--backend-url {url:?}: the master set's name is missing"));
        }
        Ok(Self { backend, userinfo: userinfo.to_owned(), host_port: host_port.to_owned(), path: path.to_owned() })
    }

    /// The backend's (or Sentinel's) address.
    pub fn socket_addr(&self) -> Result<SocketAddr, String> {
        self.host_port
            .to_socket_addrs()
            .map_err(|e| format!("{}: {e}", self.host_port))?
            .next()
            .ok_or_else(|| format!("{}: no address", self.host_port))
    }

    /// Whether the server reaches the backend through the fault proxy.
    pub fn proxied(&self) -> bool {
        self.backend != Backend::RedisSentinel
    }

    /// The Sentinel set's master name.
    pub fn master_set(&self) -> &str {
        self.path.trim_start_matches('/')
    }

    /// The server flags for this backend, reached at `proxy` when it is proxied:
    /// broker and pub/sub adapters and the connection settings.
    pub fn server_args(&self, proxy: Option<SocketAddr>) -> Vec<String> {
        let adapter = self.backend.adapter();
        let host_port = proxy.map_or_else(|| self.host_port.clone(), |a| a.to_string());
        let mut args = vec![format!("--broker={adapter}"), format!("--pubsub={adapter}")];
        match self.backend {
            Backend::Redis => args.push(format!("--redis_url=redis://{}{host_port}{}", self.userinfo, self.path)),
            Backend::Postgres => {
                args.push(format!("--postgres_url=postgres://{}{host_port}{}", self.userinfo, self.path));
            }
            Backend::RedisSentinel => {
                args.push(format!("--redis_url=redis://{}{}", self.userinfo, self.master_set()));
                args.push(format!("--redis_sentinels={}", self.host_port));
            }
        }
        args
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FaultKind {
    Freeze(Backend),
    Sever(Backend),
    RedisFailover,
    RpcDown,
    /// Share of calls answered with a 500 (0..=1).
    Rpc5xx(f64),
    /// Share of `-c` that stops reading (0..=1).
    StopReading(f64),
}

/// One fault of a schedule.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fault {
    pub kind: FaultKind,
    /// From the start of the load.
    pub at: Duration,
    pub length: Duration,
}

/// The counters of a Redis fault: the broker reconnects, errs or times out.
const REDIS_COUNTERS: &[&str] =
    &["redis_broker_reconnects_total", "redis_broker_errors_total", "redis_broker_timeouts_total"];
const POSTGRES_COUNTERS: &[&str] = &["postgres_reconnects_total", "postgres_errors_total"];
const RPC_COUNTERS: &[&str] = &["rpc_error_total", "rpc_retries_total", "rpc_timeout_total"];
const SLOW_COUNTERS: &[&str] = &["disconnected_slow_clients_total", "timeout_server_msg_total"];

fn backend_name(b: Backend) -> &'static str {
    match b {
        Backend::Redis | Backend::RedisSentinel => "redis",
        Backend::Postgres => "postgres",
    }
}

fn percent(share: f64) -> String {
    format!("{}%", (share * 1e4).round() / 1e2)
}

impl Fault {
    /// The fault as the spec writes it (`rpc-5xx=20%@2m0s+1m0s`).
    pub fn label(&self) -> String {
        let kind = match self.kind {
            FaultKind::Freeze(b) => format!("{}-freeze", backend_name(b)),
            FaultKind::Sever(b) => format!("{}-sever", backend_name(b)),
            FaultKind::RedisFailover => "redis-failover".to_owned(),
            FaultKind::RpcDown => "rpc-down".to_owned(),
            FaultKind::Rpc5xx(s) => format!("rpc-5xx={}", percent(s)),
            FaultKind::StopReading(s) => format!("stop-reading={}", percent(s)),
        };
        let go = cabby_core::utils::go_duration;
        if self.length.is_zero() {
            format!("{kind}@{}", go(self.at))
        } else {
            format!("{kind}@{}+{}", go(self.at), go(self.length))
        }
    }

    pub fn end(&self) -> Duration {
        self.at + self.length
    }

    /// The server counters of which at least one must move during the window.
    pub fn counters(&self) -> &'static [&'static str] {
        match self.kind {
            FaultKind::Freeze(Backend::Postgres) | FaultKind::Sever(Backend::Postgres) => POSTGRES_COUNTERS,
            FaultKind::Freeze(_) | FaultKind::Sever(_) | FaultKind::RedisFailover => REDIS_COUNTERS,
            FaultKind::RpcDown | FaultKind::Rpc5xx(_) => RPC_COUNTERS,
            FaultKind::StopReading(_) => SLOW_COUNTERS,
        }
    }

    /// `[start - grace, end + settle)`: losses and client errors in this span count
    /// against the window instead of failing the run.
    pub fn tolerance(&self, grace: Duration, settle: Duration) -> (Duration, Duration) {
        (self.at.saturating_sub(grace), self.end() + settle)
    }

    /// The `pre`, `during` and `post` spans of the window ([module docs](self)).
    pub fn phases(&self, settle: Duration) -> [(Duration, Duration); 3] {
        let cleared = self.end() + settle;
        [(self.at.saturating_sub(settle), self.at), (self.at, cleared), (cleared, cleared + settle)]
    }

    /// When the window has cleared and been measured: the end of `post`.
    pub fn measured(&self, settle: Duration) -> Duration {
        self.phases(settle)[2].1
    }
}

/// Parses a schedule ([module docs](self)); `backend` is the kind of
/// `--backend-url`, if any.
pub fn parse_schedule(spec: &str, backend: Option<Backend>) -> Result<Vec<Fault>, String> {
    let mut faults = Vec::new();
    for item in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let bad = |why: &str| format!("--fault-schedule {item:?}: {why}");
        let (kind, when) = item.split_once('@').ok_or_else(|| bad("no @<start>"))?;
        let (name, share) = match kind.split_once('=') {
            Some((n, v)) => {
                let pct = v.strip_suffix('%').ok_or_else(|| bad("the share needs a %"))?;
                let pct: f64 = pct.parse().map_err(|_| bad("the share is not a number"))?;
                if !(pct > 0.0 && pct <= 100.0) {
                    return Err(bad("the share must be in (0, 100]%"));
                }
                (n, Some(pct / 100.0))
            }
            None => (kind, None),
        };
        let (at, length) = match when.split_once('+') {
            Some((a, l)) => (a, Some(l)),
            None => (when, None),
        };
        let at = parse_go_duration(at).map_err(|e| bad(&e))?;
        let length = length.map(parse_go_duration).transpose().map_err(|e| bad(&e))?;
        let need_backend = |b: Backend| {
            if backend == Some(b) { Ok(b) } else { Err(bad(&format!("needs a {} --backend-url", backend_label(b)))) }
        };
        let (kind, length_rule) = match (name, share) {
            ("redis-freeze", None) => (FaultKind::Freeze(need_backend(Backend::Redis)?), Length::Required),
            ("postgres-freeze", None) => (FaultKind::Freeze(need_backend(Backend::Postgres)?), Length::Required),
            ("redis-sever", None) => (FaultKind::Sever(need_backend(Backend::Redis)?), Length::Optional),
            ("postgres-sever", None) => (FaultKind::Sever(need_backend(Backend::Postgres)?), Length::Optional),
            ("redis-failover", None) => {
                need_backend(Backend::RedisSentinel)?;
                (FaultKind::RedisFailover, Length::None)
            }
            ("rpc-down", None) => (FaultKind::RpcDown, Length::Required),
            ("rpc-5xx", Some(s)) => (FaultKind::Rpc5xx(s), Length::Required),
            ("stop-reading", Some(s)) => (FaultKind::StopReading(s), Length::Required),
            ("rpc-5xx" | "stop-reading", None) => return Err(bad("needs =<share>%")),
            (_, Some(_)) if KINDS.contains(&name) => return Err(bad("takes no share")),
            _ => return Err(bad(&format!("unknown fault (one of {})", KINDS.join(", ")))),
        };
        let length = match (length_rule, length) {
            (Length::Required, None | Some(Duration::ZERO)) => return Err(bad("needs +<length>")),
            (Length::None, Some(_)) => return Err(bad("takes no length")),
            (_, l) => l.unwrap_or_default(),
        };
        faults.push(Fault { kind, at, length });
    }
    if faults.is_empty() {
        return Err("--fault-schedule: no fault".into());
    }
    Ok(faults)
}

const KINDS: &[&str] = &[
    "redis-freeze",
    "redis-sever",
    "redis-failover",
    "postgres-freeze",
    "postgres-sever",
    "rpc-down",
    "rpc-5xx",
    "stop-reading",
];

#[derive(Clone, Copy)]
enum Length {
    Required,
    Optional,
    None,
}

fn backend_label(b: Backend) -> &'static str {
    match b {
        Backend::Redis => "redis://",
        Backend::Postgres => "postgres://",
        Backend::RedisSentinel => "redis+sentinel://",
    }
}

/// Sends one command to a Redis server (or Sentinel) at `addr` and returns its
/// first reply line (`+OK`, `-ERR ...`).
pub async fn redis_command(addr: SocketAddr, args: &[&str]) -> Result<String, String> {
    let mut cmd = format!("*{}\r\n", args.len());
    for a in args {
        cmd.push_str(&format!("${}\r\n{a}\r\n", a.len()));
    }
    let talk = async {
        let mut s = tokio::net::TcpStream::connect(addr).await.map_err(|e| format!("{addr}: {e}"))?;
        s.write_all(cmd.as_bytes()).await.map_err(|e| format!("{addr}: {e}"))?;
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line).await.map_err(|e| format!("{addr}: {e}"))?;
        Ok(line.trim_end().to_owned())
    };
    tokio::time::timeout(Duration::from_secs(5), talk).await.map_err(|_| format!("{addr}: no answer in 5s"))?
}

/// What one fault window measured ([`WindowReport::failures`] judges it).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WindowReport {
    /// Why the fault could not be applied.
    pub apply_error: Option<String>,
    /// The deltas of [`Fault::counters`] from the fault's start to the end of the
    /// window; `None` when the server does not report the counter.
    pub counter_deltas: Vec<(&'static str, Option<f64>)>,
    pub rss_pre_mb: f64,
    pub rss_post_mb: f64,
    /// Sessions of the regular clients that the server closed inside the window.
    pub server_closed: u64,
    /// `pre` and `during` p99 delivery latency of the regular clients, when there
    /// were deliveries to measure.
    pub p99_pre_ms: Option<f64>,
    pub p99_during_ms: Option<f64>,
    /// `stop-reading`: the stalled clients and how many of them the server closed.
    pub stalled: Option<(u64, u64)>,
    /// Connections to the backend through the fault proxy when the fault started
    /// and after the recovery.
    pub backend_connections: Option<(u64, u64)>,
}

/// After the recovery the server may hold this many more backend connections
/// than when the fault started.
pub const BACKEND_SLACK: u64 = 2;

/// RSS after the recovery may exceed RSS at the fault's start by this share.
pub const RSS_TOLERANCE: f64 = 0.10;
/// `stop-reading`: the regular clients' p99 during the window may reach this
/// multiple of its `pre` value.
pub const P99_FACTOR: f64 = 2.0;

impl WindowReport {
    /// The criteria the window failed, empty when it passed.
    pub fn failures(&self, fault: &Fault) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(e) = &self.apply_error {
            out.push(format!("the fault was not applied: {e}"));
        }
        if !self.counter_deltas.iter().any(|(_, d)| d.is_some_and(|d| d > 0.0)) {
            out.push(format!("none of {} moved", fault.counters().join(", ")));
        }
        if self.rss_post_mb > self.rss_pre_mb * (1.0 + RSS_TOLERANCE) {
            out.push(format!(
                "RSS {:.1} MiB after the recovery, more than 10% above {:.1} MiB",
                self.rss_post_mb, self.rss_pre_mb
            ));
        }
        if let Some((pre, post)) = self.backend_connections
            && post > pre + BACKEND_SLACK
        {
            out.push(format!("{post} backend connections after the recovery, {pre} when the fault started"));
        }
        if matches!(fault.kind, FaultKind::StopReading(_)) {
            if self.server_closed > 0 {
                out.push(format!("the server closed {} sessions of clients that read", self.server_closed));
            }
            match self.stalled {
                Some((_, closed)) if closed > 0 => {}
                Some((n, _)) => out.push(format!("the server closed none of the {n} clients that stopped reading")),
                None => out.push("no client stopped reading".into()),
            }
            match (self.p99_pre_ms, self.p99_during_ms) {
                (Some(pre), Some(during)) if during >= pre * P99_FACTOR => {
                    out.push(format!("p99 {during:.2} ms during the window, at least twice the {pre:.2} ms before"));
                }
                (Some(_), Some(_)) => {}
                _ => out.push("no deliveries to measure the p99 before or during the window".into()),
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    #[test]
    fn parses_schedules() {
        let f = parse_schedule("redis-freeze@60s+30s, rpc-5xx=20%@2m+1m,redis-sever@5m", Some(Backend::Redis))
            .expect("parsed");
        assert_eq!(
            vec![
                Fault { kind: FaultKind::Freeze(Backend::Redis), at: secs(60), length: secs(30) },
                Fault { kind: FaultKind::Rpc5xx(0.2), at: secs(120), length: secs(60) },
                Fault { kind: FaultKind::Sever(Backend::Redis), at: secs(300), length: Duration::ZERO },
            ],
            f
        );
        assert_eq!(
            vec!["redis-freeze@1m0s+30s", "rpc-5xx=20%@2m0s+1m0s", "redis-sever@5m0s"],
            f.iter().map(Fault::label).collect::<Vec<_>>()
        );
        let f = parse_schedule("stop-reading=5%@1m+2m,redis-failover@30s", Some(Backend::RedisSentinel)).expect("ok");
        assert_eq!(FaultKind::StopReading(0.05), f[0].kind);
        assert_eq!(FaultKind::RedisFailover, f[1].kind);
    }

    #[test]
    fn rejects_bad_schedules() {
        for (spec, backend, why) in [
            ("", None, "no fault"),
            ("redis-freeze@60s", Some(Backend::Redis), "needs +<length>"),
            ("redis-freeze@60s+30s", None, "needs a redis:// --backend-url"),
            ("postgres-sever@60s", Some(Backend::Redis), "needs a postgres://"),
            ("redis-failover@60s+5s", Some(Backend::RedisSentinel), "takes no length"),
            ("rpc-5xx@60s+5s", None, "needs =<share>%"),
            ("rpc-5xx=20@60s+5s", None, "needs a %"),
            ("rpc-5xx=0%@60s+5s", None, "(0, 100]"),
            ("rpc-down=5%@60s+5s", None, "takes no share"),
            ("rpc-up@60s", None, "unknown fault"),
            ("rpc-down+5s", None, "no @<start>"),
            ("rpc-down@x+5s", None, "invalid duration"),
        ] {
            let e = parse_schedule(spec, backend).expect_err(spec);
            assert!(e.contains(why), "{spec}: {e}");
        }
    }

    #[test]
    fn backend_urls() {
        let proxy = SocketAddr::from(([127, 0, 0, 1], 7000));
        let r = BackendUrl::parse("redis://10.0.0.2:6379/").expect("redis");
        assert_eq!(
            vec!["--broker=redis", "--pubsub=redis", "--redis_url=redis://127.0.0.1:7000/"],
            r.server_args(Some(proxy))
        );
        let p = BackendUrl::parse("postgres://cabby:pw@db:5432/cabby").expect("postgres");
        assert_eq!(
            vec!["--broker=postgres", "--pubsub=postgres", "--postgres_url=postgres://cabby:pw@127.0.0.1:7000/cabby"],
            p.server_args(Some(proxy))
        );
        let s = BackendUrl::parse("redis+sentinel://127.0.0.1:26379/mymaster").expect("sentinel");
        assert!(!s.proxied());
        assert_eq!(
            vec![
                "--broker=redis",
                "--pubsub=redis",
                "--redis_url=redis://mymaster",
                "--redis_sentinels=127.0.0.1:26379"
            ],
            s.server_args(None)
        );
        for bad in ["nats://h:1", "redis://h", "redis+sentinel://h:1", "redis://:1/"] {
            assert!(BackendUrl::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn windows() {
        let f = Fault { kind: FaultKind::RpcDown, at: secs(60), length: secs(20) };
        assert_eq!((secs(59), secs(110)), f.tolerance(secs(1), secs(30)));
        assert_eq!([(secs(30), secs(60)), (secs(60), secs(110)), (secs(110), secs(140))], f.phases(secs(30)));
        assert_eq!(secs(140), f.measured(secs(30)));
    }

    #[test]
    fn judges_windows() {
        let freeze = Fault { kind: FaultKind::Freeze(Backend::Redis), at: secs(60), length: secs(30) };
        let ok = WindowReport {
            counter_deltas: vec![("redis_broker_reconnects_total", Some(2.0)), ("redis_broker_errors_total", None)],
            rss_pre_mb: 100.0,
            rss_post_mb: 109.0,
            ..Default::default()
        };
        assert_eq!(Vec::<String>::new(), ok.failures(&freeze));
        let still = WindowReport { counter_deltas: vec![("redis_broker_reconnects_total", Some(0.0))], ..ok.clone() };
        assert!(still.failures(&freeze)[0].contains("moved"));
        let grown = WindowReport { rss_post_mb: 111.0, ..ok.clone() };
        assert!(grown.failures(&freeze)[0].contains("RSS"));
        let pooled = WindowReport { backend_connections: Some((5, 7)), ..ok.clone() };
        assert_eq!(Vec::<String>::new(), pooled.failures(&freeze));
        let leaked = WindowReport { backend_connections: Some((5, 8)), ..ok.clone() };
        assert!(leaked.failures(&freeze)[0].contains("backend connections"));

        let stall = Fault { kind: FaultKind::StopReading(0.05), at: secs(60), length: secs(60) };
        let slow = WindowReport {
            counter_deltas: vec![("disconnected_slow_clients_total", Some(10.0))],
            stalled: Some((10, 10)),
            p99_pre_ms: Some(2.0),
            p99_during_ms: Some(3.9),
            ..ok.clone()
        };
        assert_eq!(Vec::<String>::new(), slow.failures(&stall));
        let worse = WindowReport { p99_during_ms: Some(4.0), server_closed: 1, stalled: Some((10, 0)), ..slow };
        assert_eq!(3, worse.failures(&stall).len(), "{:?}", worse.failures(&stall));
    }
}
