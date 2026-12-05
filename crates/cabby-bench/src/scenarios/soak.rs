//! `soak` (Cabby addition, no upstream counterpart): a memory-stability run under
//! long connection churn, deviation D-005.
//!
//! One server runs in RPC mode against the harness's fake RPC application
//! ([`crate::rpc_server`], `--rpc-latency` per call, default 5 ms) for `--duration`.
//! The traffic imitates a Rails app with Turbo pages: few broadcasts, a lot of
//! connection and subscription churn.
//!
//! * **Clients.** `-c` client tasks (default 200) each loop: connect; authenticate
//!   over RPC Connect (a `--reject-auth` fraction, default 2%, is rejected like a
//!   failed Rails authentication); subscribe to 1..=`-s` channels (default 3) whose
//!   `stream_from` streams are picked from `-S` streams (`soak-1..soak-<S>`); stay for
//!   a random lifetime in `--lifetime-min..--lifetime-max` (2–30 s), navigating
//!   0..=`--navigations` times (default 2) like Turbo visits (channels that are not on
//!   the next page are unsubscribed, new ones subscribed, shared ones kept); then
//!   disconnect, with a close handshake (`--clean-close`, default 50%) or by
//!   dropping the TCP connection; pause `--pause-min..--pause-max`; repeat. Client
//!   start times are spread over `--ramp`.
//! * **Publisher.** One task broadcasts at `-r` messages per second (default 20) to
//!   random streams over the HTTP broadcast endpoint, one POST at a time on a
//!   keep-alive connection. Each payload is `<stream>|<seq>|<dispatch time>`.
//! * **Reconciliation.** Each subscription records what it receives. When it ends
//!   (unsubscribe or disconnect), it expects exactly the broadcasts on its stream
//!   whose POST started at least `--grace` (default 1 s) after the confirmation and
//!   completed at least `--grace` before the unsubscribe or disconnect; broadcasts
//!   closer to either edge may or may not arrive. Expected broadcasts it did not get
//!   are `messages_missing`; a sequence number received twice on one subscription is a
//!   duplicate; a payload naming another stream is misrouted. Delivery latency is
//!   POST dispatch → receipt.
//! * **Sampling.** Every `--sample-interval` (default 30 s) the harness samples the
//!   server process from procfs (RSS, threads, fds, sockets) and, when its metrics
//!   endpoint has them, the `clients_num`, `broadcast_streams_num`,
//!   `disconnect_queue_size`, `goroutines_num` and `mem_sys_bytes` gauges, plus its own
//!   session and subscription counts. `--samples-out` writes them as CSV (one row per
//!   sample, flushed as it is taken, so an aborted run keeps its data); short runs also
//!   print them as compact series.
//! * **End.** The clients leave (with the same clean/abrupt mix), the harness waits for
//!   the disconnect queue to drain (RPC Disconnect calls settled and the server's
//!   `clients_num` and `disconnect_queue_size` gauges at 0, at most `--drain-timeout`),
//!   waits `--settle` (default 30 s) and samples the residual resources.
//!
//! Reported: `rss_start_mb` (first sample after `--warmup`, default 5 min),
//! `rss_end_mb` (when the clients stop), `rss_max_mb`, `rss_slope_mb_per_hour` (least
//! squares over the post-warm-up samples), the `residual_*` resources against the
//! `baseline_*` ones sampled before the first client, connection, authentication and
//! subscription counts, delivery reconciliation, and generator saturation
//! (`generator_*`, plus publisher ticks more than 5 ms late).
//!
//! * **History.** With `--history-share` (default 0; the server needs a broker), that
//!   share of subscriptions recovers like a client that tracks history: when it ends,
//!   it asks for its stream's history since its confirmation (`history` with `since`),
//!   on its connection or, when the server closed that, on a new one, every 2 s until
//!   the server confirms (at most 2 minutes). Every broadcast its window expects must
//!   then have arrived (`history_missing`); duplicates are not counted for these.
//! * **Faults.** `--fault-schedule` runs faults on a timer ([`crate::faults`] has the
//!   spec syntax and the criteria): the server's backend (`--backend-url`, which also
//!   sets its broker and pub/sub) is reached through the bench's fault proxy
//!   ([`crate::fault_proxy`]) for freezes and severed connections; a Sentinel set is
//!   failed over; the fake RPC application goes down or answers 500s; extra clients
//!   stop reading. Each window reports its losses (before the fault's end and
//!   after it), its recovery time, the client errors and sessions the server closed
//!   inside it, the deltas of its server counters, RSS, threads, descriptors and
//!   tasks (`goroutines_num`) when it started, after its recovery and at the end of
//!   `post` (RSS also every 2 s over `post`), and the p99 delivery latency before,
//!   during and after it (`fault_<n>_*`). `--rss-control` names the samples CSV of
//!   a run with the same flags and no fault: the median RSS over each window's
//!   `post` is then judged against that run's over the same span of the load.
//!   The run passes (`fault_result=pass`, with a one-line `fault_summary`) when
//!   every window passes, nothing else fails the run (the exit codes below) and,
//!   after the clients left, the threads, descriptors, sockets and tasks are back
//!   to their baseline (2 each of slack; backend connections a pool opened under
//!   load are left out, up to those when the first fault started plus 2: each
//!   window checks the rest). Otherwise it fails (`fault_result=fail`, with every
//!   reason in `fault_failures`), or, stopped before it completed, is
//!   `interrupted`, whatever it measured.
//!
//! The server's output is searched for panic messages (`server_panics`; with
//! `--server-log`, the log file): any fails the run.
//!
//! Exit codes: 0 delivered as expected and drained, 1 server failure, a missing,
//! duplicate or misrouted delivery, a connection that failed or was refused, an
//! authentication that did not end as the client asked, a subscription or
//! broadcast that failed, a session the server closed, no delivery to check while
//! broadcasting (`-r` above 0), no drain, a panic, a server that did not shut down
//! cleanly, a client task still running 30 s after the load stopped (a history
//! recovery), or a failed fault window (losses and client errors inside a fault
//! window do not fail the run by themselves), 2 flag error, 130 interrupted, also
//! during the drain or the settle (the summary is still printed, with
//! `interrupted=true` and, with faults, `fault_result=interrupted` and
//! `fault_summary=INTERRUPTED ...`: the run did not complete, whatever its windows
//! measured).

use std::collections::{HashSet, VecDeque};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use bytes::Bytes;
use cabby_core::utils::go_duration;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;

use super::{FlagDef, FlagError, GeneratorMonitor, GeneratorReport, Kind, SUT_FLAGS, SignalScope, Ui, mib, ms};
use crate::cable::{Command, Conn, Route, Sink, SubFlags};
use crate::cancel::CancelToken;
use crate::fault_proxy::FaultProxy;
use crate::faults::{
    BACKEND_SLACK, BackendUrl, Criteria, Fault, FaultKind, RssReference, WindowReport, median, order_schedule,
    parse_schedule,
};
use crate::gojson;
use crate::histogram::{Histogram, HistogramSnapshot};
use crate::net::{self, Target};
use crate::resources::ProcessResources;
use crate::rng::Rng;
use crate::rpc_server::{RpcMethod, RpcServer, RpcServerConfig};
use crate::runtime::{block_on, now_ns, rt};
use crate::server::{Metrics, Server, ServerConfig, ServerExit, ServerLog, ServerTuning};

const NAME: &str = "soak";
/// The server's stats refresh interval: gauges are at most this stale.
const STATS_REFRESH: Duration = Duration::from_secs(1);
/// Deadlines of one client operation.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(5);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const POST_TIMEOUT: Duration = Duration::from_secs(10);
/// A publisher tick this late counts against the generator.
const LATE_TICK: Duration = Duration::from_millis(5);
/// Series printed in the summary when there are at most this many samples.
const MAX_INLINE_SAMPLES: usize = 120;
/// How long the Disconnect counters must stand still before the drain is declared
/// although fewer Disconnect calls than authenticated sessions were seen.
const DRAIN_QUIET: Duration = Duration::from_secs(5);
/// A history request's deadline, the pause before the next attempt, and how long a
/// subscription keeps trying.
const HISTORY_TIMEOUT: Duration = Duration::from_secs(5);
const HISTORY_RETRY: Duration = Duration::from_secs(2);
const HISTORY_DEADLINE: Duration = Duration::from_secs(120);
/// `stop-reading`: the stream the stalled clients subscribe to, its broadcasts
/// (size, rate), and the stalled clients' receive buffer.
const STALL_STREAM: &str = "soak-stall";
const STALL_PAYLOAD: usize = 16 * 1024;
const STALL_RATE: f64 = 20.0;
const STALL_RCVBUF: u32 = 4096;
/// Residual threads, descriptors and sockets may exceed the baseline by this much.
const RESIDUAL_SLACK: u64 = 2;
/// A fault window samples the server's RSS this often over `post`.
const RSS_STEP: Duration = Duration::from_secs(2);
/// How long the client tasks have to finish once the load stopped.
const CLIENT_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// Parsed flags.
#[derive(Debug, Clone, PartialEq)]
pub struct RunConfig {
    /// `-c`, default 200.
    pub c: usize,
    /// `-S`, default 100.
    pub big_s: usize,
    /// `-s`: most channels per page, default 3.
    pub s: usize,
    /// `-r` broadcasts per second, default 20 (0: none).
    pub r: f64,
    pub duration: Duration,
    pub warmup: Duration,
    pub sample_interval: Duration,
    pub samples_out: Option<PathBuf>,
    pub rpc_latency: Duration,
    pub rpc_jitter: f64,
    pub reject_auth: f64,
    pub lifetime_min: Duration,
    pub lifetime_max: Duration,
    pub pause_min: Duration,
    pub pause_max: Duration,
    pub navigations: u64,
    pub clean_close: f64,
    pub grace: Duration,
    pub ramp: Duration,
    pub drain_timeout: Duration,
    pub settle: Duration,
    pub seed: u64,
    pub non_interactive: bool,
    pub server_log: Option<PathBuf>,
    pub sut: Option<PathBuf>,
    pub server_args: Vec<String>,
    /// `--history-share`: subscriptions that recover through history (0..1).
    pub history_share: f64,
    /// `--backend-url`: the backend of the server's broker and pub/sub.
    pub backend: Option<BackendUrl>,
    /// `--fault-schedule` ([`crate::faults`]).
    pub faults: Vec<Fault>,
    /// `--fault-settle`: recovery time after a fault, and the span measured before
    /// and after it.
    pub fault_settle: Duration,
    /// `--max-recovery` and `--p99-floor-ms` ([`Criteria`]).
    pub criteria: Criteria,
    /// `--rss-control`: `(elapsed seconds, RSS MiB)` of a run without faults.
    pub rss_control: Option<Vec<(f64, f64)>>,
}

const DEFS: &[FlagDef] = &[
    FlagDef { name: "c", kind: Kind::Int, default: "200", usage: "concurrent clients" },
    FlagDef { name: "S", kind: Kind::Int, default: "100", usage: "streams in the universe (soak-1..soak-<S>)" },
    FlagDef { name: "s", kind: Kind::Int, default: "3", usage: "most channels per page (each page has 1..s)" },
    FlagDef { name: "r", kind: Kind::Float, default: "20", usage: "broadcasts per second to random streams (0: none)" },
    FlagDef { name: "duration", kind: Kind::Duration, default: "2h0m0s", usage: "load duration" },
    FlagDef {
        name: "warmup",
        kind: Kind::Duration,
        default: "5m0s",
        usage: "samples before this are left out of rss_start_mb and the slope",
    },
    FlagDef { name: "sample-interval", kind: Kind::Duration, default: "30s", usage: "server sampling interval" },
    FlagDef { name: "samples-out", kind: Kind::Str, default: "", usage: "CSV file for the samples" },
    FlagDef { name: "rpc-latency", kind: Kind::Duration, default: "5ms", usage: "fake RPC latency per call" },
    FlagDef { name: "rpc-jitter", kind: Kind::Float, default: "0.3", usage: "RPC latency jitter fraction (0..1)" },
    FlagDef {
        name: "reject-auth",
        kind: Kind::Float,
        default: "0.02",
        usage: "fraction of connections the RPC app rejects (unauthorized)",
    },
    FlagDef { name: "lifetime-min", kind: Kind::Duration, default: "2s", usage: "shortest connection lifetime" },
    FlagDef { name: "lifetime-max", kind: Kind::Duration, default: "30s", usage: "longest connection lifetime" },
    FlagDef { name: "pause-min", kind: Kind::Duration, default: "500ms", usage: "shortest pause between connections" },
    FlagDef { name: "pause-max", kind: Kind::Duration, default: "5s", usage: "longest pause between connections" },
    FlagDef {
        name: "navigations",
        kind: Kind::Int,
        default: "2",
        usage: "most page visits per connection (unsubscribe/resubscribe), 0..n",
    },
    FlagDef {
        name: "clean-close",
        kind: Kind::Float,
        default: "0.5",
        usage: "fraction of disconnects with a close handshake (the rest drop the TCP connection)",
    },
    FlagDef {
        name: "grace",
        kind: Kind::Duration,
        default: "1s",
        usage: "broadcasts this close to a subscription's confirmation or end are not expected",
    },
    FlagDef { name: "ramp", kind: Kind::Duration, default: "10s", usage: "client start times are spread over this" },
    FlagDef {
        name: "drain-timeout",
        kind: Kind::Duration,
        default: "2m0s",
        usage: "max wait for the disconnect queue after the clients leave",
    },
    FlagDef {
        name: "settle",
        kind: Kind::Duration,
        default: "30s",
        usage: "wait after the drain before sampling residual resources",
    },
    FlagDef { name: "seed", kind: Kind::Int, default: "1", usage: "random seed" },
    FlagDef { name: "non-interactive", kind: Kind::Bool, default: "", usage: "no progress output on stderr" },
    FlagDef { name: "server-log", kind: Kind::Str, default: "", usage: "write the server's debug log to this file" },
    FlagDef {
        name: "history-share",
        kind: Kind::Float,
        default: "0",
        usage: "share of subscriptions that recover their stream's history when they end (needs a broker)",
    },
    FlagDef {
        name: "backend-url",
        kind: Kind::Str,
        default: "",
        usage: "broker and pub/sub backend: redis://, postgres:// (through the fault proxy) or redis+sentinel://host:port/<master>",
    },
    FlagDef {
        name: "fault-schedule",
        kind: Kind::Str,
        default: "",
        usage: "faults, e.g. redis-freeze@60s+30s,rpc-5xx=20%@150s+60s (docs/stress-testing.md)",
    },
    FlagDef {
        name: "fault-settle",
        kind: Kind::Duration,
        default: "30s",
        usage: "recovery time after each fault, and the span measured before and after it",
    },
    FlagDef {
        name: "max-recovery",
        kind: Kind::Duration,
        default: "5s",
        usage: "after a fault ends, broadcasts may be lost or late for this long",
    },
    FlagDef {
        name: "p99-floor-ms",
        kind: Kind::Float,
        default: "0",
        usage: "stop-reading fails on the p99 only when it doubled and grew by this many ms",
    },
    FlagDef {
        name: "rss-control",
        kind: Kind::Str,
        default: "",
        usage: "samples CSV of a run without faults: RSS after each fault is judged against it",
    },
    SUT_FLAGS[0],
    SUT_FLAGS[1],
];

pub fn run(args: &[String], stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    let cfg = match parse_flags(args, stderr) {
        Ok(cfg) => cfg,
        Err(e) => {
            if e != "help" {
                let _ = writeln!(stderr, "error: {e}");
            }
            return super::EXIT_USAGE;
        }
    };
    let interrupt = CancelToken::new();
    let _signals = SignalScope::install(&interrupt);
    run_with_config(&interrupt, cfg, stdout, stderr)
}

fn optional_path(s: String) -> Option<PathBuf> {
    (!s.is_empty()).then(|| PathBuf::from(s))
}

pub fn parse_flags(args: &[String], stderr: &mut dyn Write) -> Result<RunConfig, String> {
    let p = match super::parse(NAME, DEFS, args, stderr) {
        Ok(p) => p,
        Err(FlagError::Help) => return Err("help".into()),
        Err(FlagError::Invalid(m)) => return Err(m),
    };
    let d = |name: &str, default: Duration| p.duration(name, default);
    let mut usage = |m: String| {
        super::write_usage(stderr, NAME, DEFS);
        m
    };
    let backend = match p.string("backend-url").as_str() {
        "" => None,
        url => Some(BackendUrl::parse(url).map_err(&mut usage)?),
    };
    let (grace, fault_settle) = (d("grace", Duration::from_secs(1)), d("fault-settle", Duration::from_secs(30)));
    let faults = match p.string("fault-schedule").as_str() {
        "" => Vec::new(),
        spec => {
            let mut faults = parse_schedule(spec, backend.as_ref().map(|b| b.backend)).map_err(&mut usage)?;
            order_schedule(&mut faults, grace, fault_settle).map_err(&mut usage)?;
            faults
        }
    };
    let rss_control = optional_path(p.string("rss-control")).map(|p| read_rss_control(&p)).transpose()?;
    let cfg = RunConfig {
        c: usize::try_from(p.int("c", 200)).unwrap_or(0),
        big_s: usize::try_from(p.int("S", 100)).unwrap_or(0),
        s: usize::try_from(p.int("s", 3)).unwrap_or(0),
        r: p.float("r", 20.0),
        duration: d("duration", Duration::from_secs(7200)),
        warmup: d("warmup", Duration::from_secs(300)),
        sample_interval: d("sample-interval", Duration::from_secs(30)),
        samples_out: optional_path(p.string("samples-out")),
        rpc_latency: d("rpc-latency", Duration::from_millis(5)),
        rpc_jitter: p.float("rpc-jitter", 0.3),
        reject_auth: p.float("reject-auth", 0.02),
        lifetime_min: d("lifetime-min", Duration::from_secs(2)),
        lifetime_max: d("lifetime-max", Duration::from_secs(30)),
        pause_min: d("pause-min", Duration::from_millis(500)),
        pause_max: d("pause-max", Duration::from_secs(5)),
        navigations: u64::try_from(p.int("navigations", 2)).unwrap_or(0),
        clean_close: p.float("clean-close", 0.5),
        grace,
        ramp: d("ramp", Duration::from_secs(10)),
        drain_timeout: d("drain-timeout", Duration::from_secs(120)),
        settle: d("settle", Duration::from_secs(30)),
        seed: p.int("seed", 1) as u64,
        non_interactive: p.boolean("non-interactive"),
        server_log: optional_path(p.string("server-log")),
        sut: optional_path(p.string("sut")),
        server_args: p.list("server-arg"),
        history_share: p.float("history-share", 0.0),
        backend,
        faults,
        fault_settle,
        criteria: Criteria {
            max_recovery: d("max-recovery", Duration::from_secs(5)),
            p99_floor_ms: p.float("p99-floor-ms", 0.0),
        },
        rss_control,
    };
    let unit = |v: f64| (0.0..=1.0).contains(&v);
    let problem = if cfg.c == 0 || cfg.big_s == 0 || cfg.s == 0 {
        Some("-c, -S and -s must be > 0")
    } else if cfg.s > cfg.big_s {
        Some("-s must not exceed -S")
    } else if !(cfg.r >= 0.0 && cfg.r.is_finite()) {
        Some("-r must be >= 0")
    } else if cfg.duration.is_zero() || cfg.sample_interval.is_zero() {
        Some("--duration and --sample-interval must be > 0")
    } else if cfg.warmup >= cfg.duration {
        Some("--warmup must be shorter than --duration")
    } else if cfg.lifetime_min > cfg.lifetime_max || cfg.pause_min > cfg.pause_max {
        Some("--lifetime-min/--pause-min must not exceed --lifetime-max/--pause-max")
    } else if !unit(cfg.rpc_jitter) || !unit(cfg.reject_auth) || !unit(cfg.clean_close) || !unit(cfg.history_share) {
        Some("--rpc-jitter, --reject-auth, --clean-close and --history-share must be in 0..1")
    } else if cfg.faults.iter().any(|f| f.measured(cfg.fault_settle) > cfg.duration) {
        Some("every fault must end at least two --fault-settle before the end of --duration")
    } else if !cfg.faults.is_empty() && cfg.fault_settle.is_zero() {
        Some("--fault-settle must be > 0")
    } else if !cfg.faults.is_empty() && cfg.criteria.max_recovery > cfg.fault_settle {
        Some("--max-recovery must not exceed --fault-settle")
    } else if !(cfg.criteria.p99_floor_ms >= 0.0 && cfg.criteria.p99_floor_ms.is_finite()) {
        Some("--p99-floor-ms must be >= 0")
    } else {
        None
    };
    if let Some(m) = problem {
        super::write_usage(stderr, NAME, DEFS);
        return Err(m.into());
    }
    Ok(cfg)
}

/// The `(elapsed seconds, RSS MiB)` columns of a samples CSV (`--samples-out`).
fn read_rss_control(path: &std::path::Path) -> Result<Vec<(f64, f64)>, String> {
    let bad = |why: String| format!("--rss-control {}: {why}", path.display());
    let text = std::fs::read_to_string(path).map_err(|e| bad(e.to_string()))?;
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().unwrap_or_default().split(',').collect();
    let column = |name: &str| header.iter().position(|h| *h == name).ok_or_else(|| bad(format!("no {name} column")));
    let (t, rss) = (column("elapsed_s")?, column("rss_mb")?);
    lines
        .filter(|l| !l.is_empty())
        .map(|l| {
            let fields: Vec<&str> = l.split(',').collect();
            let num = |i: usize| fields.get(i).and_then(|v| v.parse::<f64>().ok());
            num(t).zip(num(rss)).ok_or_else(|| bad(format!("unreadable row {l:?}")))
        })
        .collect()
}

/// The median RSS of `control` between `from` and `to` (seconds of the load).
fn control_rss(control: &[(f64, f64)], from: Duration, to: Duration) -> Option<f64> {
    let span = from.as_secs_f64()..=to.as_secs_f64();
    median(control.iter().filter(|(t, _)| span.contains(t)).map(|(_, rss)| *rss).collect())
}

// ------------------------------------------------------------------ shared state

/// Run-wide counters, updated by the client and publisher tasks.
#[derive(Default)]
struct Stats {
    sessions_attempted: AtomicU64,
    sessions_authenticated: AtomicU64,
    auth_rejected: AtomicU64,
    /// Marked for rejection but welcomed.
    auth_unexpected_accepts: AtomicU64,
    /// Marked for rejection but failed in another way.
    auth_unexpected_failures: AtomicU64,
    connect_errors: AtomicU64,
    /// The server closed a session the client did not close.
    unexpected_disconnects: AtomicU64,
    clean_disconnects: AtomicU64,
    /// Clean disconnects whose close handshake did not finish in time.
    clean_close_timeouts: AtomicU64,
    abrupt_disconnects: AtomicU64,
    subscriptions_confirmed: AtomicU64,
    subscription_failures: AtomicU64,
    unsubscribes: AtomicU64,
    navigations: AtomicU64,
    deliveries_expected: AtomicU64,
    deliveries_matched: AtomicU64,
    messages_received: AtomicU64,
    messages_missing: AtomicU64,
    messages_duplicate: AtomicU64,
    messages_misrouted: AtomicU64,
    publications_ok: AtomicU64,
    publications_failed: AtomicU64,
    publish_ticks: AtomicU64,
    publish_late_ticks: AtomicU64,
    history_subscriptions: AtomicU64,
    /// History requests the server confirmed, and attempts that failed.
    history_recoveries: AtomicU64,
    history_retries: AtomicU64,
    /// Subscriptions whose history was never confirmed.
    history_failures: AtomicU64,
    /// Broadcasts a history subscription expected and did not get, history included.
    history_missing: AtomicU64,
    /// Client tasks still running [`CLIENT_STOP_TIMEOUT`] after the load stopped
    /// (history recoveries): what they would have checked is unknown.
    clients_unfinished: AtomicU64,
    live_sessions: AtomicI64,
    live_subscriptions: AtomicI64,
    first_error: Mutex<Option<String>>,
}

fn inc(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

fn get(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

impl Stats {
    fn error(&self, e: String) {
        set_once(&self.first_error, e);
    }

    /// Every counter of the summary, in its order, and whether it counts what must
    /// not happen: a delivery missing, duplicated or misrouted, a connection,
    /// authentication, subscription or broadcast that did not go as expected, a
    /// session the server closed (outside fault windows), a history subscription
    /// that did not recover everything, a client task that did not finish.
    fn counters(&self) -> [(&'static str, &AtomicU64, bool); 30] {
        [
            ("sessions_attempted", &self.sessions_attempted, false),
            ("sessions_authenticated", &self.sessions_authenticated, false),
            ("auth_rejected", &self.auth_rejected, false),
            ("auth_unexpected_accepts", &self.auth_unexpected_accepts, true),
            ("auth_unexpected_failures", &self.auth_unexpected_failures, true),
            ("connect_errors", &self.connect_errors, true),
            ("unexpected_disconnects", &self.unexpected_disconnects, true),
            ("clean_disconnects", &self.clean_disconnects, false),
            ("clean_close_timeouts", &self.clean_close_timeouts, false),
            ("abrupt_disconnects", &self.abrupt_disconnects, false),
            ("subscriptions_confirmed", &self.subscriptions_confirmed, false),
            ("subscription_failures", &self.subscription_failures, true),
            ("navigations", &self.navigations, false),
            ("unsubscribes", &self.unsubscribes, false),
            ("publications_ok", &self.publications_ok, false),
            ("publications_failed", &self.publications_failed, true),
            ("publish_ticks", &self.publish_ticks, false),
            ("publish_late_ticks", &self.publish_late_ticks, false),
            ("messages_received", &self.messages_received, false),
            ("deliveries_expected", &self.deliveries_expected, false),
            ("deliveries_matched", &self.deliveries_matched, false),
            ("messages_missing", &self.messages_missing, true),
            ("messages_duplicate", &self.messages_duplicate, true),
            ("messages_misrouted", &self.messages_misrouted, true),
            ("history_subscriptions", &self.history_subscriptions, false),
            ("history_recoveries", &self.history_recoveries, false),
            ("history_retries", &self.history_retries, false),
            ("history_failures", &self.history_failures, true),
            ("history_missing", &self.history_missing, true),
            ("clients_unfinished", &self.clients_unfinished, true),
        ]
    }

    /// The counters of what must not happen.
    fn error_counters(&self) -> impl Iterator<Item = (&'static str, &AtomicU64)> {
        self.counters().into_iter().filter(|(_, _, error)| *error).map(|(k, c, _)| (k, c))
    }

    /// Why the counters fail the run: each error counter above 0 and, with a
    /// publisher (`publishing`), no delivery to check at all.
    fn failures(&self, publishing: bool) -> Vec<String> {
        let mut out: Vec<String> =
            self.error_counters().filter(|(_, c)| get(c) > 0).map(|(k, c)| format!("{k}={}", get(c))).collect();
        if publishing && get(&self.deliveries_expected) == 0 {
            out.push("no delivery to check while broadcasting".into());
        }
        out
    }
}

/// A completed broadcast: its sequence number and when its POST started and ended.
#[derive(Debug, Clone, Copy)]
struct Publication {
    seq: u64,
    start: u64,
    end: u64,
}

/// Completed broadcasts per stream, in dispatch order. The single sequential
/// publisher makes both `start` and `end` increase along each queue.
struct PublicationLog {
    streams: Vec<Mutex<VecDeque<Publication>>>,
    /// Entries older than this (ns) can no longer fall into a subscription window.
    horizon_ns: u64,
}

impl PublicationLog {
    fn push(&self, stream: usize, p: Publication) {
        let mut q = lock(&self.streams[stream]);
        q.push_back(p);
        let oldest = p.start.saturating_sub(self.horizon_ns);
        while q.front().is_some_and(|f| f.start < oldest) {
            q.pop_front();
        }
    }

    /// The broadcasts on `stream` that started at `lo` or later and completed at
    /// `hi` or earlier.
    fn window(&self, stream: usize, lo: u64, hi: u64) -> Vec<Publication> {
        let q = lock(&self.streams[stream]);
        let a = q.partition_point(|p| p.start < lo);
        let b = q.partition_point(|p| p.end <= hi);
        q.range(a..b.max(a)).copied().collect()
    }
}

/// The broadcast endpoint's body: `data` to `stream`.
fn broadcast_body(stream: &str, data: &str) -> String {
    let mut body = String::from("{\"stream\":");
    gojson::push_str(&mut body, stream);
    body.push_str(",\"data\":");
    gojson::push_str(&mut body, data);
    body.push('}');
    body
}

fn stream_name(i: usize) -> String {
    format!("soak-{}", i + 1)
}

/// The channel identifier whose RPC subscription streams from `stream`.
fn channel_identifier(stream: &str) -> String {
    format!(r#"{{"channel":"SoakChannel","stream":{}}}"#, gojson::string(stream))
}

/// What one subscription received.
struct SubState {
    stream: String,
    seqs: Mutex<HashSet<u64>>,
    /// A history subscription: what history replays again is no duplicate.
    history: bool,
    /// Set once it asked for its history: what arrives from then on (much of it
    /// older broadcasts) says nothing about delivery latency.
    replaying: AtomicBool,
}

/// A confirmed subscription of a live session.
struct ActiveSub {
    stream: usize,
    identifier: String,
    state: Arc<SubState>,
    flags: Arc<SubFlags>,
    confirmed_ns: u64,
    /// The confirmation's wall-clock time, in Unix seconds (history `since`).
    confirmed_unix: u64,
}

fn unix_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// What the server and its counters looked like at one moment.
#[derive(Clone, Default)]
struct Snapshot {
    resources: ProcessResources,
    metrics: Option<Metrics>,
    /// Connections to the backend through the fault proxy.
    backend: Option<u64>,
}

impl Snapshot {
    fn take(server: &Server, proxy: Option<&FaultProxy>) -> Self {
        Self {
            resources: server.resources().unwrap_or_default(),
            metrics: server.metrics().ok(),
            backend: proxy.map(FaultProxy::open),
        }
    }

    fn metric(&self, name: &str) -> Option<f64> {
        self.metrics.as_ref().and_then(|m| m.value(name))
    }
}

/// One fault of the schedule and what its window counted (times in [`now_ns`]).
struct FaultWindow {
    fault: Fault,
    /// [`Fault::tolerance`].
    tolerance: (u64, u64),
    /// [`Fault::end`].
    end: u64,
    /// [`Fault::phases`]: `pre`, `during`, `post`.
    phases: [(u64, u64); 3],
    /// Broadcasts to regular subscriptions that went missing inside the window,
    /// POSTed before the fault's end and after it.
    missing_during: AtomicU64,
    missing_after_clear: AtomicU64,
    /// The POST of the last broadcast after the fault's end that a live subscriber
    /// got more than `--grace` late or not at all (0: none).
    last_late: AtomicU64,
    /// Sessions of regular clients that the server closed inside the window.
    server_closed: AtomicU64,
    /// Failed connections, subscriptions and broadcasts inside the window.
    client_errors: AtomicU64,
    first_error: Mutex<Option<String>>,
    /// Delivery latency of the regular clients in each phase.
    latency: [Histogram; 3],
    /// Taken when the fault started, when its recovery ended and at the end of
    /// `post`.
    pre: Mutex<Option<Snapshot>>,
    post: Mutex<Option<Snapshot>>,
    end_of_post: Mutex<Option<Snapshot>>,
    /// RSS (MiB) every [`RSS_STEP`] over `post`.
    post_rss: Mutex<Vec<f64>>,
    apply_error: Mutex<Option<String>>,
    /// `stop-reading`: the stalled clients and how many the server closed.
    stalled: Mutex<Option<(u64, u64)>>,
}

fn ns(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn set_once(slot: &Mutex<Option<String>>, e: String) {
    lock(slot).get_or_insert(e);
}

impl FaultWindow {
    fn new(fault: Fault, cfg: &RunConfig, start_ns: u64) -> Self {
        let at = |d: Duration| start_ns + ns(d);
        let (lo, hi) = fault.tolerance(cfg.grace, cfg.fault_settle);
        Self {
            fault,
            tolerance: (at(lo), at(hi)),
            end: at(fault.end()),
            phases: fault.phases(cfg.fault_settle).map(|(a, b)| (at(a), at(b))),
            missing_during: AtomicU64::new(0),
            missing_after_clear: AtomicU64::new(0),
            last_late: AtomicU64::new(0),
            server_closed: AtomicU64::new(0),
            client_errors: AtomicU64::new(0),
            first_error: Mutex::new(None),
            latency: [Histogram::new(), Histogram::new(), Histogram::new()],
            pre: Mutex::new(None),
            post: Mutex::new(None),
            end_of_post: Mutex::new(None),
            post_rss: Mutex::new(Vec::new()),
            apply_error: Mutex::new(None),
            stalled: Mutex::new(None),
        }
    }

    fn contains(&self, t: u64) -> bool {
        (self.tolerance.0..self.tolerance.1).contains(&t)
    }

    /// Whether a broadcast POSTed at `t` falls after the fault's end, inside the
    /// window: one that arrives late or not at all then delays the recovery.
    fn after_clear(&self, t: u64) -> bool {
        (self.end..self.tolerance.1).contains(&t)
    }

    /// A broadcast POSTed at `t` that a live subscriber got late or not at all.
    fn late(&self, t: u64) {
        if self.after_clear(t) {
            self.last_late.fetch_max(t, Ordering::Relaxed);
        }
    }

    /// The `pre`, `post` and end-of-`post` snapshots.
    fn snapshots(&self) -> [(&'static str, Option<Snapshot>); 3] {
        [("pre", &self.pre), ("post", &self.post), ("end", &self.end_of_post)].map(|(k, m)| (k, lock(m).clone()))
    }

    fn p99_ms(&self, phase: usize) -> Option<f64> {
        let snap = self.latency[phase].snapshot();
        (snap.count > 0).then(|| ms(snap.quantile(0.99)))
    }

    /// What the window measured, for [`WindowReport::failures`]; `control` is the
    /// `--rss-control` run and `first_repeat` the median RSS over `post` of the
    /// first window with the same fault.
    fn report(&self, settle: Duration, control: Option<&[(f64, f64)]>, first_repeat: Option<f64>) -> WindowReport {
        let [(_, pre), (_, post), (_, end)] = self.snapshots();
        let apply_error = lock(&self.apply_error).clone();
        let metric = |s: &Option<Snapshot>, c: &str| s.as_ref().and_then(|s| s.metric(c));
        let rss_post_median_mb = median(lock(&self.post_rss).clone());
        let (from, to) = self.fault.phases(settle)[2];
        WindowReport {
            apply_error: apply_error.or_else(|| end.is_none().then(|| "the window did not complete".to_owned())),
            counter_deltas: self
                .fault
                .counters()
                .iter()
                .map(|&c| (c, metric(&end, c).zip(metric(&pre, c)).map(|(e, p)| e - p)))
                .collect(),
            missing_during: get(&self.missing_during),
            missing_after_clear: get(&self.missing_after_clear),
            recovery: Duration::from_nanos(self.last_late.load(Ordering::Relaxed).saturating_sub(self.end)),
            rss_pre_mb: pre.as_ref().map_or(0.0, |p| mib(p.resources.rss_bytes)),
            rss_post_median_mb,
            rss_reference: control.map_or(RssReference::Pre, |c| RssReference::Control(control_rss(c, from, to))),
            rss_first_repeat_mb: first_repeat.filter(|_| control.is_some()),
            tasks: metric(&pre, "goroutines_num").zip(metric(&end, "goroutines_num")),
            server_closed: get(&self.server_closed),
            p99_pre_ms: self.p99_ms(0),
            p99_during_ms: self.p99_ms(1),
            stalled: *lock(&self.stalled),
            backend_connections: pre.and_then(|p| p.backend).zip(post.and_then(|p| p.backend)),
        }
    }
}

struct Shared {
    cfg: RunConfig,
    url: String,
    stats: Stats,
    log: PublicationLog,
    latency: Histogram,
    windows: Vec<FaultWindow>,
}

fn uniform(rng: &mut Rng, lo: Duration, hi: Duration) -> Duration {
    lo + (hi.saturating_sub(lo)).mul_f64(rng.unit())
}

impl Shared {
    /// The fault window whose tolerance span holds `t`.
    fn window_at(&self, t: u64) -> Option<&FaultWindow> {
        self.windows.iter().find(|w| w.contains(t))
    }

    /// Counts a failure of a client operation at `t`: against the fault window that
    /// holds `t`, or in `counter` (which fails the run).
    fn client_error(&self, counter: &AtomicU64, t: u64, e: String) {
        match self.window_at(t) {
            Some(w) => {
                inc(&w.client_errors);
                set_once(&w.first_error, e);
            }
            None => {
                inc(counter);
                self.stats.error(e);
            }
        }
    }

    /// Called by the connection reader for every message of `sub`.
    fn record(&self, sub: &SubState, payload: &str) {
        inc(&self.stats.messages_received);
        let mut parts = payload.split('|');
        let (stream, seq, sent) = (parts.next(), parts.next(), parts.next());
        if stream != Some(sub.stream.as_str()) {
            inc(&self.stats.messages_misrouted);
            return;
        }
        let Some(seq) = seq.and_then(|s| s.parse::<u64>().ok()) else {
            inc(&self.stats.messages_misrouted);
            return;
        };
        let now = now_ns();
        let fresh = lock(&sub.seqs).insert(seq);
        if !fresh && !sub.history {
            inc(&self.stats.messages_duplicate);
        }
        if let Some(sent) = sent.and_then(|s| s.parse::<u64>().ok())
            && fresh
            && !sub.replaying.load(Ordering::Relaxed)
        {
            let latency = Duration::from_nanos(now.saturating_sub(sent));
            self.latency.record(latency);
            for w in &self.windows {
                if let Some(i) = w.phases.iter().position(|(a, b)| (*a..*b).contains(&now)) {
                    w.latency[i].record(latency);
                }
                if latency > self.cfg.grace {
                    w.late(sent);
                }
            }
        }
    }

    /// Reconciles a subscription that ended at `end_ns`.
    fn reconcile(&self, sub: &ActiveSub, end_ns: u64) {
        let grace = u64::try_from(self.cfg.grace.as_nanos()).unwrap_or(u64::MAX);
        let lo = sub.confirmed_ns.saturating_add(grace);
        let hi = end_ns.saturating_sub(grace);
        if hi <= lo {
            return;
        }
        let expected = self.log.window(sub.stream, lo, hi);
        let got = lock(&sub.state.seqs);
        let missing: Vec<&Publication> = expected.iter().filter(|p| !got.contains(&p.seq)).collect();
        let n = expected.len() as u64;
        self.stats.deliveries_expected.fetch_add(n, Ordering::Relaxed);
        self.stats.deliveries_matched.fetch_add(n - missing.len() as u64, Ordering::Relaxed);
        for p in missing {
            // A history subscription must have everything; a regular one may lose
            // what was broadcast inside a fault window.
            match self.window_at(p.start) {
                _ if sub.state.history => inc(&self.stats.history_missing),
                Some(w) if w.after_clear(p.start) => {
                    inc(&w.missing_after_clear);
                    w.late(p.start);
                }
                Some(w) => inc(&w.missing_during),
                None => inc(&self.stats.messages_missing),
            }
        }
    }

    /// 1..=s distinct random streams.
    fn page(&self, rng: &mut Rng) -> Vec<usize> {
        let k = 1 + rng.below(self.cfg.s as u64) as usize;
        let mut picked = Vec::with_capacity(k);
        while picked.len() < k {
            let i = rng.below(self.cfg.big_s as u64) as usize;
            if !picked.contains(&i) {
                picked.push(i);
            }
        }
        picked
    }

    /// Subscribes to `streams` (all commands first, then the confirmations); each
    /// is a history subscription with probability `--history-share`.
    async fn subscribe(
        self: &Arc<Self>,
        conn: &Arc<Conn>,
        streams: &[usize],
        subs: &mut Vec<ActiveSub>,
        rng: &mut Rng,
    ) {
        let mut waiting = Vec::with_capacity(streams.len());
        for &i in streams {
            let name = stream_name(i);
            let identifier = channel_identifier(&name);
            let history = self.cfg.history_share > 0.0 && rng.unit() < self.cfg.history_share;
            let state = Arc::new(SubState {
                stream: name,
                seqs: Mutex::new(HashSet::new()),
                history,
                replaying: AtomicBool::new(false),
            });
            let flags = SubFlags::new();
            let sink = self.record_sink(Arc::clone(&state));
            if conn.register(&identifier, Route { flags: Arc::clone(&flags), sink }).is_err() {
                return; // connection lost
            }
            let cmd =
                Command { command: "subscribe".into(), identifier: Some(identifier.clone()), ..Default::default() };
            if conn.send_command(&cmd).await.is_err() {
                conn.unregister(&identifier);
                return;
            }
            waiting.push((i, identifier, flags, state, tokio::time::Instant::now() + SUBSCRIBE_TIMEOUT));
        }
        for (stream, identifier, flags, state, deadline) in waiting {
            let resolved = tokio::time::timeout_at(deadline, flags.wait_done()).await.is_ok();
            if resolved && flags.subscribed() && !flags.rejected() {
                inc(&self.stats.subscriptions_confirmed);
                if state.history {
                    inc(&self.stats.history_subscriptions);
                }
                self.stats.live_subscriptions.fetch_add(1, Ordering::Relaxed);
                let (confirmed_ns, confirmed_unix) = (now_ns(), unix_now());
                subs.push(ActiveSub { stream, identifier, state, flags, confirmed_ns, confirmed_unix });
            } else {
                conn.unregister(&identifier);
                if conn.ended_ns().is_none() {
                    let why = if flags.rejected() { "rejected" } else { "not confirmed in 5s" };
                    let e = format!("subscription to {} {why}", stream_name(stream));
                    self.client_error(&self.stats.subscription_failures, now_ns(), e);
                }
            }
        }
    }

    /// The `history` command (or, with `subscribe`, the subscription that also asks
    /// for history) of `sub`: everything since a second before its confirmation.
    fn history_command(command: &str, sub: &ActiveSub) -> String {
        format!(
            r#"{{"command":"{command}","identifier":{},"history":{{"since":{}}}}}"#,
            gojson::string(&sub.identifier),
            sub.confirmed_unix.saturating_sub(1)
        )
    }

    /// Asks for `sub`'s history on `conn`; whether the server confirmed in time.
    async fn history_on(conn: &Conn, sub: &ActiveSub) -> bool {
        sub.flags.expect_history();
        if conn.send_text(Self::history_command("history", sub)).await.is_err() {
            return false;
        }
        tokio::time::timeout(HISTORY_TIMEOUT, sub.flags.history_answer()).await.unwrap_or(false)
    }

    /// Subscribes to `sub`'s channel again on a new connection, asking for its
    /// history; whether the server confirmed both in time.
    async fn history_on_new_connection(self: &Arc<Self>, sub: &ActiveSub, sid: &str) -> bool {
        let url = format!("{}?bench_sid={sid}", self.url);
        let Ok(Ok(conn)) = tokio::time::timeout(DIAL_TIMEOUT, Conn::dial(&url)).await else { return false };
        inc(&self.stats.sessions_attempted);
        inc(&self.stats.sessions_authenticated);
        let flags = SubFlags::new();
        let sink = self.record_sink(Arc::clone(&sub.state));
        let recovered = conn.register(&sub.identifier, Route { flags: Arc::clone(&flags), sink }).is_ok()
            && conn.send_text(Self::history_command("subscribe", sub)).await.is_ok()
            && tokio::time::timeout(HISTORY_TIMEOUT, async {
                flags.wait_done().await;
                flags.history_answer().await
            })
            .await
            .unwrap_or(false);
        conn.close().await;
        recovered
    }

    /// A sink that records into `state`.
    fn record_sink(self: &Arc<Self>, state: Arc<SubState>) -> Sink {
        let me = Arc::clone(self);
        Sink::Callback(Arc::new(move |payload: &str| me.record(&state, payload)))
    }

    /// Recovers `sub`'s history like a client that tracks it: on `conn` while it is
    /// open, else on a new connection (session id `sid-h<attempt>`), every
    /// [`HISTORY_RETRY`] until confirmed or [`HISTORY_DEADLINE`].
    async fn recover_history(self: &Arc<Self>, conn: &Conn, sub: &ActiveSub, sid: &str) {
        sub.state.replaying.store(true, Ordering::Relaxed);
        let deadline = tokio::time::Instant::now() + HISTORY_DEADLINE;
        for attempt in 1.. {
            let recovered = if conn.ended_ns().is_none() {
                Self::history_on(conn, sub).await
            } else {
                self.history_on_new_connection(sub, &format!("{sid}-h{attempt}")).await
            };
            if recovered {
                inc(&self.stats.history_recoveries);
                return;
            }
            inc(&self.stats.history_retries);
            if tokio::time::Instant::now() + HISTORY_RETRY >= deadline {
                break;
            }
            tokio::time::sleep(HISTORY_RETRY).await;
        }
        inc(&self.stats.history_failures);
        self.stats.error(format!("no history for {} within {HISTORY_DEADLINE:?}", sub.state.stream));
    }

    /// Ends `sub` at `end_ns`: recovers its history (a history subscription of
    /// session `sid`), stops recording, optionally sends `unsubscribe`, and
    /// reconciles it.
    async fn end_sub(self: &Arc<Self>, conn: &Conn, sub: ActiveSub, end_ns: u64, unsubscribe: bool, sid: &str) {
        if sub.state.history {
            self.recover_history(conn, &sub, sid).await;
        }
        conn.unregister(&sub.identifier);
        if unsubscribe {
            let cmd = Command {
                command: "unsubscribe".into(),
                identifier: Some(sub.identifier.clone()),
                ..Default::default()
            };
            if conn.send_command(&cmd).await.is_ok() {
                inc(&self.stats.unsubscribes);
            }
        }
        self.reconcile(&sub, end_ns);
        self.stats.live_subscriptions.fetch_sub(1, Ordering::Relaxed);
    }

    /// One connection, from dial to disconnect.
    async fn session(self: &Arc<Self>, client: usize, n: u64, rng: &mut Rng, stop: &CancelToken) {
        let cfg = &self.cfg;
        let reject = rng.unit() < cfg.reject_auth;
        let sid = format!("soak-{client}-{n}");
        let url = format!("{}?bench_sid={sid}{}", self.url, if reject { "&bench_reject=1" } else { "" });
        inc(&self.stats.sessions_attempted);
        let conn = match tokio::time::timeout(DIAL_TIMEOUT, Conn::dial(&url)).await {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) if reject => {
                // The server forwards the app's `disconnect` (or just closes).
                if e.0.contains("unexpected message type: disconnect") || e.0.starts_with("error reading message") {
                    inc(&self.stats.auth_rejected);
                } else {
                    let e = format!("rejected connect: {e}");
                    self.client_error(&self.stats.auth_unexpected_failures, now_ns(), e);
                }
                return;
            }
            Ok(Err(e)) => {
                self.client_error(&self.stats.connect_errors, now_ns(), format!("connect: {e}"));
                return;
            }
            Err(_) => {
                self.client_error(&self.stats.connect_errors, now_ns(), "connect: no welcome in 10s".into());
                return;
            }
        };
        if reject {
            inc(&self.stats.auth_unexpected_accepts);
            conn.close().await;
            return;
        }
        inc(&self.stats.sessions_authenticated);
        self.stats.live_sessions.fetch_add(1, Ordering::Relaxed);

        let started = tokio::time::Instant::now();
        let lifetime = uniform(rng, cfg.lifetime_min, cfg.lifetime_max);
        let mut visits: Vec<Duration> =
            (0..rng.below(cfg.navigations + 1)).map(|_| lifetime.mul_f64(rng.unit())).collect();
        visits.sort();
        let mut subs = Vec::new();
        let first = self.page(rng);
        self.subscribe(&conn, &first, &mut subs, rng).await;
        let wait = |at: tokio::time::Instant| {
            let conn = Arc::clone(&conn);
            async move {
                tokio::select! {
                    () = tokio::time::sleep_until(at) => true,
                    () = conn.ended() => false,
                    () = stop.cancelled() => false,
                }
            }
        };
        let mut alive = true;
        for at in visits {
            alive = wait(started + at).await;
            if !alive {
                break;
            }
            inc(&self.stats.navigations);
            let next = self.page(rng);
            let now = now_ns();
            let (keep, leave): (Vec<ActiveSub>, Vec<ActiveSub>) =
                std::mem::take(&mut subs).into_iter().partition(|s| next.contains(&s.stream));
            for sub in leave {
                self.end_sub(&conn, sub, now, true, &sid).await;
            }
            let new: Vec<usize> = next.iter().copied().filter(|i| !keep.iter().any(|s| s.stream == *i)).collect();
            subs = keep;
            self.subscribe(&conn, &new, &mut subs, rng).await;
        }
        if alive {
            wait(started + lifetime).await;
        }
        let lost = conn.ended_ns();
        let end_ns = lost.unwrap_or_else(now_ns);
        if let Some(t) = lost {
            match self.window_at(t) {
                Some(w) => inc(&w.server_closed),
                None => {
                    inc(&self.stats.unexpected_disconnects);
                    self.stats.error("the server closed a session".into());
                }
            }
        }
        for sub in std::mem::take(&mut subs) {
            self.end_sub(&conn, sub, end_ns, false, &sid).await;
        }
        if lost.is_some() {
            conn.close().await;
        } else if rng.unit() < cfg.clean_close {
            if !conn.close_clean(CLOSE_TIMEOUT).await {
                inc(&self.stats.clean_close_timeouts);
            }
            inc(&self.stats.clean_disconnects);
        } else {
            conn.close().await;
            inc(&self.stats.abrupt_disconnects);
        }
        self.stats.live_sessions.fetch_sub(1, Ordering::Relaxed);
    }

    async fn client_loop(self: Arc<Self>, client: usize, stop: CancelToken) {
        let mut rng = Rng::new(self.cfg.seed ^ (client as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        if !stop.sleep_async(self.cfg.ramp.mul_f64(rng.unit())).await {
            return;
        }
        let mut n = 0;
        while !stop.is_cancelled() {
            n += 1;
            self.session(client, n, &mut rng, &stop).await;
            if !stop.sleep_async(uniform(&mut rng, self.cfg.pause_min, self.cfg.pause_max)).await {
                break;
            }
        }
    }

    async fn publisher(self: Arc<Self>, broadcast_url: String, stop: CancelToken) {
        let Ok(target) = net::parse_url(&broadcast_url) else { return };
        let mut poster = Poster { target, conn: None };
        let mut rng = Rng::new(self.cfg.seed ^ 0x5EED_B10A_DCA5_0001);
        let interval = Duration::from_secs_f64(1.0 / self.cfg.r);
        let mut ticks = tokio::time::interval(interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut seq = 0u64;
        loop {
            let scheduled = tokio::select! {
                () = stop.cancelled() => return,
                t = ticks.tick() => t,
            };
            inc(&self.stats.publish_ticks);
            if scheduled.elapsed() > LATE_TICK {
                inc(&self.stats.publish_late_ticks);
            }
            seq += 1;
            let stream = rng.below(self.cfg.big_s as u64) as usize;
            let name = stream_name(stream);
            let start = now_ns();
            if poster.post(broadcast_body(&name, &format!("{name}|{seq}|{start}"))).await {
                self.log.push(stream, Publication { seq, start, end: now_ns() });
                inc(&self.stats.publications_ok);
            } else {
                self.client_error(&self.stats.publications_failed, start, format!("broadcast {seq} failed"));
            }
        }
    }
}

/// One keep-alive HTTP/1.1 connection to the broadcast endpoint.
struct Poster {
    target: Target,
    conn: Option<SendRequest<Full<Bytes>>>,
}

impl Poster {
    /// POSTs `body`; whether the server answered 2xx within [`POST_TIMEOUT`].
    async fn post(&mut self, body: String) -> bool {
        let ok = matches!(tokio::time::timeout(POST_TIMEOUT, self.try_post(body)).await, Ok(Ok(true)));
        if !ok {
            self.conn = None;
        }
        ok
    }

    async fn try_post(&mut self, body: String) -> Result<bool, String> {
        let reusable = match self.conn.as_mut() {
            Some(c) => !c.is_closed() && c.ready().await.is_ok(),
            None => false,
        };
        if !reusable {
            let stream = net::connect_tcp(&self.target).await.map_err(|e| e.to_string())?;
            let (sender, conn) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|e| e.to_string())?;
            rt().spawn(async move {
                let _ = conn.await;
            });
            self.conn = Some(sender);
        }
        let sender = self.conn.as_mut().ok_or("no connection")?;
        let req = http::Request::post(self.target.path.as_str())
            .header(http::header::HOST, format!("{}:{}", self.target.host, self.target.port))
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body)))
            .map_err(|e| e.to_string())?;
        let resp = sender.send_request(req).await.map_err(|e| e.to_string())?;
        let status = resp.status();
        resp.into_body().collect().await.map_err(|e| e.to_string())?;
        Ok(status.is_success())
    }
}

// ------------------------------------------------------------------ faults

/// Clients that stopped reading, and the task that feeds their stream.
struct Stall {
    clients: Vec<net::Ws>,
    feeding: CancelToken,
    feeder: tokio::task::JoinHandle<()>,
}

impl Shared {
    /// Opens `n` clients subscribed to [`STALL_STREAM`] with a small receive buffer,
    /// their starts spread over `ramp`; they read nothing after the confirmation.
    /// Returns those that subscribed, and the first error.
    async fn open_stalled(&self, n: usize, port: u16, ramp: Duration) -> (Vec<net::Ws>, Option<String>) {
        let identifier = channel_identifier(STALL_STREAM);
        let tasks: Vec<_> = (0..n)
            .map(|i| {
                let (url, identifier) = (format!("{}?bench_sid=soak-stall-{i}", self.url), identifier.clone());
                let delay = ramp.mul_f64(i as f64 / n as f64);
                rt().spawn(async move {
                    tokio::time::sleep(delay).await;
                    let (stream, _) =
                        super::slow::tcp(port, STALL_RCVBUF).await.map_err(|e| format!("connect: {e}"))?;
                    tokio::time::timeout(DIAL_TIMEOUT, super::slow::subscribe_ws(stream, &url, &identifier))
                        .await
                        .map_err(|_| "no subscription in 10s".to_owned())?
                })
            })
            .collect();
        let (mut opened, mut error) = (Vec::with_capacity(n), None);
        for t in tasks {
            match t.await.map_err(|e| e.to_string()).and_then(|r| r) {
                Ok(ws) => opened.push(ws),
                Err(e) => {
                    error.get_or_insert(e);
                }
            }
        }
        (opened, error)
    }

    /// Broadcasts [`STALL_PAYLOAD`]-byte messages to [`STALL_STREAM`] at
    /// [`STALL_RATE`] until `stop`.
    async fn feed_stall(broadcast_url: String, stop: CancelToken) {
        let Ok(target) = net::parse_url(&broadcast_url) else { return };
        let mut poster = Poster { target, conn: None };
        let mut ticks = tokio::time::interval(Duration::from_secs_f64(1.0 / STALL_RATE));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        for seq in 0u64.. {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = ticks.tick() => {}
            }
            poster.post(broadcast_body(STALL_STREAM, &super::slow::filler(seq, STALL_PAYLOAD))).await;
        }
    }
}

/// Whether the server closed a client that stopped reading: what it holds is read
/// until the connection ends (closed) or nothing comes for 2 s (open).
async fn closed_by_server(mut ws: net::Ws) -> bool {
    use futures_util::StreamExt;
    let drain = async {
        loop {
            match tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
                Err(_) => return false,
                Ok(None | Some(Err(_)) | Some(Ok(tungstenite::Message::Close(_)))) => return true,
                Ok(Some(Ok(_))) => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drain).await.unwrap_or(false)
}

/// What the faults act on.
struct FaultTargets {
    server: Arc<Server>,
    rpc: Arc<RpcServer>,
    proxy: Option<FaultProxy>,
    shared: Arc<Shared>,
}

impl FaultTargets {
    fn proxy(&self) -> Result<&FaultProxy, String> {
        self.proxy.as_ref().ok_or_else(|| "the backend is not behind the fault proxy".to_owned())
    }

    /// Runs window `i` on the load's clock (`start`): at the fault's start takes the
    /// `pre` snapshot and applies the fault, at its end clears it, when its recovery
    /// ended takes the `post` snapshot, then samples the RSS every [`RSS_STEP`] over
    /// `post` and takes the last snapshot at its end. Returns early on `stop`,
    /// clearing an applied fault first.
    fn run(&self, i: usize, start: Instant, stop: &CancelToken) {
        let w = &self.shared.windows[i];
        let until = |d: Duration| stop.sleep((start + d).saturating_duration_since(Instant::now()));
        let snapshot = || Snapshot::take(&self.server, self.proxy.as_ref());
        if !until(w.fault.at) {
            return;
        }
        *lock(&w.pre) = Some(snapshot());
        let stall = self.apply(&w.fault).unwrap_or_else(|e| {
            set_once(&w.apply_error, e);
            None
        });
        let in_time = until(w.fault.end());
        self.clear(w, stall);
        let [_, _, (mut at, measured)] = w.fault.phases(self.shared.cfg.fault_settle);
        if !(in_time && until(at)) {
            return;
        }
        let sample_rss = || {
            if let Ok(r) = self.server.resources() {
                lock(&w.post_rss).push(mib(r.rss_bytes));
            }
        };
        *lock(&w.post) = Some(snapshot());
        sample_rss();
        while at < measured {
            at = (at + RSS_STEP).min(measured);
            if !until(at) {
                return;
            }
            sample_rss();
        }
        *lock(&w.end_of_post) = Some(snapshot());
    }

    fn apply(&self, f: &Fault) -> Result<Option<Stall>, String> {
        match f.kind {
            FaultKind::Freeze(_) => self.proxy()?.freeze(),
            FaultKind::Sever(_) => {
                let proxy = self.proxy()?;
                proxy.refuse_new(!f.length.is_zero());
                proxy.sever();
            }
            FaultKind::RedisFailover => {
                let b = self.shared.cfg.backend.as_ref().ok_or("no --backend-url")?;
                let cmd = ["SENTINEL", "FAILOVER", b.master_set()];
                let reply = block_on(crate::faults::redis_command(b.socket_addr()?, &cmd))?;
                if !reply.starts_with('+') {
                    return Err(format!("SENTINEL FAILOVER: {reply}"));
                }
            }
            FaultKind::RpcDown => self.rpc.set_down(true),
            FaultKind::Rpc5xx(share) => self.rpc.set_error_share(share),
            FaultKind::StopReading(share) => {
                let n = ((share * self.shared.cfg.c as f64).ceil() as usize).max(1);
                let ramp = (f.length / 4).min(self.shared.cfg.ramp);
                let (clients, error) = block_on(self.shared.open_stalled(n, self.server.port(), ramp));
                if clients.len() < n {
                    return Err(format!(
                        "{} of {n} clients that stop reading subscribed: {}",
                        clients.len(),
                        error.unwrap_or_default()
                    ));
                }
                let feeding = CancelToken::new();
                let feeder = rt().spawn(Shared::feed_stall(self.server.broadcast_url(), feeding.clone()));
                return Ok(Some(Stall { clients, feeding, feeder }));
            }
        }
        Ok(None)
    }

    fn clear(&self, w: &FaultWindow, stall: Option<Stall>) {
        match w.fault.kind {
            FaultKind::Freeze(_) => self.proxy.iter().for_each(FaultProxy::thaw),
            FaultKind::Sever(_) => self.proxy.iter().for_each(|p| p.refuse_new(false)),
            FaultKind::RedisFailover => {}
            FaultKind::RpcDown => self.rpc.set_down(false),
            FaultKind::Rpc5xx(_) => self.rpc.set_error_share(0.0),
            FaultKind::StopReading(_) => {
                let Some(Stall { clients, feeding, feeder }) = stall else { return };
                feeding.cancel();
                let total = clients.len() as u64;
                let closed = block_on(async move {
                    let _ = feeder.await;
                    let checks: Vec<_> = clients.into_iter().map(|ws| rt().spawn(closed_by_server(ws))).collect();
                    let mut closed = 0;
                    for c in checks {
                        closed += u64::from(c.await.unwrap_or(false));
                    }
                    closed
                });
                *lock(&w.stalled) = Some((total, closed));
            }
        }
    }
}

// ------------------------------------------------------------------ sampling

/// One sample of the server and the harness.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Sample {
    /// Since the load started.
    pub elapsed: Duration,
    /// `baseline` (before the first client), `warmup`, `load`, `end` (the clients
    /// stop) or `residual` (after the drain and settle).
    pub phase: &'static str,
    pub server: ProcessResources,
    /// Server gauges, when its metrics endpoint reports them.
    pub sessions: Option<f64>,
    pub streams: Option<f64>,
    pub disconnect_queue: Option<f64>,
    pub goroutines: Option<f64>,
    pub mem_sys_bytes: Option<f64>,
    pub harness_sessions: i64,
    pub harness_subscriptions: i64,
    pub publications: u64,
}

impl Sample {
    fn rss_mb(&self) -> f64 {
        mib(self.server.rss_bytes)
    }

    fn csv_header() -> &'static str {
        "elapsed_s,phase,rss_mb,threads,fds,sockets,server_sessions,server_streams,disconnect_queue,\
         goroutines,mem_sys_mb,harness_sessions,harness_subscriptions,publications"
    }

    fn csv_row(&self) -> String {
        let opt = |v: Option<f64>| v.map_or(String::new(), |v| format!("{v:.0}"));
        format!(
            "{:.1},{},{:.1},{},{},{},{},{},{},{},{},{},{},{}",
            self.elapsed.as_secs_f64(),
            self.phase,
            self.rss_mb(),
            self.server.threads,
            self.server.open_fds,
            self.server.sockets,
            opt(self.sessions),
            opt(self.streams),
            opt(self.disconnect_queue),
            opt(self.goroutines),
            self.mem_sys_bytes.map_or(String::new(), |v| format!("{:.1}", v / (1u64 << 20) as f64)),
            self.harness_sessions,
            self.harness_subscriptions,
            self.publications
        )
    }
}

struct Sampler {
    server: Arc<Server>,
    shared: Arc<Shared>,
    start: Instant,
    samples: Mutex<Vec<Sample>>,
    csv: Mutex<Option<BufWriter<File>>>,
}

impl Sampler {
    fn take(&self, phase: &'static str) -> Sample {
        let m = self.server.metrics().ok();
        let gauge = |name: &str| m.as_ref().and_then(|m| m.value(name));
        let st = &self.shared.stats;
        let s = Sample {
            elapsed: self.start.elapsed(),
            phase,
            server: self.server.resources().unwrap_or_default(),
            sessions: gauge("clients_num"),
            streams: gauge("broadcast_streams_num"),
            disconnect_queue: gauge("disconnect_queue_size"),
            goroutines: gauge("goroutines_num"),
            mem_sys_bytes: gauge("mem_sys_bytes"),
            harness_sessions: st.live_sessions.load(Ordering::Relaxed),
            harness_subscriptions: st.live_subscriptions.load(Ordering::Relaxed),
            publications: get(&st.publications_ok),
        };
        if let Some(w) = lock(&self.csv).as_mut() {
            let _ = writeln!(w, "{}", s.csv_row());
            let _ = w.flush();
        }
        lock(&self.samples).push(s.clone());
        s
    }

    /// Samples every `interval` after the start (the baseline is the sample at 0),
    /// before `duration` and until `stop`; the caller takes the `end` sample.
    fn spawn(self: &Arc<Self>, cfg: &RunConfig, stop: CancelToken) -> JoinHandle<()> {
        let me = Arc::clone(self);
        let (interval, warmup, duration) = (cfg.sample_interval, cfg.warmup, cfg.duration);
        std::thread::Builder::new()
            .name("soak-sampler".into())
            .spawn(move || {
                let mut k: u32 = 1;
                while interval * k < duration {
                    let at = me.start + interval * k;
                    if !stop.sleep(at.saturating_duration_since(Instant::now())) {
                        return;
                    }
                    me.take(if interval * k < warmup { "warmup" } else { "load" });
                    k += 1;
                }
            })
            .expect("spawning the sampler")
    }

    fn all(&self) -> Vec<Sample> {
        lock(&self.samples).clone()
    }
}

/// Least-squares slope of `(hours, MB)` points, in MB per hour; `None` for fewer
/// than two distinct times.
pub fn slope_per_hour(points: &[(f64, f64)]) -> Option<f64> {
    if points.len() < 2 {
        return None;
    }
    let n = points.len() as f64;
    let mx = points.iter().map(|p| p.0).sum::<f64>() / n;
    let my = points.iter().map(|p| p.1).sum::<f64>() / n;
    let sxx: f64 = points.iter().map(|p| (p.0 - mx).powi(2)).sum();
    let sxy: f64 = points.iter().map(|p| (p.0 - mx) * (p.1 - my)).sum();
    (sxx > 0.0).then(|| sxy / sxx)
}

// ------------------------------------------------------------------ run

/// Waits until the sessions the clients closed are all gone from the server: RPC
/// Disconnect calls done (one per authenticated session, or no new ones for
/// [`DRAIN_QUIET`]) and, with metrics, the `clients_num` and `disconnect_queue_size`
/// gauges at 0 in a read taken at least one stats refresh after the clients stopped.
fn wait_drained(server: &Server, rpc: &RpcServer, authenticated: u64, stopped: Instant, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    let (mut last_started, mut last_progress) = (-1, Instant::now());
    loop {
        let d = rpc.stats(RpcMethod::Disconnect);
        if d.started != last_started {
            (last_started, last_progress) = (d.started, Instant::now());
        }
        let calls_done = d.in_flight == 0
            && (u64::try_from(d.completed).unwrap_or(0) >= authenticated || last_progress.elapsed() >= DRAIN_QUIET);
        let fresh = stopped.elapsed() >= STATS_REFRESH + Duration::from_millis(250);
        let gauges_zero = !server.has_metrics()
            || server.metrics().is_ok_and(|m| {
                m.value("clients_num").unwrap_or(0.0) == 0.0 && m.value("disconnect_queue_size").unwrap_or(0.0) == 0.0
            });
        if calls_done && fresh && gauges_zero {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Waits for the fault threads. Every window has been measured by the end of the
/// load, the last one possibly at that very moment, so they are cut short
/// (`stop`) only when the run is (`cut_short`).
fn finish_windows(stop: &CancelToken, threads: Vec<JoinHandle<()>>, cut_short: bool) {
    if cut_short {
        stop.cancel();
    }
    for t in threads {
        let _ = t.join();
    }
}

pub fn run_with_config(interrupt: &CancelToken, cfg: RunConfig, stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    let start = Instant::now();
    let ui = Ui::new(cfg.non_interactive, start);
    let Some(sut) = super::resolve_sut(cfg.sut.clone(), None) else {
        let _ = writeln!(stderr, "error: no server binary: pass --sut or set ${}", super::SUT_ENV);
        return super::EXIT_USAGE;
    };
    let csv = match &cfg.samples_out {
        Some(path) => match File::create(path) {
            Ok(f) => {
                let mut w = BufWriter::new(f);
                let _ = writeln!(w, "{}", Sample::csv_header());
                Some(w)
            }
            Err(e) => {
                let _ = writeln!(stderr, "error: --samples-out {}: {e}", path.display());
                return super::EXIT_USAGE;
            }
        },
        None => None,
    };

    let proxy = match cfg.backend.as_ref().filter(|b| b.proxied()) {
        Some(b) => match b.socket_addr().and_then(|a| FaultProxy::start(a).map_err(|e| e.to_string())) {
            Ok(p) => Some(p),
            Err(e) => {
                let _ = writeln!(stderr, "error: --backend-url: {e}");
                return super::EXIT_USAGE;
            }
        },
        None => None,
    };
    let mut extra_args =
        cfg.backend.as_ref().map_or_else(Vec::new, |b| b.server_args(proxy.as_ref().map(FaultProxy::addr)));
    extra_args.extend(cfg.server_args.iter().cloned());

    let rpc = Arc::new(RpcServer::new(RpcServerConfig {
        latency: cfg.rpc_latency,
        jitter: cfg.rpc_jitter,
        ..Default::default()
    }));
    ui.log(stderr, &format!("starting server {}...", sut.display()));
    let server = match Server::build(ServerConfig {
        log: cfg.server_log.clone().map_or(ServerLog::Discard, ServerLog::File),
        rpc_host: Some(rpc.url()),
        tuning: ServerTuning { stats_refresh_interval: Some(STATS_REFRESH.as_secs() as u32), ..Default::default() },
        extra_args,
        ..ServerConfig::new(&sut)
    }) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            let _ = writeln!(stdout, "server build failed: {e}");
            rpc.close();
            return 1;
        }
    };
    ui.log(stderr, &format!("server ready at {} (pid {})", server.websocket_url(), server.pid()));
    interrupt.sleep(Duration::from_secs(1));

    let horizon_ns = ns(cfg.lifetime_max * 2 + HISTORY_DEADLINE + Duration::from_secs(600));
    let (load_start, load_start_ns) = (Instant::now(), now_ns());
    let shared = Arc::new(Shared {
        url: server.websocket_url(),
        stats: Stats::default(),
        log: PublicationLog { streams: (0..cfg.big_s).map(|_| Mutex::new(VecDeque::new())).collect(), horizon_ns },
        latency: Histogram::new(),
        windows: cfg.faults.iter().map(|f| FaultWindow::new(*f, &cfg, load_start_ns)).collect(),
        cfg: cfg.clone(),
    });
    let sampler = Arc::new(Sampler {
        server: Arc::clone(&server),
        shared: Arc::clone(&shared),
        start: load_start,
        samples: Mutex::new(Vec::new()),
        csv: Mutex::new(csv),
    });
    let baseline = sampler.take("baseline");
    let backend_baseline = proxy.as_ref().map(FaultProxy::open);

    let generator = GeneratorMonitor::start();
    let load_stop = CancelToken::new();
    let sampler_stop = CancelToken::new();
    let sampler_thread = sampler.spawn(&cfg, sampler_stop.clone());
    let mut tasks = Vec::with_capacity(cfg.c + 1);
    if cfg.r > 0.0 {
        tasks.push(rt().spawn(Arc::clone(&shared).publisher(server.broadcast_url(), load_stop.clone())));
    }
    for i in 0..cfg.c {
        tasks.push(rt().spawn(Arc::clone(&shared).client_loop(i, load_stop.clone())));
    }
    ui.log(
        stderr,
        &format!("load: {} clients, {} streams, {} msg/s for {}", cfg.c, cfg.big_s, cfg.r, go_duration(cfg.duration)),
    );
    let targets = Arc::new(FaultTargets {
        server: Arc::clone(&server),
        rpc: Arc::clone(&rpc),
        proxy,
        shared: Arc::clone(&shared),
    });
    let fault_stop = CancelToken::new();
    let fault_threads: Vec<JoinHandle<()>> = (0..cfg.faults.len())
        .map(|i| {
            let (targets, stop) = (Arc::clone(&targets), fault_stop.clone());
            ui.log(stderr, &format!("fault {}: {}", i + 1, cfg.faults[i].label()));
            std::thread::Builder::new()
                .name(format!("soak-fault-{}", i + 1))
                .spawn(move || targets.run(i, load_start, &stop))
                .expect("spawning a fault thread")
        })
        .collect();

    // The load window, with a progress line every sample interval.
    let load_end = sampler.start + cfg.duration;
    let mut server_died = false;
    while !interrupt.is_cancelled() && Instant::now() < load_end {
        let step = load_end.saturating_duration_since(Instant::now()).min(Duration::from_secs(1));
        interrupt.sleep(step);
        if server.has_exited() {
            server_died = true;
            break;
        }
    }
    let interrupted = interrupt.is_cancelled();
    finish_windows(&fault_stop, fault_threads, interrupted || server_died);
    sampler_stop.cancel();
    let _ = sampler_thread.join();
    let end_sample = sampler.take("end");
    ui.log(stderr, "load done: stopping clients...");
    load_stop.cancel();
    let unfinished = block_on(async move {
        let deadline = tokio::time::Instant::now() + CLIENT_STOP_TIMEOUT;
        let mut unfinished = 0;
        for mut t in tasks {
            if tokio::time::timeout_at(deadline, &mut t).await.is_err() {
                t.abort();
                unfinished += 1;
            }
        }
        unfinished
    });
    if unfinished > 0 {
        shared.stats.clients_unfinished.store(unfinished, Ordering::Relaxed);
        shared.stats.error(format!("{unfinished} client tasks still running {CLIENT_STOP_TIMEOUT:?} after the load"));
    }
    let stopped = Instant::now();
    let generator = generator.finish();

    let authenticated = get(&shared.stats.sessions_authenticated);
    let drained = !server_died && wait_drained(&server, &rpc, authenticated, stopped, cfg.drain_timeout);
    let drain_seconds = stopped.elapsed().as_secs_f64();
    ui.log(stderr, &format!("drain {} after {drain_seconds:.1}s", if drained { "complete" } else { "incomplete" }));
    if !interrupted && !server_died {
        ui.log(stderr, &format!("settling {}...", go_duration(cfg.settle)));
        interrupt.sleep(cfg.settle);
    }
    let residual = sampler.take("residual");
    let backend_residual = targets.proxy.as_ref().map(FaultProxy::open);
    // Before counting panics: the server's output is complete once it has stopped.
    // Judged by how it ended, not by the result.
    let _ = server.shutdown();
    let (gone, shutdown_error) = shutdown_outcome(server.exit());
    // Also after the load window: gone during the drain or the settle.
    let server_died = server_died || gone;
    let panics = server.panics()
        + cfg
            .server_log
            .as_ref()
            .and_then(|p| std::fs::read(p).ok())
            .map_or(0, |log| crate::server::count_panics(&log));

    let samples = sampler.all();
    let summary = Summary::build(
        &cfg,
        &shared,
        &rpc,
        &samples,
        Measured {
            baseline,
            end: end_sample,
            residual,
            drained,
            drain_seconds,
            server_died,
            // Read again: a signal during the drain or the settle counts too.
            interrupted: interrupt.is_cancelled(),
            panics,
            shutdown_error,
            backend_connections: backend_baseline.zip(backend_residual),
        },
        generator,
    );
    let _ = stdout.write_all(summary.text.as_bytes());

    rpc.close();
    drop(targets);
    summary.verdict.exit_code()
}

/// Whether the server was gone before the shutdown (also just before it), and
/// otherwise why its shutdown was not clean: killed after the grace period, or
/// ended after SIGTERM with a status other than 0 (cabby exits 0 when its
/// shutdown completes, 1 when a shutdown step panicked).
fn shutdown_outcome(exit: Option<ServerExit>) -> (bool, Option<String>) {
    match exit {
        Some(ServerExit::ExitedEarly(_)) => (true, None),
        Some(ServerExit::Stopped(status)) if !status.success() => {
            (false, Some(format!("it ended with {status} after SIGTERM")))
        }
        Some(ServerExit::Killed(_)) => {
            (false, Some("it did not stop within the grace period after SIGTERM and was killed".into()))
        }
        Some(ServerExit::Stopped(_)) | None => (false, None),
    }
}

struct Measured {
    baseline: Sample,
    end: Sample,
    residual: Sample,
    drained: bool,
    drain_seconds: f64,
    server_died: bool,
    interrupted: bool,
    /// Panic messages in the server's output.
    panics: u64,
    /// Why the server did not shut down cleanly after the residual sample.
    shutdown_error: Option<String>,
    /// Connections to the backend through the fault proxy at the baseline and the
    /// residual samples.
    backend_connections: Option<(u64, u64)>,
}

/// The key=value summary and whether the run failed.
struct Summary {
    text: String,
    verdict: Verdict,
}

/// The run's one result: its exit status and, with faults, `fault_result` and
/// `fault_summary`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Pass,
    Fail,
    /// Stopped before it completed: not completed, whatever was measured.
    Interrupted,
}

impl Verdict {
    /// The verdict on `failures`, which then also name an interruption.
    fn judge(interrupted: bool, mut failures: Vec<String>) -> (Self, Vec<String>) {
        if interrupted {
            failures.push("the run was interrupted before it completed".into());
        }
        let verdict = match (interrupted, failures.is_empty()) {
            (true, _) => Verdict::Interrupted,
            (false, true) => Verdict::Pass,
            (false, false) => Verdict::Fail,
        };
        (verdict, failures)
    }

    /// `fault_result`; `fault_summary` starts with it in capitals.
    fn result(self) -> &'static str {
        match self {
            Verdict::Pass => "pass",
            Verdict::Fail => "fail",
            Verdict::Interrupted => "interrupted",
        }
    }

    fn exit_code(self) -> i32 {
        match self {
            Verdict::Pass => 0,
            Verdict::Fail => 1,
            Verdict::Interrupted => super::EXIT_INTERRUPTED,
        }
    }
}

impl Summary {
    fn build(
        cfg: &RunConfig,
        shared: &Shared,
        rpc: &RpcServer,
        samples: &[Sample],
        m: Measured,
        generator: GeneratorReport,
    ) -> Summary {
        let st = &shared.stats;
        let mut out = String::new();
        let mut kv = |k: &str, v: String| out.push_str(&format!("{k}={v}\n"));
        let in_load: Vec<&Sample> = samples.iter().filter(|s| !matches!(s.phase, "baseline" | "residual")).collect();
        let post_warmup: Vec<&Sample> = in_load.iter().copied().filter(|s| s.elapsed >= cfg.warmup).collect();
        let points: Vec<(f64, f64)> =
            post_warmup.iter().map(|s| (s.elapsed.as_secs_f64() / 3600.0, s.rss_mb())).collect();
        let slope = slope_per_hour(&points);
        let max_of = |f: &dyn Fn(&Sample) -> u64| in_load.iter().map(|s| f(s)).max().unwrap_or(0);

        kv("duration_seconds", format!("{:.0}", cfg.duration.as_secs_f64()));
        kv("warmup_seconds", format!("{:.0}", cfg.warmup.as_secs_f64()));
        kv("sample_interval_seconds", format!("{:.0}", cfg.sample_interval.as_secs_f64()));
        kv("clients", cfg.c.to_string());
        kv("streams", cfg.big_s.to_string());
        kv("publish_rate", format!("{}", cfg.r));
        kv("samples", in_load.len().to_string());
        kv("samples_post_warmup", post_warmup.len().to_string());
        kv("baseline_rss_mb", format!("{:.1}", m.baseline.rss_mb()));
        kv("baseline_threads", m.baseline.server.threads.to_string());
        kv("baseline_fds", m.baseline.server.open_fds.to_string());
        kv("baseline_sockets", m.baseline.server.sockets.to_string());
        if let Some(v) = m.baseline.goroutines {
            kv("baseline_goroutines", format!("{v:.0}"));
        }
        kv("rss_start_mb", post_warmup.first().map_or("nan".into(), |s| format!("{:.1}", s.rss_mb())));
        kv("rss_end_mb", format!("{:.1}", m.end.rss_mb()));
        kv("rss_max_mb", format!("{:.1}", mib(max_of(&|s| s.server.rss_bytes))));
        kv("rss_slope_mb_per_hour", slope.map_or("nan".into(), |v| format!("{v:.3}")));
        kv("threads_max", max_of(&|s| s.server.threads).to_string());
        kv("fds_max", max_of(&|s| s.server.open_fds).to_string());
        kv("sockets_max", max_of(&|s| s.server.sockets).to_string());
        if let Some(v) = in_load.iter().filter_map(|s| s.sessions).reduce(f64::max) {
            kv("server_sessions_max", format!("{v:.0}"));
        }
        kv("residual_rss_mb", format!("{:.1}", m.residual.rss_mb()));
        kv("residual_threads", m.residual.server.threads.to_string());
        kv("residual_fds", m.residual.server.open_fds.to_string());
        kv("residual_sockets", m.residual.server.sockets.to_string());
        if let Some(v) = m.residual.sessions {
            kv("residual_server_sessions", format!("{v:.0}"));
        }
        if let Some(v) = m.residual.goroutines {
            kv("residual_goroutines", format!("{v:.0}"));
        }
        let back = crate::resources::Residual { baseline: m.baseline.server, after: m.residual.server }
            .returned_to_baseline(2);
        kv("residual_returned_to_baseline", back.to_string());
        kv("drained", m.drained.to_string());
        kv("drain_seconds", format!("{:.1}", m.drain_seconds));

        for (k, c, _) in st.counters() {
            kv(k, get(c).to_string());
        }
        for (k, method) in [
            ("rpc_connect_calls", RpcMethod::Connect),
            ("rpc_command_calls", RpcMethod::Command),
            ("rpc_disconnect_calls", RpcMethod::Disconnect),
        ] {
            kv(k, rpc.stats(method).completed.to_string());
        }
        let lat: HistogramSnapshot = shared.latency.snapshot();
        kv("latency_count", lat.count.to_string());
        for (q, label) in [(0.5, "p50"), (0.99, "p99")] {
            kv(&format!("latency_{label}_ms"), format!("{:.2}", ms(lat.quantile(q))));
        }
        kv("latency_max_ms", format!("{:.2}", ms(lat.max)));
        if let Some(e) = lock(&st.first_error).as_ref() {
            kv("first_error", e.replace('\n', " "));
        }
        if in_load.len() <= MAX_INLINE_SAMPLES {
            let series = |f: &dyn Fn(&Sample) -> String| in_load.iter().map(|s| f(s)).collect::<Vec<_>>().join(",");
            kv("series_elapsed_s", series(&|s| format!("{:.0}", s.elapsed.as_secs_f64())));
            kv("series_rss_mb", series(&|s| format!("{:.1}", s.rss_mb())));
            kv("series_threads", series(&|s| s.server.threads.to_string()));
            kv("series_sockets", series(&|s| s.server.sockets.to_string()));
            kv("series_sessions", series(&|s| s.harness_sessions.to_string()));
        }
        kv("server_died", m.server_died.to_string());
        kv("server_panics", m.panics.to_string());
        kv("interrupted", m.interrupted.to_string());
        let ticks = get(&st.publish_ticks);
        let saturated = generator.starved() || get(&st.publish_late_ticks) * 100 > ticks;
        generator.write(&mut out, saturated);
        // One verdict for the exit status and, with faults, `fault_result` and
        // `fault_summary`.
        let mut run_failures = st.failures(cfg.r > 0.0);
        for (failed, why) in [
            (m.server_died, "the server died".to_owned()),
            (!m.drained, "the disconnect queue did not drain".to_owned()),
            (m.panics > 0, format!("{} server panics", m.panics)),
        ] {
            if failed {
                run_failures.push(why);
            }
        }
        if let Some(e) = &m.shutdown_error {
            run_failures.push(format!("the server did not shut down cleanly: {e}"));
        }
        let verdict = if shared.windows.is_empty() {
            Verdict::judge(m.interrupted, run_failures).0
        } else {
            write_faults(&mut out, shared, &m, run_failures)
        };
        Summary { text: out, verdict }
    }
}

/// The `fault_<n>_*` lines of every window, then `fault_result` and
/// `fault_summary`, which also count `run_failures` (what fails the run outside
/// the windows) and an interruption: the run's one verdict.
fn write_faults(out: &mut String, shared: &Shared, m: &Measured, run_failures: Vec<String>) -> Verdict {
    let cfg = &shared.cfg;
    let mut kv = |k: &str, v: String| out.push_str(&format!("{k}={v}\n"));
    let opt = |v: Option<f64>| v.map_or_else(|| "nan".to_owned(), |v| format!("{v:.2}"));
    let mut failures = run_failures;
    let mut digest = Vec::new();
    // The median RSS over `post` of the first window of each fault.
    let mut first_of_kind: Vec<(String, Option<f64>)> = Vec::new();
    for (i, w) in shared.windows.iter().enumerate() {
        let n = format!("fault_{}", i + 1);
        let label = w.fault.label();
        let kind = w.fault.kind_label();
        let first_repeat = first_of_kind.iter().find(|(k, _)| *k == kind).and_then(|(_, rss)| *rss);
        let r = w.report(cfg.fault_settle, cfg.rss_control.as_deref(), first_repeat);
        if first_of_kind.iter().all(|(k, _)| *k != kind) {
            first_of_kind.push((kind, r.rss_post_median_mb));
        }
        kv(&n, label.clone());
        kv(&format!("{n}_missing_during"), r.missing_during.to_string());
        kv(&format!("{n}_missing_after_clear"), r.missing_after_clear.to_string());
        kv(&format!("{n}_recovery_ms"), r.recovery.as_millis().to_string());
        kv(&format!("{n}_server_closed"), get(&w.server_closed).to_string());
        kv(&format!("{n}_client_errors"), get(&w.client_errors).to_string());
        if let Some(e) = lock(&w.first_error).as_ref() {
            kv(&format!("{n}_first_error"), e.replace('\n', " "));
        }
        for (c, d) in &r.counter_deltas {
            kv(&format!("{n}_delta_{c}"), d.map_or_else(|| "unknown".to_owned(), |d| format!("{d:.0}")));
        }
        for (phase, snap) in w.snapshots() {
            let Some(snap) = snap else { continue };
            kv(&format!("{n}_{phase}_rss_mb"), format!("{:.1}", mib(snap.resources.rss_bytes)));
            kv(&format!("{n}_{phase}_threads"), snap.resources.threads.to_string());
            kv(&format!("{n}_{phase}_fds"), snap.resources.open_fds.to_string());
            kv(&format!("{n}_{phase}_tasks"), opt(snap.metric("goroutines_num")));
            if let Some(b) = snap.backend {
                kv(&format!("{n}_{phase}_backend_connections"), b.to_string());
            }
        }
        kv(&format!("{n}_rss_post_median_mb"), opt(r.rss_post_median_mb));
        match r.rss_reference {
            RssReference::Pre => kv(&format!("{n}_rss_reference"), "pre".to_owned()),
            RssReference::Control(c) => {
                kv(&format!("{n}_rss_reference"), "control".to_owned());
                kv(&format!("{n}_rss_control_mb"), opt(c));
            }
        }
        for (phase, k) in ["pre", "during", "post"].iter().enumerate() {
            kv(&format!("{n}_p99_{k}_ms"), opt(w.p99_ms(phase)));
        }
        if let Some((total, closed)) = r.stalled {
            kv(&format!("{n}_stalled_clients"), total.to_string());
            kv(&format!("{n}_stalled_closed_by_server"), closed.to_string());
        }
        let window_failures = r.failures(&w.fault, &cfg.criteria);
        kv(&format!("{n}_result"), if window_failures.is_empty() { "pass" } else { "fail" }.to_owned());
        if !window_failures.is_empty() {
            kv(&format!("{n}_failures"), window_failures.join("; "));
        }
        let moved: Vec<String> = r
            .counter_deltas
            .iter()
            .filter_map(|(c, d)| d.filter(|d| *d > 0.0).map(|d| format!("{c}+{d:.0}")))
            .collect();
        digest.push(format!(
            "{label} {} (missing {}+{}, recovery {} ms, closed {}, errors {}, {}, rss {:.1}->{} MiB, p99 {}/{}/{} ms)",
            if window_failures.is_empty() { "pass" } else { "FAIL" },
            r.missing_during,
            r.missing_after_clear,
            r.recovery.as_millis(),
            get(&w.server_closed),
            get(&w.client_errors),
            if moved.is_empty() { "no counter moved".to_owned() } else { moved.join(" ") },
            r.rss_pre_mb,
            opt(r.rss_post_median_mb),
            opt(w.p99_ms(0)),
            opt(w.p99_ms(1)),
            opt(w.p99_ms(2)),
        ));
        failures.extend(window_failures.into_iter().map(|f| format!("{label}: {f}")));
    }
    // A backend pool that grew under load is judged per window (connections when
    // a fault started and after its recovery), not against the idle baseline; the
    // residual may keep what the pool held when the first fault started, plus
    // BACKEND_SLACK.
    let (b, a) = (m.baseline.server, m.residual.server);
    if cfg.backend.as_ref().is_some_and(|u| !u.proxied()) {
        kv("backend_proxy", "none (redis+sentinel is reached directly: backend connections are not counted)".into());
    }
    let first_pre = shared.windows.first().and_then(|w| lock(&w.pre).as_ref().and_then(|s| s.backend));
    let mut pooled = 0;
    if let Some((before, after)) = m.backend_connections {
        kv("baseline_backend_connections", before.to_string());
        kv("residual_backend_connections", after.to_string());
        let cap = first_pre.map_or(before, |p| p + BACKEND_SLACK);
        if after > cap {
            failures.push(format!(
                "{after} backend connections after the clients left, more than the {cap} when the first fault started (with {BACKEND_SLACK} of slack)"
            ));
        }
        pooled = after.min(cap).saturating_sub(before);
    }
    let after = ProcessResources {
        open_fds: a.open_fds.saturating_sub(pooled),
        sockets: a.sockets.saturating_sub(pooled),
        ..a
    };
    if !(crate::resources::Residual { baseline: b, after }).returned_to_baseline(RESIDUAL_SLACK) {
        failures.push(format!(
            "threads/fds/sockets {}/{}/{} after the clients left ({pooled} more backend connections), baseline {}/{}/{}",
            a.threads, a.open_fds, a.sockets, b.threads, b.open_fds, b.sockets
        ));
    }
    if let (Some(b), Some(a)) = (m.baseline.goroutines, m.residual.goroutines)
        && a > b + RESIDUAL_SLACK as f64
    {
        failures.push(format!("{a:.0} tasks after the clients left, baseline {b:.0}"));
    }
    let (verdict, failures) = Verdict::judge(m.interrupted, failures);
    kv("fault_result", verdict.result().to_owned());
    if verdict != Verdict::Pass {
        kv("fault_failures", failures.join("; "));
    }
    kv("fault_summary", format!("{} {}", verdict.result().to_uppercase(), digest.join(" | ")));
    verdict
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slope_is_least_squares() {
        let pts = [(0.0, 100.0), (1.0, 102.0), (2.0, 104.0)];
        assert!((slope_per_hour(&pts).expect("slope") - 2.0).abs() < 1e-9);
        assert_eq!(None, slope_per_hour(&[(1.0, 1.0)]));
        assert_eq!(None, slope_per_hour(&[(1.0, 1.0), (1.0, 2.0)]));
    }

    #[test]
    fn window_takes_broadcasts_inside_both_edges() {
        let log = PublicationLog { streams: vec![Mutex::new(VecDeque::new())], horizon_ns: u64::MAX };
        for (seq, start) in [(1, 10), (2, 20), (3, 30), (4, 40)] {
            log.push(0, Publication { seq, start, end: start + 5 });
        }
        let seqs = |lo, hi| log.window(0, lo, hi).iter().map(|p| p.seq).collect::<Vec<_>>();
        assert_eq!(vec![2, 3], seqs(20, 35));
        assert_eq!(Vec::<u64>::new(), seqs(41, 100));
        assert_eq!(Vec::<u64>::new(), seqs(30, 30));
    }

    #[test]
    fn flags_validate() {
        let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut err = Vec::new();
        let cfg = parse_flags(&args(&["--duration=3m", "--warmup=30s", "-c", "50"]), &mut err).expect("parsed");
        assert_eq!((50, Duration::from_secs(180), Duration::from_secs(30)), (cfg.c, cfg.duration, cfg.warmup));
        assert_eq!((100, 3, 20.0), (cfg.big_s, cfg.s, cfg.r));
        assert!(parse_flags(&args(&["--duration=1m", "--warmup=1m"]), &mut err).is_err());
        assert!(parse_flags(&args(&["-s", "5", "-S", "4"]), &mut err).is_err());
    }

    #[test]
    fn fault_flags_validate() {
        let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut err = Vec::new();
        let base = ["--duration=3m", "--warmup=30s", "--backend-url=redis://127.0.0.1:6379/"];
        let cfg = parse_flags(&args(&[&base[..], &["--fault-schedule=redis-freeze@60s+30s"]].concat()), &mut err)
            .expect("parsed");
        assert_eq!(1, cfg.faults.len());
        assert_eq!(Duration::from_secs(30), cfg.fault_settle);
        // 90 s + 2 x 30 s settle = 150 s fits 3 minutes; 2 minutes do not.
        let short = ["--duration=2m", "--warmup=30s", "--backend-url=redis://127.0.0.1:6379/"];
        assert!(
            parse_flags(&args(&[&short[..], &["--fault-schedule=redis-freeze@60s+30s"]].concat()), &mut err).is_err()
        );
        assert!(parse_flags(&args(&["--fault-schedule=redis-freeze@60s+30s"]), &mut err).is_err(), "no backend");
        assert!(parse_flags(&args(&["--history-share=2"]), &mut err).is_err());
        let overlapping = ["--duration=10m", "--warmup=30s", "--fault-schedule=rpc-down@60s+30s,rpc-5xx=5%@2m+10s"];
        let e = parse_flags(&args(&overlapping), &mut err).expect_err("the second starts in the first's post");
        assert!(e.contains("before the window of rpc-down"), "{e}");
        assert!(parse_flags(&args(&["--p99-floor-ms=-1"]), &mut err).is_err());
        let cfg = parse_flags(&args(&["--max-recovery=8s", "--p99-floor-ms=5"]), &mut err).expect("parsed");
        assert_eq!(Criteria { max_recovery: Duration::from_secs(8), p99_floor_ms: 5.0 }, cfg.criteria);
        let slow = ["--duration=10m", "--warmup=30s", "--fault-schedule=rpc-down@60s+30s", "--max-recovery=31s"];
        let e = parse_flags(&args(&slow), &mut err).expect_err("longer than the settle");
        assert!(e.contains("--max-recovery must not exceed --fault-settle"), "{e}");
    }

    /// A window measured at the very end of the load still completes; an
    /// interrupted run cuts it short.
    #[test]
    fn windows_ending_with_the_load_complete() {
        for cut_short in [false, true] {
            let stop = CancelToken::new();
            let (s, done) = (stop.clone(), Arc::new(AtomicBool::new(false)));
            let d = Arc::clone(&done);
            // Like a window's last wait, which ends when the load does.
            let thread = std::thread::spawn(move || {
                if s.sleep(Duration::from_millis(200)) {
                    d.store(true, Ordering::SeqCst);
                }
            });
            finish_windows(&stop, vec![thread], cut_short);
            assert_eq!(!cut_short, done.load(Ordering::SeqCst), "cut short: {cut_short}");
        }
    }

    #[test]
    fn rss_controls() {
        let path = std::env::temp_dir().join(format!("cabby-soak-control-{}.csv", std::process::id()));
        let row = |t: f64, rss: f64| {
            Sample {
                elapsed: Duration::from_secs_f64(t),
                phase: "load",
                server: ProcessResources { rss_bytes: (rss * (1u64 << 20) as f64) as u64, ..Default::default() },
                ..Default::default()
            }
            .csv_row()
        };
        let rows: Vec<String> = [(0.0, 10.0), (110.0, 40.0), (120.0, 42.0), (130.0, 60.0), (150.0, 99.0)]
            .iter()
            .map(|(t, rss)| row(*t, *rss))
            .collect();
        std::fs::write(&path, format!("{}\n{}\n", Sample::csv_header(), rows.join("\n"))).expect("written");
        let control = read_rss_control(&path).expect("read");
        let _ = std::fs::remove_file(&path);
        assert_eq!(5, control.len());
        let secs = Duration::from_secs;
        assert_eq!(Some(42.0), control_rss(&control, secs(110), secs(140)));
        assert_eq!(None, control_rss(&control, secs(10), secs(100)));
        let missing = read_rss_control(std::path::Path::new("/nonexistent/control.csv")).expect_err("no file");
        assert!(missing.starts_with("--rss-control /nonexistent/control.csv"), "{missing}");
    }

    /// A run with one stream and `rpc-down@60s+20s` on a load that started at 0.
    fn one_fault() -> Shared {
        let cfg = parse_flags(
            &["--duration=10m", "--warmup=30s", "--fault-schedule=rpc-down@60s+20s"].map(String::from),
            &mut Vec::new(),
        )
        .expect("parsed");
        Shared {
            url: String::new(),
            stats: Stats::default(),
            log: PublicationLog { streams: vec![Mutex::new(VecDeque::new())], horizon_ns: u64::MAX },
            latency: Histogram::new(),
            windows: vec![FaultWindow::new(cfg.faults[0], &cfg, 0)],
            cfg,
        }
    }

    fn s(secs: u64) -> u64 {
        ns(Duration::from_secs(secs))
    }

    /// Losses and client errors inside a fault window count against it; outside,
    /// against the run.
    #[test]
    fn errors_are_attributed_to_windows() {
        let shared = one_fault();
        shared.client_error(&shared.stats.connect_errors, s(70), "in".into());
        shared.client_error(&shared.stats.connect_errors, s(200), "out".into());
        assert_eq!((1, 1), (get(&shared.windows[0].client_errors), get(&shared.stats.connect_errors)));
        assert!(shared.window_at(s(59)).is_some(), "the grace before the start");
        assert!(shared.window_at(s(109)).is_some(), "the settle after the end");
        assert!(shared.window_at(s(110)).is_none());
    }

    /// Losses before the fault's end and after it are counted apart; those after
    /// it, and late deliveries, set the recovery time.
    #[test]
    fn losses_after_the_clear_set_the_recovery() {
        let shared = one_fault();
        for (seq, start) in [(1, 70), (2, 85), (3, 95)] {
            shared.log.push(0, Publication { seq, start: s(start), end: s(start) + 1 });
        }
        let state = Arc::new(SubState {
            stream: stream_name(0),
            seqs: Mutex::new(HashSet::from([3])),
            history: false,
            replaying: AtomicBool::new(false),
        });
        let sub = ActiveSub {
            stream: 0,
            identifier: String::new(),
            state,
            flags: SubFlags::new(),
            confirmed_ns: 0,
            confirmed_unix: 0,
        };
        shared.reconcile(&sub, s(200));
        let w = &shared.windows[0];
        let report = || w.report(shared.cfg.fault_settle, None, None);
        let r = report();
        assert_eq!((1, 1, Duration::from_secs(5)), (r.missing_during, r.missing_after_clear, r.recovery));
        assert_eq!(0, get(&shared.stats.messages_missing));
        w.late(s(100));
        w.late(s(120)); // after the window
        w.late(s(79)); // before the end
        assert_eq!(Duration::from_secs(20), report().recovery);
    }

    /// A server gone before the shutdown died; one killed, or that ended after
    /// SIGTERM with a status other than 0, did not shut down cleanly.
    #[test]
    fn shutdown_outcomes() {
        use std::os::unix::process::ExitStatusExt;
        let status = std::process::ExitStatus::from_raw;
        assert_eq!((false, None), shutdown_outcome(Some(ServerExit::Stopped(status(0)))));
        assert_eq!((true, None), shutdown_outcome(Some(ServerExit::ExitedEarly(status(256)))));
        let (gone, why) = shutdown_outcome(Some(ServerExit::Stopped(status(256))));
        assert_eq!((false, "it ended with exit status: 1 after SIGTERM"), (gone, why.as_deref().unwrap_or_default()));
        let (gone, why) = shutdown_outcome(Some(ServerExit::Killed(Some(status(9)))));
        assert!(!gone && why.is_some_and(|w| w.contains("killed")));
    }

    /// Every error counter fails the run, and so does a run that broadcast but
    /// had no delivery to check.
    #[test]
    fn error_counters_fail_the_run() {
        let st = Stats::default();
        assert!(st.failures(false).is_empty());
        assert_eq!(vec!["no delivery to check while broadcasting"], st.failures(true));
        inc(&st.deliveries_expected);
        assert!(st.failures(true).is_empty());
        assert_eq!(12, Stats::default().error_counters().count());
        for i in 0..Stats::default().error_counters().count() {
            let st = Stats::default();
            inc(&st.deliveries_expected);
            let (name, counter) = st.error_counters().nth(i).expect("an error counter");
            inc(counter);
            assert_eq!(vec![format!("{name}=1")], st.failures(true));
        }
    }

    /// One verdict: a history loss, a server panic or a shutdown that failed after
    /// a window that passed fails `fault_result`, `fault_summary` and the exit
    /// status alike, and an interruption makes all three say the run did not
    /// complete, and `fault_failures` lists it after what else failed.
    #[test]
    fn one_verdict_for_the_summary_and_the_exit_status() {
        /// Spoils a run that would pass.
        type Spoil<'a> = &'a dyn Fn(&Shared, &mut Measured);
        let summary = |spoil: Spoil| {
            let shared = one_fault();
            let w = &shared.windows[0];
            let at = |rpc_errors: u64| Snapshot {
                resources: ProcessResources { rss_bytes: 100 << 20, ..Default::default() },
                metrics: Some(Metrics::parse(&format!("anycable_go_rpc_error_total {rpc_errors}\n"))),
                backend: None,
            };
            *lock(&w.pre) = Some(at(0));
            *lock(&w.post) = Some(at(5));
            *lock(&w.end_of_post) = Some(at(5));
            lock(&w.post_rss).push(100.0);
            inc(&shared.stats.deliveries_expected);
            let mut m = Measured {
                baseline: Sample::default(),
                end: Sample::default(),
                residual: Sample::default(),
                drained: true,
                drain_seconds: 0.0,
                server_died: false,
                interrupted: false,
                panics: 0,
                shutdown_error: None,
                backend_connections: None,
            };
            spoil(&shared, &mut m);
            let rpc = RpcServer::new(RpcServerConfig::default());
            let generator = GeneratorReport {
                threads: 1,
                cpus: 1,
                cpu_cores: 0.0,
                lag_p99: Duration::ZERO,
                lag_max: Duration::ZERO,
            };
            let s = Summary::build(&shared.cfg, &shared, &rpc, &[], m, generator);
            rpc.close();
            let field = |k: &str| {
                s.text.lines().find_map(|l| l.strip_prefix(&format!("{k}="))).map(|v| v.to_owned()).unwrap_or_default()
            };
            (s.verdict.exit_code(), field("fault_result"), field("fault_summary"), field("fault_failures"))
        };
        let (exit, result, digest, _) = summary(&|_, _| {});
        assert_eq!((0, "pass"), (exit, result.as_str()), "{digest}");
        assert!(digest.starts_with("PASS "), "{digest}");
        let (exit, result, digest, why) = summary(&|_, m| m.interrupted = true);
        assert_eq!((130, "interrupted"), (exit, result.as_str()), "{digest}");
        assert!(digest.starts_with("INTERRUPTED rpc-down@1m0s+20s pass "), "{digest}");
        assert_eq!("the run was interrupted before it completed", why);
        let (exit, result, _, why) = summary(&|_, m| {
            m.interrupted = true;
            m.panics = 1;
        });
        assert_eq!((130, "interrupted"), (exit, result.as_str()));
        assert_eq!("1 server panics; the run was interrupted before it completed", why);
        let spoiled: [(&str, Spoil, &str); 3] = [
            ("a history loss", &|s, _| inc(&s.stats.history_missing), "history_missing=1"),
            ("a server panic", &|_, m| m.panics = 1, "1 server panics"),
            (
                "a failed shutdown",
                &|_, m| m.shutdown_error = Some("killed".into()),
                "the server did not shut down cleanly: killed",
            ),
        ];
        for (what, spoil, expected) in spoiled {
            let (exit, result, digest, why) = summary(spoil);
            assert_eq!((1, "fail", expected), (exit, result.as_str(), why.as_str()), "{what}: {digest}");
            assert!(digest.starts_with("FAIL "), "{what}: {digest}");
        }
    }
}
