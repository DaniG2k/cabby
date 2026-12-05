//! `rolling`: a server replaced behind a load balancer, for
//! `--shutdown_drain_window` (`docs/configuration.md`, "Shutdown"), a
//! Cabby-only setting; `compat/scripts/rolling.sh` runs it in bounded
//! containers and compares two drain windows.
//!
//! Two servers, A and B, each with its own fake RPC application, sit behind the
//! harness's TCP proxy ([`crate::fault_proxy`]), which plays the load balancer:
//! it sends new connections to A until A's health endpoint stops answering
//! `200` (checked every `--health-interval`), and to B from then on. `-n`
//! reconnecting clients connect to A through the proxy; then new clients
//! arrive at `--arrival-rate` per second (until there are `--max-clients`), and
//! after `--lead` the harness stops A (SIGTERM), which runs with
//! `--shutdown-delay`, `--drain-window` and `--shutdown-timeout`. The clients A
//! disconnects reconnect through the proxy, to B.
//!
//! The summary has the peak rate of authentications (Connect calls) on B's
//! application per second over any window of a second or more
//! (`b_peak_auth_per_s`), when the proxy switched (negative: before SIGTERM, a
//! failed run) and when A exited after SIGTERM, whether every client was
//! connected again at the end, and A's Disconnect calls: the sessions A had,
//! the calls its application started and answered, and when the last one
//! ended. Exit codes: 0 when the proxy switched after SIGTERM, every client
//! is connected again, A exited by
//! itself (status 0) before `--shutdown-timeout`, and every session A had got its
//! Disconnect call, all of them answered by then; 1 otherwise; 2 flag error;
//! 130 interrupted.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::{FlagDef, FlagError, Kind, SUT_FLAGS, SignalScope, Ui};
use crate::cancel::CancelToken;
use crate::fault_proxy::FaultProxy;
use crate::net::loopback;
use crate::pusher::Wire;
use crate::reconnecting_client::{
    Backoff, ClientState, ClientStats, CloseReason, ReconnectingClient, ReconnectingClientConfig,
};
use crate::rpc_server::{RpcMethod, RpcServer, RpcServerConfig};
use crate::runtime::rt;
use crate::server::{Server, ServerConfig, ServerExit, ServerTuning};

const NAME: &str = "rolling";
/// How often the RPC applications' counts are sampled.
const SAMPLE: Duration = Duration::from_millis(100);
/// The window of the authentication peak.
const PEAK_WINDOW: Duration = Duration::from_secs(1);
/// Initial connections per second, before the measurement.
const RAMP_RATE: f64 = 500.0;
/// Time for the initial clients to connect, besides the ramp.
const CONNECT_SLACK: Duration = Duration::from_secs(30);

const DEFS: &[FlagDef] = &[
    FlagDef { name: "n", kind: Kind::Int, default: "1500", usage: "clients connected to A before it stops" },
    FlagDef { name: "arrival-rate", kind: Kind::Float, default: "50", usage: "new clients per second from the start" },
    FlagDef {
        name: "max-clients",
        kind: Kind::Int,
        default: "2000",
        usage: "clients in all: new clients stop arriving at this count",
    },
    FlagDef { name: "drain-window", kind: Kind::Int, default: "0", usage: "A's --shutdown_drain_window (seconds)" },
    FlagDef { name: "shutdown-delay", kind: Kind::Int, default: "2", usage: "A's --shutdown_delay (seconds)" },
    FlagDef { name: "shutdown-timeout", kind: Kind::Int, default: "40", usage: "A's --shutdown_timeout (seconds)" },
    FlagDef { name: "lead", kind: Kind::Duration, default: "3s", usage: "arrivals before A gets SIGTERM" },
    FlagDef {
        name: "settle",
        kind: Kind::Duration,
        default: "1m0s",
        usage: "after A exits, max wait for every client to be connected again",
    },
    FlagDef {
        name: "health-interval",
        kind: Kind::Duration,
        default: "100ms",
        usage: "how often the load balancer checks A's health",
    },
    FlagDef { name: "connect-latency", kind: Kind::Duration, default: "10ms", usage: "Connect call latency" },
    FlagDef { name: "disconnect-latency", kind: Kind::Duration, default: "5ms", usage: "Disconnect call latency" },
    FlagDef { name: "backoff-min", kind: Kind::Duration, default: "200ms", usage: "client reconnect backoff base" },
    FlagDef { name: "backoff-max", kind: Kind::Duration, default: "5s", usage: "client reconnect backoff cap" },
    FlagDef { name: "seed", kind: Kind::Int, default: "1", usage: "seed of the clients' backoff jitter" },
    FlagDef { name: "non-interactive", kind: Kind::Bool, default: "", usage: "no lifecycle logs on stderr" },
    SUT_FLAGS[0],
    SUT_FLAGS[1],
];

#[derive(Debug, Clone, PartialEq)]
pub struct RunConfig {
    pub n: usize,
    pub arrival_rate: f64,
    pub max_clients: usize,
    pub drain_window: u64,
    pub shutdown_delay: u64,
    pub shutdown_timeout: u64,
    pub lead: Duration,
    pub settle: Duration,
    pub health_interval: Duration,
    pub connect_latency: Duration,
    pub disconnect_latency: Duration,
    pub backoff: Backoff,
    pub seed: u64,
    pub non_interactive: bool,
    pub sut: Option<PathBuf>,
    pub server_args: Vec<String>,
}

pub fn parse_flags(args: &[String], stderr: &mut dyn Write) -> Result<RunConfig, String> {
    let p = match super::parse(NAME, DEFS, args, stderr) {
        Ok(p) => p,
        Err(FlagError::Help) => return Err("help".into()),
        Err(FlagError::Invalid(m)) => return Err(m),
    };
    let int =
        |name: &str, default: i64| u64::try_from(p.int(name, default)).map_err(|_| format!("-{name} must be >= 0"));
    let cfg = RunConfig {
        n: int("n", 1500)? as usize,
        arrival_rate: p.float("arrival-rate", 50.0),
        max_clients: int("max-clients", 2000)? as usize,
        drain_window: int("drain-window", 0)?,
        shutdown_delay: int("shutdown-delay", 2)?,
        shutdown_timeout: int("shutdown-timeout", 40)?,
        lead: p.duration("lead", Duration::from_secs(3)),
        settle: p.duration("settle", Duration::from_secs(60)),
        health_interval: p.duration("health-interval", Duration::from_millis(100)),
        connect_latency: p.duration("connect-latency", Duration::from_millis(10)),
        disconnect_latency: p.duration("disconnect-latency", Duration::from_millis(5)),
        backoff: Backoff {
            min: p.duration("backoff-min", Duration::from_millis(200)),
            max: p.duration("backoff-max", Duration::from_secs(5)),
        },
        seed: p.int("seed", 1) as u64,
        non_interactive: p.boolean("non-interactive"),
        sut: Some(p.string("sut")).filter(|s| !s.is_empty()).map(PathBuf::from),
        server_args: p.list("server-arg"),
    };
    if cfg.n == 0 {
        return Err("-n must be > 0".into());
    }
    if cfg.max_clients < cfg.n {
        return Err(format!("-max-clients ({}) must be at least -n ({})", cfg.max_clients, cfg.n));
    }
    if !(cfg.arrival_rate >= 0.0 && cfg.arrival_rate.is_finite()) {
        return Err("-arrival-rate must be >= 0".into());
    }
    if cfg.health_interval.is_zero() {
        return Err("-health-interval must be > 0".into());
    }
    Ok(cfg)
}

pub fn run(args: &[String], stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    match parse_flags(args, stderr) {
        Ok(cfg) => run_with_config(&cfg, stdout, stderr),
        Err(e) => {
            if e != "help" {
                let _ = writeln!(stderr, "error: {e}");
            }
            super::EXIT_USAGE
        }
    }
}

/// One sample of the RPC applications' counts.
#[derive(Debug, Clone, Copy)]
struct Sample {
    at: Instant,
    b_connects: i64,
    a_disconnects_answered: i64,
}

/// The highest rate of `count` per second over any stretch of `samples` of
/// at least [`PEAK_WINDOW`]: from each sample to the first one a window or
/// more later, the increase divided by the time actually between them (the
/// sampler's period runs over by its own work).
fn peak_per_second(samples: &[Sample], count: impl Fn(&Sample) -> i64) -> f64 {
    let mut peak = 0.0_f64;
    let mut end = 0;
    for (i, first) in samples.iter().enumerate() {
        end = end.max(i);
        while end < samples.len() && samples[end].at.duration_since(first.at) < PEAK_WINDOW {
            end += 1;
        }
        let Some(last) = samples.get(end) else { break };
        let rate = (count(last) - count(first)) as f64 / last.at.duration_since(first.at).as_secs_f64();
        peak = peak.max(rate);
    }
    peak
}

/// Seconds from `from` to `at`, negative when `at` is earlier.
fn seconds_since(at: Instant, from: Instant) -> f64 {
    at.checked_duration_since(from).map_or_else(|| -from.duration_since(at).as_secs_f64(), |d| d.as_secs_f64())
}

/// Seconds from `from` to the first sample at which `count` reached its last
/// value (an upper bound, within [`SAMPLE`]); `None` without samples.
fn reached_last(samples: &[Sample], from: Instant, count: impl Fn(&Sample) -> i64) -> Option<f64> {
    let last = count(samples.last()?);
    samples.iter().find(|s| count(s) == last).map(|s| s.at.saturating_duration_since(from).as_secs_f64())
}

/// Starts clients that connect through the proxy, sharing one set of stats.
struct Clients {
    url: String,
    stats: Arc<ClientStats>,
    backoff: Backoff,
    seed: u64,
    cancel: CancelToken,
    started: AtomicUsize,
}

impl Clients {
    /// Starts one client, connecting after `delay`.
    fn start(self: &Arc<Self>, delay: Duration) {
        let i = self.started.fetch_add(1, Ordering::SeqCst);
        let client = ReconnectingClient::new(ReconnectingClientConfig {
            url: self.url.clone(),
            channels: vec![r#"{"channel":"BenchChannel"}"#.to_owned()],
            sequential_subscribe: false,
            subscribe_retry_interval: Duration::from_secs(5),
            subscribe_retries_max: 3,
            ping_timeout: Duration::from_secs(10),
            probe_interval: Duration::ZERO,
            backoff: self.backoff,
            stats: Arc::clone(&self.stats),
            seed: self.seed.wrapping_add(i as u64),
            wire: Wire::ActionCable,
            keepalive: Duration::ZERO,
        });
        let cancel = self.cancel.clone();
        rt().spawn(async move { client.run_async(&cancel, delay).await });
    }

    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    fn healthy(&self) -> usize {
        usize::try_from(self.stats.state(ClientState::Healthy)).unwrap_or(0)
    }

    /// Waits until every client started is healthy, or `timeout` passes, or
    /// the run is cancelled; whether they all are.
    fn wait_all_healthy(&self, timeout: Duration, also: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if also() && self.healthy() == self.started() {
                return true;
            }
            if Instant::now() >= deadline || !self.cancel.sleep(Duration::from_millis(50)) {
                return false;
            }
        }
    }
}

fn run_with_config(cfg: &RunConfig, stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    let ui = Ui::new(cfg.non_interactive, Instant::now());
    let Some(sut) = super::resolve_sut(cfg.sut.clone(), None) else {
        let _ = writeln!(stderr, "error: no server binary: pass --sut or set ${}", super::SUT_ENV);
        return super::EXIT_USAGE;
    };
    let rpc = |c: &RunConfig| {
        RpcServer::new(RpcServerConfig {
            connect_latency: c.connect_latency,
            disconnect_latency: c.disconnect_latency,
            command_latency: Duration::ZERO,
            latency: Duration::from_millis(1),
            jitter: 0.2,
            session_closed: None,
        })
    };
    let (rpc_a, rpc_b) = (Arc::new(rpc(cfg)), Arc::new(rpc(cfg)));
    let timeout = Duration::from_secs(cfg.shutdown_timeout);
    let server = |rpc: &RpcServer, mut extra: Vec<String>| {
        extra.push("--disconnect_mode=always".to_owned());
        extra.extend(cfg.server_args.iter().cloned());
        Server::build(ServerConfig {
            rpc_host: Some(rpc.url()),
            extra_args: extra,
            tuning: ServerTuning { stats_refresh_interval: Some(1), ..ServerTuning::default() },
            shutdown_grace: timeout + Duration::from_secs(10),
            ..ServerConfig::new(&sut)
        })
    };
    let a = server(
        &rpc_a,
        vec![
            format!("--shutdown_delay={}", cfg.shutdown_delay),
            format!("--shutdown_drain_window={}", cfg.drain_window),
            format!("--shutdown_timeout={}", cfg.shutdown_timeout),
        ],
    );
    let (a, b) = match (a, server(&rpc_b, Vec::new())) {
        (Ok(a), Ok(b)) => (Arc::new(a), b),
        (a, b) => {
            let e = a.err().or(b.err()).map(|e| e.to_string()).unwrap_or_default();
            let _ = writeln!(stdout, "server build failed: {e}");
            return 1;
        }
    };
    let proxy = match FaultProxy::start(loopback(a.port())) {
        Ok(p) => Arc::new(p),
        Err(e) => {
            let _ = writeln!(stdout, "proxy failed: {e}");
            return 1;
        }
    };
    let interrupt = CancelToken::new();
    let _signals = SignalScope::install(&interrupt);
    let clients = Arc::new(Clients {
        url: format!("ws://{}/cable", proxy.addr()),
        stats: Arc::new(ClientStats::new()),
        backoff: cfg.backoff,
        seed: cfg.seed,
        cancel: CancelToken::new(),
        started: AtomicUsize::new(0),
    });
    // An interrupt stops the clients and every wait for them.
    {
        let (interrupt, cancel) = (interrupt.clone(), clients.cancel.clone());
        rt().spawn(async move {
            interrupt.cancelled().await;
            cancel.cancel();
        });
    }

    ui.log(stderr, &format!("{} clients connecting to A...", cfg.n));
    for i in 0..cfg.n {
        clients.start(Duration::from_secs_f64(i as f64 / RAMP_RATE));
    }
    let ramp = Duration::from_secs_f64(cfg.n as f64 / RAMP_RATE);
    if !clients.wait_all_healthy(ramp + CONNECT_SLACK, || true) {
        let _ = writeln!(stdout, "initial_connect=failed\nclients_healthy={} of {}", clients.healthy(), cfg.n);
        clients.cancel.cancel();
        let _ = (a.shutdown(), b.shutdown());
        return if interrupt.is_cancelled() { super::EXIT_INTERRUPTED } else { 1 };
    }

    // The RPC applications' counts, until `stop`.
    let stop = CancelToken::new();
    let sampler = {
        let (stop, rpc_a, rpc_b) = (stop.clone(), Arc::clone(&rpc_a), Arc::clone(&rpc_b));
        std::thread::spawn(move || {
            let mut samples = Vec::new();
            loop {
                samples.push(Sample {
                    at: Instant::now(),
                    b_connects: rpc_b.stats(RpcMethod::Connect).started,
                    a_disconnects_answered: rpc_a.stats(RpcMethod::Disconnect).completed,
                });
                if !stop.sleep(SAMPLE) {
                    return samples;
                }
            }
        })
    };

    // New clients at the arrival rate, up to the maximum.
    let arrivals = (cfg.arrival_rate > 0.0).then(|| {
        let (clients, stop, max) = (Arc::clone(&clients), stop.clone(), cfg.max_clients);
        let period = Duration::from_secs_f64(1.0 / cfg.arrival_rate);
        rt().spawn(async move {
            let mut tick = tokio::time::interval(period);
            while clients.started() < max {
                tokio::select! {
                    () = stop.cancelled() => return,
                    _ = tick.tick() => clients.start(Duration::ZERO),
                }
            }
        })
    });

    // The load balancer: B once A's health check fails.
    let switched: Arc<std::sync::Mutex<Option<Instant>>> = Arc::default();
    let balancer = {
        let (a, proxy, b_addr, stop, switched) =
            (Arc::clone(&a), Arc::clone(&proxy), loopback(b.port()), stop.clone(), Arc::clone(&switched));
        let interval = cfg.health_interval;
        std::thread::spawn(move || {
            while stop.sleep(interval) {
                if !a.healthy() {
                    proxy.route_to(b_addr);
                    *switched.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                    return;
                }
            }
        })
    };

    let mut ok = true;
    if !interrupt.sleep(cfg.lead) {
        ok = false;
    }
    ui.log(stderr, &format!("SIGTERM to A ({} clients)...", clients.started()));
    let sigterm = Instant::now();
    let a_stopped = a.shutdown().is_ok();
    let a_exit_after = sigterm.elapsed();
    let a_exit = a.exit();
    ui.log(stderr, &format!("A exited after {:.2}s; waiting for the clients...", a_exit_after.as_secs_f64()));
    let arrivals_done = || arrivals.as_ref().is_none_or(tokio::task::JoinHandle::is_finished);
    let all_back = clients.wait_all_healthy(cfg.settle, arrivals_done);
    stop.cancel();
    if let Some(t) = &arrivals {
        t.abort();
    }
    let _ = balancer.join();
    let samples = sampler.join().unwrap_or_default();
    let stats = &clients.stats;

    let after = |s: &Sample| s.at >= sigterm;
    let measured: Vec<Sample> = samples.iter().copied().filter(after).collect();
    let b_peak = peak_per_second(&measured, |s| s.b_connects);
    let a_connect = rpc_a.stats(RpcMethod::Connect);
    let a_disconnect = rpc_a.stats(RpcMethod::Disconnect);
    let disconnects_last = reached_last(&measured, sigterm, |s| s.a_disconnects_answered);
    let timeout_s = timeout.as_secs_f64();
    let exited_in_time =
        a_stopped && matches!(a_exit, Some(ServerExit::Stopped(s)) if s.success()) && a_exit_after < timeout;
    let callbacks_done = a_disconnect.started == a_connect.completed
        && a_disconnect.completed == a_disconnect.started
        && disconnects_last.is_some_and(|t| t <= timeout_s);
    // A switch before SIGTERM means A's health failed on its own: the run measured nothing.
    let switch_after = switched.lock().unwrap_or_else(|e| e.into_inner()).map(|t| seconds_since(t, sigterm));
    let switched_in_time = switch_after.is_some_and(|t| t >= 0.0);

    let mut out = String::new();
    out.push_str(&format!("drain_window_s={}\n", cfg.drain_window));
    out.push_str(&format!("shutdown_delay_s={}\n", cfg.shutdown_delay));
    out.push_str(&format!("shutdown_timeout_s={}\n", cfg.shutdown_timeout));
    out.push_str(&format!("clients_initial={}\n", cfg.n));
    out.push_str(&format!("clients_total={}\n", clients.started()));
    out.push_str(&format!("clients_healthy_end={}\n", clients.healthy()));
    out.push_str(&format!("clients_reconnected={all_back}\n"));
    out.push_str(&format!("reconnects={}\n", stats.reconnects()));
    for r in CloseReason::ALL {
        out.push_str(&format!("close_reason_{}={}\n", r.as_str(), stats.reason(r)));
    }
    out.push_str(&format!("lb_switch_after_s={}\n", switch_after.map_or("none".to_owned(), |t| format!("{t:.2}"))));
    out.push_str(&format!("a_exit_after_s={:.2}\n", a_exit_after.as_secs_f64()));
    out.push_str(&format!("a_exited_in_time={exited_in_time}\n"));
    out.push_str(&format!("lb_switched_after_sigterm={switched_in_time}\n"));
    out.push_str(&format!("b_peak_auth_per_s={b_peak:.0}\n"));
    out.push_str(&format!("b_auth_total={}\n", rpc_b.stats(RpcMethod::Connect).started));
    out.push_str(&format!("a_sessions={}\n", a_connect.completed));
    out.push_str(&format!("a_disconnects_started={}\n", a_disconnect.started));
    out.push_str(&format!("a_disconnects_answered={}\n", a_disconnect.completed));
    out.push_str(&format!(
        "a_disconnects_last_s={}\n",
        disconnects_last.map_or("-1".to_owned(), |t| format!("{t:.2}"))
    ));
    let budget = cfg.shutdown_timeout.saturating_sub(cfg.shutdown_delay + cfg.drain_window);
    out.push_str(&format!("a_disconnect_budget_s={budget}\n"));
    out.push_str(&format!("a_disconnects_in_budget={callbacks_done}\n"));
    if let Some(exit) = a_exit {
        out.push_str(&exit.summary_lines().replace("server_exit", "a_exit"));
    }
    let _ = stdout.write_all(out.as_bytes());

    clients.cancel.cancel();
    let _ = b.shutdown();
    if !super::write_server_exit(stdout, &b) {
        ok = false;
    }
    if interrupt.is_cancelled() {
        return super::EXIT_INTERRUPTED;
    }
    if ok && switched_in_time && all_back && exited_in_time && callbacks_done { 0 } else { 1 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn flags() {
        let c = parse_flags(&[], &mut Vec::new()).unwrap();
        assert_eq!((1500, 2000, 0, 2, 40), (c.n, c.max_clients, c.drain_window, c.shutdown_delay, c.shutdown_timeout));
        assert_eq!(50.0, c.arrival_rate);
        let c = parse_flags(&args(&["-n", "10000", "--max-clients=12000", "--drain-window", "20"]), &mut Vec::new())
            .unwrap();
        assert_eq!((10000, 12000, 20), (c.n, c.max_clients, c.drain_window));
        assert!(parse_flags(&args(&["-n", "0"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["-n", "3000"]), &mut Vec::new()).is_err(), "more clients than the maximum");
        assert!(parse_flags(&args(&["--drain-window", "-1"]), &mut Vec::new()).is_err());
    }

    fn samples(counts: &[i64]) -> Vec<Sample> {
        let start = Instant::now();
        counts
            .iter()
            .enumerate()
            .map(|(i, &c)| Sample { at: start + SAMPLE * i as u32, b_connects: c, a_disconnects_answered: c })
            .collect()
    }

    /// The peak is the largest increase within one second (ten samples
    /// apart), wherever it is.
    #[test]
    fn the_peak_is_the_largest_increase_within_a_second() {
        assert_eq!(0.0, peak_per_second(&[], |s| s.b_connects));
        let flat: Vec<i64> = (0..30).map(|i| i * 5).collect();
        assert_eq!(50.0, peak_per_second(&samples(&flat), |s| s.b_connects).round());
        let mut burst = vec![0; 10];
        burst.extend([0, 100, 400, 800, 900, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1010]);
        assert_eq!(1000.0, peak_per_second(&samples(&burst), |s| s.b_connects).round());
    }

    /// Samples further apart than their period: the rate is over the time
    /// actually between them, never over less than a window.
    #[test]
    fn the_peak_is_over_the_time_between_the_samples() {
        let start = Instant::now();
        let at = |ms: u64, c: i64| Sample {
            at: start + Duration::from_millis(ms),
            b_connects: c,
            a_disconnects_answered: 0,
        };
        // 100 more within 0.9 s, but the next sample is 1.25 s after the first.
        let s = [at(0, 0), at(900, 100), at(1250, 100), at(2500, 100)];
        assert_eq!(80.0, peak_per_second(&s, |s| s.b_connects));
    }

    #[test]
    fn seconds_since_is_negative_before() {
        let t = Instant::now() + Duration::from_secs(10);
        assert_eq!(1.5, seconds_since(t + Duration::from_millis(1500), t));
        assert_eq!(-2.0, seconds_since(t - Duration::from_secs(2), t));
    }

    #[test]
    fn the_last_change_is_found() {
        let s = samples(&[0, 1, 2, 2, 2]);
        assert_eq!(
            Some(0.2),
            reached_last(&s, s[0].at, |s| s.a_disconnects_answered).map(|t| (t * 10.0).round() / 10.0)
        );
        assert_eq!(None, reached_last(&[], Instant::now(), |s| s.a_disconnects_answered));
    }
}
