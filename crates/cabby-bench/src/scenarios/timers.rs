//! `timers`: many sessions whose writes wait at the same time, the case the
//! server's task pool cap (`TASK_POOL_MAX_WORKERS` in
//! `crates/cabby-server/src/node/tasks.rs`) exists for. A Cabby scenario without
//! an upstream counterpart; run it through `cargo xtask stress timers`
//! (`docs/stress-testing.md`).
//!
//! 1. The server starts with SSE on and a short ping interval (`--ping-interval`).
//! 2. `--readers` SSE clients connect and read everything.
//! 3. `--stalled` SSE clients connect in one burst with a small receive buffer
//!    (`--rcvbuf`) and never read: their ping timers come due in the same window,
//!    and every write to them waits for the write deadline.
//! 4. `--fill` broadcasts of `--payload-bytes` fill the stalled connections, so the
//!    session writers of all stalled sessions wait at once.
//! 5. For `-d`, stamped broadcasts go out at `--rate` per second; the readers record
//!    their delivery latency. Their writes run on the same task pool as the waiting
//!    ones.
//!
//! The summary has the server's peak threads, RSS and descriptors, the readers'
//! latency and delivered/expected counts, and how many stalled sessions the
//! server still holds at the end. Exit codes: 0 every stamped message reached
//! every reader, 1 setup failed or messages are missing, 2 flag error.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::slow::{self, ReaderStats, Transport};
use super::{FlagDef, FlagError, Kind, SUT_FLAGS, Ui, mib, ms};
use crate::resources::ResourceMonitor;
use crate::runtime::{block_on, rt};
use crate::server::{Server, ServerConfig, ServerTuning};

const NAME: &str = "timers";

const DEFS: &[FlagDef] = &[
    FlagDef { name: "stalled", kind: Kind::Int, default: "300", usage: "SSE clients that never read" },
    FlagDef { name: "readers", kind: Kind::Int, default: "10", usage: "SSE clients that read and time deliveries" },
    FlagDef { name: "fill", kind: Kind::Int, default: "40", usage: "broadcasts that fill the stalled connections" },
    FlagDef { name: "payload-bytes", kind: Kind::Int, default: "65536", usage: "size of a fill broadcast" },
    FlagDef { name: "rate", kind: Kind::Int, default: "20", usage: "stamped broadcasts per second" },
    FlagDef { name: "d", kind: Kind::Duration, default: "20s", usage: "how long stamped broadcasts go out" },
    FlagDef { name: "ping-interval", kind: Kind::Int, default: "2", usage: "server ping interval (seconds)" },
    FlagDef {
        name: "rcvbuf",
        kind: Kind::Int,
        default: "4096",
        usage: "receive buffer of a stalled client (bytes; 0: the system default)",
    },
    FlagDef {
        name: "drain-timeout",
        kind: Kind::Duration,
        default: "30s",
        usage: "max wait for the readers' last deliveries after the window",
    },
    FlagDef { name: "non-interactive", kind: Kind::Bool, default: "", usage: "no lifecycle logs on stderr" },
    SUT_FLAGS[0],
    SUT_FLAGS[1],
];

#[derive(Debug, Clone, PartialEq)]
pub struct RunConfig {
    pub stalled: usize,
    pub readers: usize,
    pub fill: usize,
    pub payload_bytes: usize,
    pub rate: usize,
    pub d: Duration,
    pub ping_interval: u32,
    pub rcvbuf: u32,
    pub drain_timeout: Duration,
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
    let n =
        |name: &str, default: i64| usize::try_from(p.int(name, default)).map_err(|_| format!("-{name} must be >= 0"));
    let cfg = RunConfig {
        stalled: n("stalled", 300)?,
        readers: n("readers", 10)?,
        fill: n("fill", 40)?,
        payload_bytes: n("payload-bytes", 65536)?,
        rate: n("rate", 20)?,
        d: p.duration("d", Duration::from_secs(20)),
        ping_interval: u32::try_from(p.int("ping-interval", 2)).map_err(|_| "-ping-interval must be >= 0")?,
        rcvbuf: u32::try_from(p.int("rcvbuf", 4096)).map_err(|_| "-rcvbuf must be >= 0")?,
        drain_timeout: p.duration("drain-timeout", Duration::from_secs(30)),
        non_interactive: p.boolean("non-interactive"),
        sut: Some(p.string("sut")).filter(|s| !s.is_empty()).map(PathBuf::from),
        server_args: p.list("server-arg"),
    };
    if cfg.readers == 0 || cfg.rate == 0 || cfg.d.is_zero() {
        return Err("-readers, -rate and -d must be > 0".into());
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

fn run_with_config(cfg: &RunConfig, stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    let ui = Ui::new(cfg.non_interactive, Instant::now());
    let Some(sut) = super::resolve_sut(cfg.sut.clone(), None) else {
        let _ = writeln!(stderr, "error: no server binary: pass --sut or set ${}", super::SUT_ENV);
        return super::EXIT_USAGE;
    };
    let mut extra_args = vec!["--sse".to_owned(), format!("--ping_interval={}", cfg.ping_interval)];
    extra_args.extend(cfg.server_args.iter().cloned());
    let server = match Server::build(ServerConfig {
        extra_args,
        tuning: ServerTuning { stats_refresh_interval: Some(1), ..ServerTuning::default() },
        ..ServerConfig::new(&sut)
    }) {
        Ok(s) => s,
        Err(e) => {
            let _ = writeln!(stdout, "server build failed: {e}");
            return 1;
        }
    };
    let port = server.port();
    let baseline = server.resources().unwrap_or_default();
    let monitor = ResourceMonitor::start(server.pid(), Duration::from_millis(100));
    let stats = Arc::new(ReaderStats::default());
    let mut out = String::new();
    let mut ok = true;

    ui.log(stderr, &format!("{} readers...", cfg.readers));
    let (readers, err) = block_on(slow::open_many(Transport::Sse, port, 0, cfg.readers));
    if let Some(e) = &err {
        let _ = writeln!(stdout, "reader setup failed: {e}");
        ok = false;
    }
    let readers_connected = readers.len();
    let mut reader_tasks = Vec::new();
    for r in readers {
        reader_tasks.push(rt().spawn(slow::read(r.conn, Arc::clone(&stats))));
    }

    ui.log(stderr, &format!("{} stalled clients in one burst...", cfg.stalled));
    let burst = Instant::now();
    let (stalled, err) = block_on(slow::open_many(Transport::Sse, port, cfg.rcvbuf, cfg.stalled));
    let burst_seconds = slow::secs(burst);
    if let Some(e) = &err {
        let _ = writeln!(stdout, "stalled setup: {} of {} connected: {e}", stalled.len(), cfg.stalled);
        ok = false;
    }

    ui.log(stderr, &format!("{} fill broadcasts of {} bytes...", cfg.fill, cfg.payload_bytes));
    let mut failed_posts = 0u64;
    for i in 0..cfg.fill {
        if block_on(slow::broadcast(port, &slow::filler(i as u64, cfg.payload_bytes))).is_err() {
            failed_posts += 1;
        }
    }

    ui.log(stderr, &format!("stamped broadcasts at {}/s for {:?}...", cfg.rate, cfg.d));
    let window = Instant::now();
    let tick = Duration::from_secs_f64(1.0 / cfg.rate as f64);
    let total = (cfg.d.as_secs_f64() * cfg.rate as f64).round() as u64;
    let mut sent = 0u64;
    while sent < total {
        let due = window + tick.mul_f64(sent as f64);
        if let Some(wait) = due.checked_duration_since(Instant::now()) {
            std::thread::sleep(wait);
        }
        // Each POST on its own task: a slow answer does not delay the schedule.
        let seq = sent;
        rt().spawn(async move { slow::broadcast(port, &slow::stamped(seq)).await });
        sent += 1;
    }
    let window_seconds = slow::secs(window);
    let expected = sent * readers_connected as u64;
    let drain = Instant::now();
    while stats.delivered.load(Ordering::Relaxed) < expected && drain.elapsed() < cfg.drain_timeout {
        std::thread::sleep(Duration::from_millis(20));
    }
    let delivered = stats.delivered.load(Ordering::Relaxed);
    let peaks = monitor.stop();
    let after = server.resources().unwrap_or_default();
    let cpu = after.cpu_time.saturating_sub(baseline.cpu_time);
    let metrics = server.metrics().ok();
    let gauge = |name: &str| metrics.as_ref().and_then(|m| m.value(name)).unwrap_or(-1.0);

    out.push_str(&format!("stalled_clients={}\n", cfg.stalled));
    out.push_str(&format!("stalled_connected={}\n", stalled.len()));
    out.push_str(&format!("stalled_connect_seconds={burst_seconds:.2}\n"));
    out.push_str(&format!("readers={readers_connected}\n"));
    out.push_str(&format!("fill_broadcasts={}\n", cfg.fill));
    out.push_str(&format!("payload_bytes={}\n", cfg.payload_bytes));
    out.push_str(&format!("broadcasts={sent}\n"));
    out.push_str(&format!("failed_fill_posts={failed_posts}\n"));
    out.push_str(&format!("window_seconds={window_seconds:.2}\n"));
    out.push_str(&format!("expected={expected}\n"));
    out.push_str(&format!("delivered={delivered}\n"));
    write_latency(&mut out, "latency", &stats.latency.snapshot());
    out.push_str(&format!("peak_server_threads={}\n", peaks.threads));
    out.push_str(&format!("peak_server_rss_mb={:.1}\n", mib(peaks.rss_bytes)));
    out.push_str(&format!("peak_server_fds={}\n", peaks.open_fds));
    out.push_str(&format!("server_cpu_seconds={:.2}\n", cpu.as_secs_f64()));
    out.push_str(&format!("server_write_timeouts={}\n", gauge("timeout_server_msg_total")));
    out.push_str(&format!("server_sse_clients_after={}\n", gauge("sse_clients_num")));
    out.push_str(&format!("server_threads_after={}\n", after.threads));
    let _ = stdout.write_all(out.as_bytes());

    drop(stalled);
    let _ = server.shutdown();
    super::write_server_exit(stdout, &server);
    block_on(async move {
        for t in reader_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(5), t).await;
        }
    });
    if !ok || delivered < expected { 1 } else { 0 }
}

/// `<name>_count`, `<name>_p50_ms`, `_p95_ms`, `_p99_ms`, `_max_ms`.
pub(crate) fn write_latency(out: &mut String, name: &str, h: &crate::histogram::HistogramSnapshot) {
    out.push_str(&format!("{name}_count={}\n", h.count));
    for (q, label) in [(0.5, "p50"), (0.95, "p95"), (0.99, "p99")] {
        out.push_str(&format!("{name}_{label}_ms={:.2}\n", ms(h.quantile(q))));
    }
    out.push_str(&format!("{name}_max_ms={:.2}\n", ms(h.max)));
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
        assert_eq!((300, 10, 40, 65536, 20), (c.stalled, c.readers, c.fill, c.payload_bytes, c.rate));
        assert_eq!((Duration::from_secs(20), 2, 4096), (c.d, c.ping_interval, c.rcvbuf));
        let c = parse_flags(&args(&["--stalled", "200", "--server-arg=--write_timeout=1"]), &mut Vec::new()).unwrap();
        assert_eq!(200, c.stalled);
        assert_eq!(vec!["--write_timeout=1".to_owned()], c.server_args);
        assert!(parse_flags(&args(&["--stalled", "-1"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--readers", "0"]), &mut Vec::new()).is_err());
    }
}
