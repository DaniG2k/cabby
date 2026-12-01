//! `disconnect`: every session disconnected at once. A Cabby scenario without an
//! upstream counterpart; run it through `cargo xtask stress disconnect`
//! (`docs/stress-testing.md`).
//!
//! `--stalled` clients (a small receive buffer, never read) and `--readers`
//! (reading) clients connect over `--transport` (`ws` or `sse`) and subscribe to
//! one stream; `--fill` broadcasts of `--payload-bytes` fill the stalled
//! connections. Then, with `--by server` (the default), the harness stops the
//! server (SIGTERM): the server disconnects every session at once, and each
//! session's goodbye to a stalled client waits for its write deadline, on the
//! node's task pool. With `--by client`, every client closes its socket at the
//! same moment instead (a stalled one, with unread data, is reset), and the run waits until the server's descriptors are
//! back to the baseline.
//!
//! The summary has the server's peak threads, RSS and descriptors during the
//! disconnect, how long it took (`disconnect_seconds`: SIGTERM to exit, or the
//! close to the descriptors' return to the baseline, -1 when they did not
//! return within `--drain-timeout`), the readers' close latency
//! (`close_latency_*`, from the moment of the disconnect) and how many readers
//! saw their connection end (`delivered` of `expected`). Exit codes: 0 every
//! reader saw the end and the server ran until the harness stopped it (`--by
//! client`: its descriptors returned while it ran; `--by server`: it stopped by
//! itself within `--shutdown-grace`), 1 otherwise, 2 flag error.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::slow::{self, ReaderStats, Transport};
use super::timers::write_latency;
use super::{FlagDef, FlagError, Kind, SUT_FLAGS, Ui, mib};
use crate::resources::{ProcessResources, ResourceMonitor};
use crate::runtime::{block_on, now_ns, rt};
use crate::server::{Server, ServerConfig, ServerExit, ServerTuning};

const NAME: &str = "disconnect";

const DEFS: &[FlagDef] = &[
    FlagDef { name: "stalled", kind: Kind::Int, default: "300", usage: "clients that never read" },
    FlagDef { name: "readers", kind: Kind::Int, default: "50", usage: "clients that read and time the disconnect" },
    FlagDef { name: "transport", kind: Kind::Str, default: "sse", usage: "client transport: ws or sse" },
    FlagDef {
        name: "by",
        kind: Kind::Str,
        default: "server",
        usage: "server: stop the server (SIGTERM); client: every client closes its socket",
    },
    FlagDef { name: "fill", kind: Kind::Int, default: "40", usage: "broadcasts that fill the stalled connections" },
    FlagDef { name: "payload-bytes", kind: Kind::Int, default: "65536", usage: "size of a fill broadcast" },
    FlagDef {
        name: "rcvbuf",
        kind: Kind::Int,
        default: "4096",
        usage: "receive buffer of a stalled client (bytes; 0: the system default)",
    },
    FlagDef {
        name: "shutdown-grace",
        kind: Kind::Duration,
        default: "1m0s",
        usage: "--by server: time from SIGTERM to SIGKILL",
    },
    FlagDef {
        name: "drain-timeout",
        kind: Kind::Duration,
        default: "1m0s",
        usage: "--by client: max wait for the server's descriptors to return",
    },
    FlagDef { name: "non-interactive", kind: Kind::Bool, default: "", usage: "no lifecycle logs on stderr" },
    SUT_FLAGS[0],
    SUT_FLAGS[1],
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum By {
    Server,
    Client,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunConfig {
    pub stalled: usize,
    pub readers: usize,
    pub transport: &'static str,
    pub by: By,
    pub fill: usize,
    pub payload_bytes: usize,
    pub rcvbuf: u32,
    pub shutdown_grace: Duration,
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
    let by = match p.string("by").as_str() {
        "" | "server" => By::Server,
        "client" => By::Client,
        other => return Err(format!("-by {other:?}: server or client")),
    };
    let cfg = RunConfig {
        stalled: n("stalled", 300)?,
        readers: n("readers", 50)?,
        transport: match p.string("transport").as_str() {
            "" => Transport::Sse,
            t => Transport::parse(t)?,
        }
        .as_str(),
        by,
        fill: n("fill", 40)?,
        payload_bytes: n("payload-bytes", 65536)?,
        rcvbuf: u32::try_from(p.int("rcvbuf", 4096)).map_err(|_| "-rcvbuf must be >= 0")?,
        shutdown_grace: p.duration("shutdown-grace", Duration::from_secs(60)),
        drain_timeout: p.duration("drain-timeout", Duration::from_secs(60)),
        non_interactive: p.boolean("non-interactive"),
        sut: Some(p.string("sut")).filter(|s| !s.is_empty()).map(PathBuf::from),
        server_args: p.list("server-arg"),
    };
    if cfg.readers == 0 {
        return Err("-readers must be > 0".into());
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
    let transport = Transport::parse(cfg.transport).unwrap_or(Transport::Sse);
    let mut extra_args = Vec::new();
    if transport == Transport::Sse {
        extra_args.push("--sse".to_owned());
    }
    extra_args.extend(cfg.server_args.iter().cloned());
    let server = match Server::build(ServerConfig {
        extra_args,
        tuning: ServerTuning { stats_refresh_interval: Some(1), ..ServerTuning::default() },
        shutdown_grace: cfg.shutdown_grace,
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
    let stats = Arc::new(ReaderStats::default());
    let mut ok = true;

    ui.log(stderr, &format!("{} readers and {} stalled clients over {}...", cfg.readers, cfg.stalled, cfg.transport));
    let (readers, err) = block_on(slow::open_many(transport, port, 0, cfg.readers));
    if let Some(e) = &err {
        let _ = writeln!(stdout, "reader setup failed: {e}");
        ok = false;
    }
    let readers_connected = readers.len();
    let mut reader_raw = Vec::new();
    let mut reader_tasks = Vec::new();
    for r in readers {
        reader_raw.push(r.raw);
        reader_tasks.push(rt().spawn(slow::read(r.conn, Arc::clone(&stats))));
    }
    let (mut stalled, err) = block_on(slow::open_many(transport, port, cfg.rcvbuf, cfg.stalled));
    let stalled_connected = stalled.len();
    if let Some(e) = &err {
        let _ = writeln!(stdout, "stalled setup: {} of {} connected: {e}", stalled.len(), cfg.stalled);
        ok = false;
    }
    let mut failed_posts = 0u64;
    for i in 0..cfg.fill {
        if block_on(slow::broadcast(port, &slow::filler(i as u64, cfg.payload_bytes))).is_err() {
            failed_posts += 1;
        }
    }
    // Let the fill reach the sockets before the disconnect.
    std::thread::sleep(Duration::from_millis(500));
    let before = server.resources().unwrap_or_default();

    ui.log(stderr, "disconnecting every session at once...");
    let monitor = ResourceMonitor::start(server.pid(), Duration::from_millis(50));
    stats.close_from.store(now_ns().max(1), Ordering::SeqCst);
    let start = Instant::now();
    let mut after = None;
    let disconnect_seconds = match cfg.by {
        By::Server => {
            let _ = server.shutdown();
            slow::secs(start)
        }
        By::Client => {
            // Closed, not only shut down: a stalled socket with unread data is
            // reset, as when a client process goes away.
            stalled.clear();
            for raw in &reader_raw {
                let _ = raw.shutdown(std::net::Shutdown::Both);
            }
            let (returned, last) = wait_fds_returned(&server, baseline.open_fds, start, cfg.drain_timeout);
            after = last;
            returned.unwrap_or_else(|| {
                ok = false;
                -1.0
            })
        }
    };
    let peaks = monitor.stop();
    // The readers see their connection end shortly after.
    let wait = Instant::now();
    while (stats.closed.load(Ordering::Relaxed) as usize) < readers_connected
        && wait.elapsed() < Duration::from_secs(10)
    {
        std::thread::sleep(Duration::from_millis(20));
    }
    let closed = stats.closed.load(Ordering::Relaxed);

    let mut out = String::new();
    out.push_str(&format!("transport={}\n", cfg.transport));
    out.push_str(&format!("by={}\n", if cfg.by == By::Server { "server" } else { "client" }));
    out.push_str(&format!("stalled_clients={}\n", cfg.stalled));
    out.push_str(&format!("stalled_connected={stalled_connected}\n"));
    out.push_str(&format!("readers={readers_connected}\n"));
    out.push_str(&format!("failed_fill_posts={failed_posts}\n"));
    out.push_str(&format!("server_threads_before={}\n", before.threads));
    out.push_str(&format!("server_fds_before={}\n", before.open_fds));
    out.push_str(&format!("disconnect_seconds={disconnect_seconds:.2}\n"));
    out.push_str(&format!("expected={readers_connected}\n"));
    out.push_str(&format!("delivered={closed}\n"));
    write_latency(&mut out, "close_latency", &stats.close_latency.snapshot());
    out.push_str(&format!("peak_server_threads={}\n", peaks.threads.max(before.threads)));
    out.push_str(&format!("peak_server_rss_mb={:.1}\n", mib(peaks.rss_bytes.max(before.rss_bytes))));
    out.push_str(&format!("peak_server_fds={}\n", peaks.open_fds.max(before.open_fds)));
    if cfg.by == By::Client {
        // After --by server the process is gone: its CPU time is in the guard's report.
        let a = after.unwrap_or_default();
        out.push_str(&format!(
            "server_cpu_seconds={:.2}\n",
            a.cpu_time.saturating_sub(baseline.cpu_time).as_secs_f64()
        ));
        out.push_str(&format!("server_threads_after={}\n", a.threads));
        out.push_str(&format!("server_fds_baseline={}\n", baseline.open_fds));
        out.push_str(&format!("server_fds_after={}\n", a.open_fds));
        let metrics = server.metrics().ok();
        let gauge = |name: &str| metrics.as_ref().and_then(|m| m.value(name)).unwrap_or(-1.0);
        out.push_str(&format!("server_clients_after={}\n", gauge("clients_num")));
        out.push_str(&format!("server_sse_clients_after={}\n", gauge("sse_clients_num")));
    }
    let _ = stdout.write_all(out.as_bytes());

    drop(stalled);
    drop(reader_raw);
    if cfg.by == By::Client {
        let _ = server.shutdown();
    }
    // `--by server`: it must also have stopped by itself within the grace period.
    if !super::write_server_exit(stdout, &server)
        || (cfg.by == By::Server && !matches!(server.exit(), Some(ServerExit::Stopped(_))))
    {
        ok = false;
    }
    block_on(async move {
        for t in reader_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(5), t).await;
        }
    });
    if ok && closed as usize == readers_connected { 0 } else { 1 }
}

/// `--by client`: polls the server's descriptors until they are back to
/// `baseline_fds` (within 2), the server exits, or `timeout` passes since `start`.
/// Returns the seconds from `start` to their return (`None`: they did not return
/// while the server ran) and the last sample. An exited server's descriptors read
/// as none (procfs keeps no fds for an exited process), which is no return.
fn wait_fds_returned(
    server: &Server,
    baseline_fds: u64,
    start: Instant,
    timeout: Duration,
) -> (Option<f64>, Option<ProcessResources>) {
    let mut last = None;
    while start.elapsed() < timeout && !server.has_exited() {
        let r = server.resources().unwrap_or_default();
        last = Some(r);
        if r.open_fds <= baseline_fds + 2 {
            return (Some(slow::secs(start)), last);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    (None, last)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::testing::{supervised, wait_exited};

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn flags() {
        let c = parse_flags(&[], &mut Vec::new()).unwrap();
        assert_eq!((300, 50, "sse", By::Server), (c.stalled, c.readers, c.transport, c.by));
        assert_eq!((40, 65536), (c.fill, c.payload_bytes));
        let c = parse_flags(&args(&["--transport", "ws", "--by", "client"]), &mut Vec::new()).unwrap();
        assert_eq!(("ws", By::Client), (c.transport, c.by));
        assert!(parse_flags(&args(&["--by", "both"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--transport", "tcp"]), &mut Vec::new()).is_err());
    }

    /// A server that crashed while its clients closed has no descriptors left:
    /// that is not their return.
    #[test]
    fn an_exited_server_does_not_count_as_returned() {
        let _alone = crate::ports::testing::starting_processes();
        let server = supervised("sh", &["-c", "exit 0"]);
        assert!(wait_exited(&server));
        let (returned, _) = wait_fds_returned(&server, 100, Instant::now(), Duration::from_secs(1));
        assert_eq!(None, returned);
    }
}
