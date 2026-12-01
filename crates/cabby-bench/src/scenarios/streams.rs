//! `streams`: many streams with history under the memory broker, some with
//! presence, while a few of them take a steady broadcast load. A Cabby scenario
//! without an upstream counterpart; run it through `cargo xtask stress streams`
//! (`docs/stress-testing.md`).
//!
//! 1. The server starts with `--broker=memory` (history, sessions and presence in
//!    memory, as `--presets=broker` sets).
//! 2. `--streams` streams `c0..` get `--history` messages each (POSTs of 100
//!    broadcasts), so the broker holds every one of them.
//! 3. `--presence` clients subscribe to one stream each after the hot ones and
//!    join its presence.
//! 4. `--readers` clients subscribe to `--subscriptions` of the first `--hot`
//!    streams; `--history-clients` clients subscribe to 10 cold streams each.
//! 5. For `-d`, stamped broadcasts go to random hot streams at `--rate` per second
//!    while the history clients ask for a stream's history (`history` with
//!    `since`) at `--history-rate` per second in all, one request at a time each.
//!
//! The readers' delivery latency is reported overall (with p99.9), by phase within
//! the second and per 100 ms window (`latency_phase_*`, `latency_window_*`), so a
//! pause that comes back once a second stands out; `history_*` is the time from a
//! history request to its `confirm_history`. Exit codes: 0 every broadcast reached
//! every reader and every history request was confirmed, 1 otherwise, 2 flag error.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use tungstenite::Message;

use super::load::{self, Post, Proto, ServerWindow, Timeline};
use super::{FlagDef, FlagError, Kind, SUT_FLAGS, Ui, mib};
use crate::histogram::Histogram;
use crate::resources::ResourceMonitor;
use crate::rng::Rng;
use crate::runtime::{block_on, rt};
use crate::server::{Server, ServerConfig, ServerTuning};

const NAME: &str = "streams";

const DEFS: &[FlagDef] = &[
    FlagDef { name: "streams", kind: Kind::Int, default: "20000", usage: "streams with history" },
    FlagDef { name: "history", kind: Kind::Int, default: "3", usage: "messages stored in each stream before the run" },
    FlagDef { name: "presence", kind: Kind::Int, default: "500", usage: "clients that join a stream's presence" },
    FlagDef { name: "hot", kind: Kind::Int, default: "200", usage: "streams that take the broadcast load" },
    FlagDef { name: "readers", kind: Kind::Int, default: "200", usage: "clients that time deliveries" },
    FlagDef { name: "subscriptions", kind: Kind::Int, default: "5", usage: "hot streams per reader" },
    FlagDef { name: "rate", kind: Kind::Int, default: "1000", usage: "stamped broadcasts per second" },
    FlagDef { name: "history-clients", kind: Kind::Int, default: "20", usage: "clients that request history" },
    FlagDef { name: "history-rate", kind: Kind::Int, default: "100", usage: "history requests per second in all" },
    FlagDef { name: "d", kind: Kind::Duration, default: "20s", usage: "how long the load runs" },
    FlagDef { name: "seed", kind: Kind::Int, default: "1", usage: "RNG seed" },
    FlagDef { name: "non-interactive", kind: Kind::Bool, default: "", usage: "no lifecycle logs on stderr" },
    SUT_FLAGS[0],
    SUT_FLAGS[1],
];

/// Cold streams each history client subscribes to.
const HISTORY_STREAMS: usize = 10;
/// Broadcasts per POST while the streams are filled.
const FILL_BATCH: usize = 100;
/// Publisher connections.
const WORKERS: usize = 8;

#[derive(Debug, Clone, PartialEq)]
pub struct RunConfig {
    pub streams: usize,
    pub history: usize,
    pub presence: usize,
    pub hot: usize,
    pub readers: usize,
    pub subscriptions: usize,
    pub rate: usize,
    pub history_clients: usize,
    pub history_rate: usize,
    pub d: Duration,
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
    let n =
        |name: &str, default: i64| usize::try_from(p.int(name, default)).map_err(|_| format!("-{name} must be >= 0"));
    let cfg = RunConfig {
        streams: n("streams", 20_000)?,
        history: n("history", 3)?,
        presence: n("presence", 500)?,
        hot: n("hot", 200)?,
        readers: n("readers", 200)?,
        subscriptions: n("subscriptions", 5)?,
        rate: n("rate", 1000)?,
        history_clients: n("history-clients", 20)?,
        history_rate: n("history-rate", 100)?,
        d: p.duration("d", Duration::from_secs(20)),
        seed: p.int("seed", 1) as u64,
        non_interactive: p.boolean("non-interactive"),
        sut: Some(p.string("sut")).filter(|s| !s.is_empty()).map(PathBuf::from),
        server_args: p.list("server-arg"),
    };
    if cfg.readers == 0 || cfg.rate == 0 || cfg.d.is_zero() || cfg.hot == 0 || cfg.subscriptions == 0 {
        return Err("-readers, -rate, -d, -hot and -subscriptions must be > 0".into());
    }
    if cfg.subscriptions > cfg.hot {
        return Err(format!("-subscriptions ({}) must be <= -hot ({})", cfg.subscriptions, cfg.hot));
    }
    let cold = cfg.streams.saturating_sub(cfg.hot);
    if cfg.hot > cfg.streams || cfg.presence > cold {
        return Err(format!("-hot + -presence ({}) must be <= -streams ({})", cfg.hot + cfg.presence, cfg.streams));
    }
    if cfg.history_clients > 0 && (cfg.history == 0 || cold < HISTORY_STREAMS || cfg.history_rate == 0) {
        return Err("history clients need -history > 0, -history-rate > 0 and 10 streams that are not hot".into());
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

fn stream(i: usize) -> String {
    format!("c{i}")
}

/// What the history clients measured.
#[derive(Default)]
struct HistoryStats {
    latency: Histogram,
    sent: AtomicU64,
    confirmed: AtomicU64,
    rejected: AtomicU64,
    /// History messages received before the confirmations.
    messages: AtomicU64,
}

/// One history client: every `interval` it asks for the history of one of its
/// streams and waits for the confirmation (or rejection) before the next.
async fn history_client(
    ws: crate::net::Ws,
    streams: Vec<String>,
    interval: Duration,
    until: tokio::time::Instant,
    stats: Arc<HistoryStats>,
    seed: u64,
) -> crate::net::Ws {
    let mut ws = ws;
    let mut rng = Rng::new(seed);
    let mut next = tokio::time::Instant::now() + interval.mul_f64(rng.unit());
    while next < until {
        tokio::time::sleep_until(next).await;
        next += interval;
        let id = load::identifier(&streams[rng.below(streams.len() as u64) as usize]);
        // Everything stored: the stream's entries are newer than ten minutes.
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs()) - 600;
        let cmd = load::command("history", &id, &format!(",\"history\":{{\"since\":{since}}}"));
        let start = Instant::now();
        if ws.send(Message::text(cmd)).await.is_err() {
            break;
        }
        stats.sent.fetch_add(1, Ordering::Relaxed);
        let answered = tokio::time::timeout(load::SETUP_TIMEOUT, async {
            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Text(t) = msg {
                    if t.contains("\"type\":\"confirm_history\"") {
                        return Some(true);
                    }
                    if t.contains("\"type\":\"reject_history\"") {
                        return Some(false);
                    }
                    if t.contains("\"message\":") {
                        stats.messages.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            None
        })
        .await;
        match answered {
            Ok(Some(true)) => {
                stats.latency.record(start.elapsed());
                stats.confirmed.fetch_add(1, Ordering::Relaxed);
            }
            Ok(Some(false)) => {
                stats.rejected.fetch_add(1, Ordering::Relaxed);
            }
            _ => break,
        }
    }
    ws
}

fn run_with_config(cfg: &RunConfig, stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    let ui = Ui::new(cfg.non_interactive, Instant::now());
    let Some(sut) = super::resolve_sut(cfg.sut.clone(), None) else {
        let _ = writeln!(stderr, "error: no server binary: pass --sut or set ${}", super::SUT_ENV);
        return super::EXIT_USAGE;
    };
    let server = match Server::build(ServerConfig {
        broker_adapter: "memory".to_owned(),
        extra_args: cfg.server_args.clone(),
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
    let pid = server.pid().to_string();
    let baseline = server.resources().unwrap_or_default();
    let monitor = ResourceMonitor::start(server.pid(), Duration::from_millis(100));
    let mut out = String::new();
    let mut ok = true;
    let mut rng = Rng::new(cfg.seed);

    // 2. History in every stream.
    ui.log(stderr, &format!("{} streams x {} messages...", cfg.streams, cfg.history));
    let fill = Instant::now();
    let items: Vec<(String, String)> =
        (0..cfg.history).flat_map(|k| (0..cfg.streams).map(move |i| (stream(i), format!("{{\"h\":{k}}}")))).collect();
    let failed_fill = block_on(async {
        let chunks: Vec<Vec<(String, String)>> = items.chunks(FILL_BATCH).map(<[_]>::to_vec).collect();
        let chunks = Arc::new(std::sync::Mutex::new(chunks.into_iter()));
        let tasks: Vec<_> = (0..WORKERS)
            .map(|_| {
                let chunks = Arc::clone(&chunks);
                tokio::spawn(async move {
                    let mut poster = load::Poster::new(port);
                    let mut failed = 0u64;
                    loop {
                        let next = chunks.lock().unwrap_or_else(|e| e.into_inner()).next();
                        let Some(chunk) = next else { break };
                        if !poster.post("/broadcast", load::cable_broadcasts(&chunk)).await {
                            failed += 1;
                        }
                    }
                    failed
                })
            })
            .collect();
        let mut failed = 0;
        for t in tasks {
            failed += t.await.unwrap_or(1);
        }
        failed
    });
    let fill_seconds = fill.elapsed().as_secs_f64();
    if failed_fill > 0 {
        let _ = writeln!(stdout, "fill: {failed_fill} POSTs failed");
        ok = false;
    }
    let after_fill = server.resources().unwrap_or_default();

    // 3. Presence.
    ui.log(stderr, &format!("{} presence clients...", cfg.presence));
    let proto = Proto::Cable;
    let presence_subsets: Vec<Vec<String>> = (0..cfg.presence).map(|j| vec![stream(cfg.hot + j)]).collect();
    let (mut presence, err) = block_on(load::open_many(&proto, port, &presence_subsets));
    if let Some(e) = &err {
        let _ = writeln!(stdout, "presence setup: {} of {} connected: {e}", presence.len(), cfg.presence);
        ok = false;
    }
    block_on(async {
        for (j, ws) in presence.iter_mut().enumerate() {
            let join = load::command(
                "join",
                &load::identifier(&stream(cfg.hot + j)),
                &format!(",\"presence\":{{\"id\":\"u{j}\",\"info\":\"u{j}\"}}"),
            );
            let _ = ws.send(Message::text(join)).await;
        }
    });

    // 4. Readers and history clients.
    ui.log(stderr, &format!("{} readers, {} history clients...", cfg.readers, cfg.history_clients));
    let mut subs = vec![0u64; cfg.hot];
    let reader_subsets: Vec<Vec<String>> = (0..cfg.readers)
        .map(|_| {
            let picked = load::pick(&mut rng, cfg.hot, cfg.subscriptions);
            for i in &picked {
                subs[*i] += 1;
            }
            picked.into_iter().map(stream).collect()
        })
        .collect();
    let (readers, err) = block_on(load::open_many(&proto, port, &reader_subsets));
    if let Some(e) = &err {
        let _ = writeln!(stdout, "reader setup: {} of {} connected: {e}", readers.len(), cfg.readers);
        ok = false;
    }
    let cold_start = cfg.hot + cfg.presence;
    let cold = cfg.streams - cold_start;
    let history_subsets: Vec<Vec<String>> = (0..cfg.history_clients)
        .map(|_| load::pick(&mut rng, cold, HISTORY_STREAMS).into_iter().map(|i| stream(cold_start + i)).collect())
        .collect();
    let (history_clients, err) = block_on(load::open_many(&proto, port, &history_subsets));
    if let Some(e) = &err {
        let _ = writeln!(
            stdout,
            "history client setup: {} of {} connected: {e}",
            history_clients.len(),
            cfg.history_clients
        );
        ok = false;
    }
    let after_setup = server.resources().unwrap_or_default();

    // 5. The load.
    ui.log(
        stderr,
        &format!("{} broadcasts/s and {} history requests/s for {:?}...", cfg.rate, cfg.history_rate, cfg.d),
    );
    let timeline = Arc::new(Timeline::new(cfg.d + Duration::from_secs(5)));
    let stop = tokio_util::sync::CancellationToken::new();
    let reader_tasks: Vec<_> = if readers.len() == cfg.readers {
        readers.into_iter().map(|ws| rt().spawn(load::read(ws, Arc::clone(&timeline), stop.clone()))).collect()
    } else {
        // A missing reader would make the expected count wrong.
        Vec::new()
    };
    let history = Arc::new(HistoryStats::default());
    let until = tokio::time::Instant::now() + cfg.d;
    let history_interval = Duration::from_secs_f64(cfg.history_clients.max(1) as f64 / cfg.history_rate.max(1) as f64);
    let history_tasks: Vec<_> = history_clients
        .into_iter()
        .zip(history_subsets)
        .enumerate()
        .map(|(i, (ws, streams))| {
            let stats = Arc::clone(&history);
            rt().spawn(history_client(ws, streams, history_interval, until, stats, cfg.seed ^ (i as u64 + 7)))
        })
        .collect();
    let cpu_start = crate::resources::cpu_time(&pid).unwrap_or_default();
    let window = Instant::now();
    let subs = Arc::new(subs);
    let hot = cfg.hot as u64;
    let published = block_on(load::publish(port, WORKERS, cfg.rate as f64, cfg.d, cfg.seed, move |_, rng| {
        let i = rng.below(hot) as usize;
        Post {
            path: "/broadcast".to_owned(),
            body: load::cable_broadcasts(&[(stream(i), load::stamped())]),
            expected: subs[i],
        }
    }));
    load::drain(&timeline, published.expected, Duration::from_secs(10));
    let server_window = ServerWindow {
        cpu: crate::resources::cpu_time(&pid).unwrap_or_default().saturating_sub(cpu_start),
        seconds: window.elapsed().as_secs_f64(),
    };
    let delivered = timeline.delivered.load(Ordering::Relaxed);
    block_on(async {
        for t in history_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(40), t).await;
        }
    });
    let peaks = monitor.stop();

    out.push_str(&format!("streams={}\n", cfg.streams));
    out.push_str(&format!("history_per_stream={}\n", cfg.history));
    out.push_str(&format!("fill_seconds={fill_seconds:.2}\n"));
    out.push_str(&format!("server_rss_after_fill_mb={:.1}\n", mib(after_fill.rss_bytes)));
    out.push_str(&format!(
        "server_rss_fill_kib_per_stream={:.2}\n",
        (after_fill.rss_bytes.saturating_sub(baseline.rss_bytes)) as f64 / 1024.0 / cfg.streams.max(1) as f64
    ));
    out.push_str(&format!("server_rss_after_setup_mb={:.1}\n", mib(after_setup.rss_bytes)));
    out.push_str(&format!("presence_clients={}\n", presence.len()));
    out.push_str(&format!("readers={}\n", reader_tasks.len()));
    out.push_str(&format!("broadcasts={}\n", published.posts));
    out.push_str(&format!("failed_posts={}\n", published.failed));
    out.push_str(&format!("late_ticks={}\n", published.late));
    out.push_str(&format!("window_seconds={:.2}\n", published.seconds));
    out.push_str(&format!("expected={}\n", published.expected));
    out.push_str(&format!("delivered={delivered}\n"));
    timeline.write(&mut out, "latency");
    let hs = history.latency.snapshot();
    out.push_str(&format!("history_requests={}\n", history.sent.load(Ordering::Relaxed)));
    out.push_str(&format!("history_confirmed={}\n", history.confirmed.load(Ordering::Relaxed)));
    out.push_str(&format!("history_rejected={}\n", history.rejected.load(Ordering::Relaxed)));
    out.push_str(&format!("history_messages={}\n", history.messages.load(Ordering::Relaxed)));
    load::write_latency(&mut out, "history", &hs);
    server_window.write(&mut out);
    out.push_str(&format!("peak_server_threads={}\n", peaks.threads));
    out.push_str(&format!("peak_server_rss_mb={:.1}\n", mib(peaks.rss_bytes)));
    out.push_str(&format!("baseline_server_rss_mb={:.1}\n", mib(baseline.rss_bytes)));
    let _ = stdout.write_all(out.as_bytes());

    stop.cancel();
    block_on(async move {
        for t in reader_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(5), t).await;
        }
    });
    drop(presence);
    let _ = server.shutdown();
    let server_ok = super::write_server_exit(stdout, &server);
    let history_ok = history.sent.load(Ordering::Relaxed) == history.confirmed.load(Ordering::Relaxed);
    if !ok || !server_ok || delivered < published.expected || published.failed > 0 || !history_ok { 1 } else { 0 }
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
        assert_eq!(
            (20_000, 3, 500, 200, 200, 5),
            (c.streams, c.history, c.presence, c.hot, c.readers, c.subscriptions)
        );
        assert_eq!((1000, 20, 100, Duration::from_secs(20)), (c.rate, c.history_clients, c.history_rate, c.d));
        assert!(parse_flags(&args(&["--readers", "0"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--subscriptions", "201"]), &mut Vec::new()).is_err());
        assert!(
            parse_flags(&args(&["--streams", "600", "--hot", "200", "--presence", "500"]), &mut Vec::new()).is_err()
        );
        assert!(parse_flags(&args(&["--history", "0"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--history", "0", "--history-clients", "0"]), &mut Vec::new()).is_ok());
    }
}
