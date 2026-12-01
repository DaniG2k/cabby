//! `churn`: steady subscribe, unsubscribe and reconnect churn on streams that are
//! being broadcast to. A Cabby scenario without an upstream counterpart; run it
//! through `cargo xtask stress churn` (`docs/stress-testing.md`).
//!
//! `--clients` Action Cable clients subscribe to `--subscriptions` of `--streams`
//! streams each; `--churners` of them (with `--churner-subscriptions` streams
//! each) churn and the others read. For `-d`, stamped broadcasts go to random
//! streams at `--rate` per second while the churners, `--churn-rate` operations
//! per second in all, each in turn unsubscribe from one of their streams and
//! subscribe to another one (timed to its confirmation, `subscribe_*`), or, for
//! `--reconnect-rate` of those operations per second, close their connection and
//! connect again with all their streams (timed until every subscription is
//! confirmed, `reconnect_*`).
//!
//! The readers' subscriptions do not change, so every broadcast to their streams
//! is expected; their delivery latency is reported overall, by phase within the
//! second and per 100 ms window. Exit codes: 0 every broadcast reached every
//! reader and every churn operation completed, 1 otherwise, 2 flag error.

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
use crate::net::Ws;
use crate::resources::ResourceMonitor;
use crate::rng::Rng;
use crate::runtime::{block_on, rt};
use crate::server::{Server, ServerConfig, ServerTuning};

const NAME: &str = "churn";

const DEFS: &[FlagDef] = &[
    FlagDef { name: "clients", kind: Kind::Int, default: "1000", usage: "clients, churners included" },
    FlagDef { name: "churners", kind: Kind::Int, default: "200", usage: "clients that churn" },
    FlagDef { name: "streams", kind: Kind::Int, default: "50", usage: "streams" },
    FlagDef { name: "subscriptions", kind: Kind::Int, default: "5", usage: "streams per reader" },
    FlagDef { name: "churner-subscriptions", kind: Kind::Int, default: "5", usage: "streams per churner" },
    FlagDef { name: "rate", kind: Kind::Int, default: "1000", usage: "stamped broadcasts per second" },
    FlagDef { name: "churn-rate", kind: Kind::Int, default: "500", usage: "churn operations per second in all" },
    FlagDef {
        name: "reconnect-rate",
        kind: Kind::Int,
        default: "20",
        usage: "churn operations per second that reconnect instead",
    },
    FlagDef { name: "d", kind: Kind::Duration, default: "20s", usage: "how long the load runs" },
    FlagDef { name: "seed", kind: Kind::Int, default: "1", usage: "RNG seed" },
    FlagDef { name: "non-interactive", kind: Kind::Bool, default: "", usage: "no lifecycle logs on stderr" },
    SUT_FLAGS[0],
    SUT_FLAGS[1],
];

/// Publisher connections.
const WORKERS: usize = 8;

#[derive(Debug, Clone, PartialEq)]
pub struct RunConfig {
    pub clients: usize,
    pub churners: usize,
    pub streams: usize,
    pub subscriptions: usize,
    pub churner_subscriptions: usize,
    pub rate: usize,
    pub churn_rate: usize,
    pub reconnect_rate: usize,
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
        clients: n("clients", 1000)?,
        churners: n("churners", 200)?,
        streams: n("streams", 50)?,
        subscriptions: n("subscriptions", 5)?,
        churner_subscriptions: n("churner-subscriptions", 5)?,
        rate: n("rate", 1000)?,
        churn_rate: n("churn-rate", 500)?,
        reconnect_rate: n("reconnect-rate", 20)?,
        d: p.duration("d", Duration::from_secs(20)),
        seed: p.int("seed", 1) as u64,
        non_interactive: p.boolean("non-interactive"),
        sut: Some(p.string("sut")).filter(|s| !s.is_empty()).map(PathBuf::from),
        server_args: p.list("server-arg"),
    };
    if cfg.streams == 0 || cfg.subscriptions == 0 || cfg.rate == 0 || cfg.d.is_zero() {
        return Err("-streams, -subscriptions, -rate and -d must be > 0".into());
    }
    if cfg.churners >= cfg.clients {
        return Err(format!("-churners ({}) must be below -clients ({})", cfg.churners, cfg.clients));
    }
    if cfg.subscriptions > cfg.streams || cfg.churner_subscriptions >= cfg.streams {
        return Err("-subscriptions must be <= -streams, -churner-subscriptions below it".into());
    }
    if cfg.churners > 0 && (cfg.churn_rate == 0 || cfg.churner_subscriptions == 0) {
        return Err("churners need -churn-rate > 0 and -churner-subscriptions > 0".into());
    }
    if cfg.reconnect_rate > cfg.churn_rate {
        return Err(format!("-reconnect-rate ({}) must be <= -churn-rate ({})", cfg.reconnect_rate, cfg.churn_rate));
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
    format!("s{i}")
}

#[derive(Default)]
struct ChurnStats {
    subscribe: Histogram,
    reconnect: Histogram,
    subscribes: AtomicU64,
    reconnects: AtomicU64,
    failed: AtomicU64,
}

/// What a churner does in one operation.
struct Churner {
    port: u16,
    streams: Vec<usize>,
    universe: usize,
    interval: Duration,
    reconnect_share: f64,
    until: tokio::time::Instant,
    stats: Arc<ChurnStats>,
    rng: Rng,
}

impl Churner {
    /// Unsubscribes from one stream and subscribes to another one that it does not
    /// have; times the subscription's confirmation. Broadcasts that arrive meanwhile
    /// are skipped.
    async fn swap(&mut self, ws: &mut Ws) -> Result<(), String> {
        let k = self.rng.below(self.streams.len() as u64) as usize;
        let old = self.streams[k];
        let new = loop {
            let c = self.rng.below(self.universe as u64) as usize;
            if !self.streams.contains(&c) {
                break c;
            }
        };
        ws.send(Message::text(load::command("unsubscribe", &load::identifier(&stream(old)), "")))
            .await
            .map_err(|e| e.to_string())?;
        let id = load::identifier(&stream(new));
        let start = Instant::now();
        ws.send(Message::text(load::command("subscribe", &id, ""))).await.map_err(|e| e.to_string())?;
        let needle = "\"type\":\"confirm_subscription\"";
        tokio::time::timeout(load::SETUP_TIMEOUT, async {
            while let Some(msg) = ws.next().await {
                match msg.map_err(|e| e.to_string())? {
                    Message::Text(t) if t.contains(needle) && t.contains(&format!("\\\"{}\\\"", stream(new))) => {
                        return Ok(());
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            Err("closed before the confirmation".to_owned())
        })
        .await
        .map_err(|_| "no confirmation in time".to_owned())??;
        self.stats.subscribe.record(start.elapsed());
        self.stats.subscribes.fetch_add(1, Ordering::Relaxed);
        self.streams[k] = new;
        Ok(())
    }

    /// Closes the connection and connects again with every stream.
    async fn reconnect(&mut self, ws: Ws) -> Result<Ws, String> {
        let mut old = ws;
        let _ = old.close(None).await;
        drop(old);
        let start = Instant::now();
        let names: Vec<String> = self.streams.iter().map(|i| stream(*i)).collect();
        let ws = load::open(&Proto::Cable, self.port, &names).await?;
        self.stats.reconnect.record(start.elapsed());
        self.stats.reconnects.fetch_add(1, Ordering::Relaxed);
        Ok(ws)
    }

    async fn run(mut self, ws: Ws) {
        let mut ws = ws;
        let mut next = tokio::time::Instant::now() + self.interval.mul_f64(self.rng.unit());
        while next < self.until {
            // Broadcasts that arrive between operations are read and dropped.
            loop {
                tokio::select! {
                    () = tokio::time::sleep_until(next) => break,
                    m = ws.next() => if !matches!(m, Some(Ok(_))) {
                        self.stats.failed.fetch_add(1, Ordering::Relaxed);
                        return;
                    },
                }
            }
            next += self.interval;
            if self.rng.unit() < self.reconnect_share {
                match self.reconnect(ws).await {
                    Ok(w) => ws = w,
                    Err(_) => {
                        self.stats.failed.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                }
            } else if self.swap(&mut ws).await.is_err() {
                self.stats.failed.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        let _ = ws.close(None).await;
    }
}

fn run_with_config(cfg: &RunConfig, stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    let ui = Ui::new(cfg.non_interactive, Instant::now());
    let Some(sut) = super::resolve_sut(cfg.sut.clone(), None) else {
        let _ = writeln!(stderr, "error: no server binary: pass --sut or set ${}", super::SUT_ENV);
        return super::EXIT_USAGE;
    };
    let server = match Server::build(ServerConfig {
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
    let mut rng = Rng::new(cfg.seed);
    let mut out = String::new();
    let mut ok = true;
    let proto = Proto::Cable;

    let readers_n = cfg.clients - cfg.churners;
    ui.log(stderr, &format!("{readers_n} readers, {} churners...", cfg.churners));
    let mut subs = vec![0u64; cfg.streams];
    let reader_subsets: Vec<Vec<String>> = (0..readers_n)
        .map(|_| {
            let picked = load::pick(&mut rng, cfg.streams, cfg.subscriptions);
            for i in &picked {
                subs[*i] += 1;
            }
            picked.into_iter().map(stream).collect()
        })
        .collect();
    let churner_sets: Vec<Vec<usize>> =
        (0..cfg.churners).map(|_| load::pick(&mut rng, cfg.streams, cfg.churner_subscriptions)).collect();
    let churner_subsets: Vec<Vec<String>> =
        churner_sets.iter().map(|set| set.iter().map(|i| stream(*i)).collect()).collect();
    let setup = Instant::now();
    let (readers, err) = block_on(load::open_many(&proto, port, &reader_subsets));
    if let Some(e) = &err {
        let _ = writeln!(stdout, "reader setup: {} of {readers_n} connected: {e}", readers.len());
        ok = false;
    }
    let (churners, err) = block_on(load::open_many(&proto, port, &churner_subsets));
    if let Some(e) = &err {
        let _ = writeln!(stdout, "churner setup: {} of {} connected: {e}", churners.len(), cfg.churners);
        ok = false;
    }
    let setup_seconds = setup.elapsed().as_secs_f64();
    let complete = readers.len() == readers_n;

    ui.log(stderr, &format!("{} broadcasts/s, {} churn ops/s for {:?}...", cfg.rate, cfg.churn_rate, cfg.d));
    let timeline = Arc::new(Timeline::new(cfg.d + Duration::from_secs(5)));
    let stop = tokio_util::sync::CancellationToken::new();
    let reader_tasks: Vec<_> = if complete {
        readers.into_iter().map(|ws| rt().spawn(load::read(ws, Arc::clone(&timeline), stop.clone()))).collect()
    } else {
        Vec::new()
    };
    let stats = Arc::new(ChurnStats::default());
    let until = tokio::time::Instant::now() + cfg.d;
    let interval = Duration::from_secs_f64(cfg.churners.max(1) as f64 / cfg.churn_rate.max(1) as f64);
    let reconnect_share = cfg.reconnect_rate as f64 / cfg.churn_rate.max(1) as f64;
    let churn_tasks: Vec<_> = churners
        .into_iter()
        .zip(churner_sets)
        .enumerate()
        .map(|(i, (ws, streams))| {
            let c = Churner {
                port,
                streams,
                universe: cfg.streams,
                interval,
                reconnect_share,
                until,
                stats: Arc::clone(&stats),
                rng: Rng::new(cfg.seed ^ (i as u64 + 11).wrapping_mul(0x2545_F491_4F6C_DD1D)),
            };
            rt().spawn(c.run(ws))
        })
        .collect();
    let cpu_start = crate::resources::cpu_time(&pid).unwrap_or_default();
    let window = Instant::now();
    let subs = Arc::new(subs);
    let universe = cfg.streams as u64;
    let published = block_on(load::publish(port, WORKERS, cfg.rate as f64, cfg.d, cfg.seed, move |_, rng| {
        let i = rng.below(universe) as usize;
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
        for t in churn_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(40), t).await;
        }
    });
    let peaks = monitor.stop();

    out.push_str(&format!("clients={}\n", cfg.clients));
    out.push_str(&format!("readers={}\n", reader_tasks.len()));
    out.push_str(&format!("churners={}\n", cfg.churners));
    out.push_str(&format!("setup_seconds={setup_seconds:.2}\n"));
    out.push_str(&format!("broadcasts={}\n", published.posts));
    out.push_str(&format!("failed_posts={}\n", published.failed));
    out.push_str(&format!("late_ticks={}\n", published.late));
    out.push_str(&format!("window_seconds={:.2}\n", published.seconds));
    out.push_str(&format!("expected={}\n", published.expected));
    out.push_str(&format!("delivered={delivered}\n"));
    timeline.write(&mut out, "latency");
    out.push_str(&format!("subscribe_ops={}\n", stats.subscribes.load(Ordering::Relaxed)));
    load::write_latency(&mut out, "subscribe", &stats.subscribe.snapshot());
    out.push_str(&format!("reconnect_ops={}\n", stats.reconnects.load(Ordering::Relaxed)));
    load::write_latency(&mut out, "reconnect", &stats.reconnect.snapshot());
    let failed = stats.failed.load(Ordering::Relaxed);
    out.push_str(&format!("churn_failed={failed}\n"));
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
    let _ = server.shutdown();
    let server_ok = super::write_server_exit(stdout, &server);
    if !ok || !server_ok || delivered < published.expected || published.failed > 0 || failed > 0 { 1 } else { 0 }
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
        assert_eq!((1000, 200, 50, 5, 5), (c.clients, c.churners, c.streams, c.subscriptions, c.churner_subscriptions));
        assert_eq!((1000, 500, 20, Duration::from_secs(20)), (c.rate, c.churn_rate, c.reconnect_rate, c.d));
        assert!(parse_flags(&args(&["--churners", "1000"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--churner-subscriptions", "50"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--reconnect-rate", "501"]), &mut Vec::new()).is_err());
        assert!(
            parse_flags(&args(&["--churners", "0", "--churn-rate", "0", "--reconnect-rate", "0"]), &mut Vec::new())
                .is_ok()
        );
    }
}
