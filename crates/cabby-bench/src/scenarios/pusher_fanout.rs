//! `pusher_fanout`: broadcast fan-out over the Pusher protocol, with the Pusher
//! HTTP API as the publisher. A Cabby scenario without an upstream counterpart;
//! run it through `cargo xtask stress pusher` (`docs/stress-testing.md`).
//!
//! The server starts in Pusher mode ([`crate::pusher::PusherApp`]). `--clients`
//! pusher-js style clients subscribe to `--subscriptions` of `--channels` public
//! channels each; then for `-d`, `--rate` channel broadcasts per second go out
//! through signed REST requests, by `--mode`:
//!
//! * `single`: one `POST /apps/<id>/events` per broadcast (`"channel"`);
//! * `multi`: one `POST .../events` per `--channels-per-event` broadcasts
//!   (`"channels": [..]`, the same data on each channel);
//! * `batch`: one `POST .../batch_events` per `--batch` broadcasts (one event per
//!   channel).
//!
//! Every mode delivers the same number of messages per second; the event data is
//! stamped (`{"t":<ns>}`), and the clients time each delivery. The summary has
//! the delivery latency (overall, by phase within the second and per 100 ms
//! window), delivered/expected counts and the server's CPU time over the window.
//! Exit codes: 0 every broadcast reached every subscriber, 1 otherwise, 2 flag
//! error.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::load::{self, Post, Proto, ServerWindow, Timeline};
use super::{FlagDef, FlagError, Kind, SUT_FLAGS, Ui, mib};
use crate::pusher::{self, PusherApp};
use crate::resources::ResourceMonitor;
use crate::rng::Rng;
use crate::runtime::{block_on, rt};
use crate::server::{Server, ServerConfig, ServerTuning};

const NAME: &str = "pusher_fanout";

const DEFS: &[FlagDef] = &[
    FlagDef { name: "clients", kind: Kind::Int, default: "1000", usage: "Pusher clients" },
    FlagDef { name: "channels", kind: Kind::Int, default: "100", usage: "public channels" },
    FlagDef { name: "subscriptions", kind: Kind::Int, default: "5", usage: "channels per client" },
    FlagDef { name: "rate", kind: Kind::Int, default: "1000", usage: "channel broadcasts per second" },
    FlagDef { name: "mode", kind: Kind::Str, default: "single", usage: "single, multi or batch" },
    FlagDef { name: "channels-per-event", kind: Kind::Int, default: "5", usage: "channels of a multi-channel event" },
    FlagDef { name: "batch", kind: Kind::Int, default: "10", usage: "events per batch_events request (at most 10)" },
    FlagDef { name: "workers", kind: Kind::Int, default: "16", usage: "publisher connections" },
    FlagDef { name: "d", kind: Kind::Duration, default: "20s", usage: "how long broadcasts go out" },
    FlagDef { name: "seed", kind: Kind::Int, default: "1", usage: "RNG seed" },
    FlagDef { name: "non-interactive", kind: Kind::Bool, default: "", usage: "no lifecycle logs on stderr" },
    SUT_FLAGS[0],
    SUT_FLAGS[1],
];

/// How the broadcasts are posted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Single,
    Multi,
    Batch,
}

impl Mode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "single" => Ok(Mode::Single),
            "multi" => Ok(Mode::Multi),
            "batch" => Ok(Mode::Batch),
            other => Err(format!("-mode {other:?}: single, multi or batch")),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunConfig {
    pub clients: usize,
    pub channels: usize,
    pub subscriptions: usize,
    pub rate: usize,
    pub mode: Mode,
    pub channels_per_event: usize,
    pub batch: usize,
    pub workers: usize,
    pub d: Duration,
    pub seed: u64,
    pub non_interactive: bool,
    pub sut: Option<PathBuf>,
    pub server_args: Vec<String>,
}

impl RunConfig {
    /// Channel broadcasts per POST.
    fn per_post(&self) -> usize {
        match self.mode {
            Mode::Single => 1,
            Mode::Multi => self.channels_per_event,
            Mode::Batch => self.batch,
        }
    }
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
        channels: n("channels", 100)?,
        subscriptions: n("subscriptions", 5)?,
        rate: n("rate", 1000)?,
        mode: Mode::parse(&Some(p.string("mode")).filter(|m| !m.is_empty()).unwrap_or_else(|| "single".into()))?,
        channels_per_event: n("channels-per-event", 5)?,
        batch: n("batch", 10)?,
        workers: n("workers", 16)?,
        d: p.duration("d", Duration::from_secs(20)),
        seed: p.int("seed", 1) as u64,
        non_interactive: p.boolean("non-interactive"),
        sut: Some(p.string("sut")).filter(|s| !s.is_empty()).map(PathBuf::from),
        server_args: p.list("server-arg"),
    };
    if cfg.clients == 0
        || cfg.channels == 0
        || cfg.subscriptions == 0
        || cfg.rate == 0
        || cfg.d.is_zero()
        || cfg.workers == 0
    {
        return Err("-clients, -channels, -subscriptions, -rate, -workers and -d must be > 0".into());
    }
    if cfg.subscriptions > cfg.channels {
        return Err(format!("-subscriptions ({}) must be <= -channels ({})", cfg.subscriptions, cfg.channels));
    }
    if cfg.channels_per_event == 0 || cfg.channels_per_event > cfg.channels.min(100) {
        return Err("-channels-per-event must be between 1 and min(-channels, 100)".into());
    }
    if cfg.batch == 0 || cfg.batch > pusher::MAX_BATCH {
        return Err(format!("-batch must be between 1 and {}", pusher::MAX_BATCH));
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

fn channel(i: usize) -> String {
    format!("c{i}")
}

/// One event of `channels` (`"channel"` for one, `"channels"` for several).
fn event(out: &mut String, channels: &[String], data: &str) {
    if let [one] = channels {
        pusher::push_event(out, one, data);
        return;
    }
    out.push_str("{\"name\":\"");
    out.push_str(pusher::EVENT_NAME);
    out.push_str("\",\"channels\":[");
    for (i, c) in channels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        crate::gojson::push_str(out, c);
    }
    out.push_str("],\"data\":");
    crate::gojson::push_str(out, data);
    out.push('}');
}

/// The signed POST of `picked` channel broadcasts in `mode`.
fn post(app: &PusherApp, mode: Mode, picked: &[usize], subs: &[u64]) -> Post {
    let names: Vec<String> = picked.iter().map(|i| channel(*i)).collect();
    let expected = picked.iter().map(|i| subs[*i]).sum();
    let mut body = String::with_capacity(64 * names.len());
    let path = match mode {
        Mode::Single | Mode::Multi => {
            event(&mut body, &names, &load::stamped());
            app.events_path()
        }
        Mode::Batch => {
            body.push_str("{\"batch\":[");
            for (k, n) in names.iter().enumerate() {
                if k > 0 {
                    body.push(',');
                }
                pusher::push_event(&mut body, n, &load::stamped());
            }
            body.push_str("]}");
            app.batch_events_path()
        }
    };
    Post { path: pusher::signed_path(app, &path, body.as_bytes()), body, expected }
}

fn run_with_config(cfg: &RunConfig, stdout: &mut dyn Write, stderr: &mut dyn Write) -> i32 {
    let ui = Ui::new(cfg.non_interactive, Instant::now());
    let Some(sut) = super::resolve_sut(cfg.sut.clone(), None) else {
        let _ = writeln!(stderr, "error: no server binary: pass --sut or set ${}", super::SUT_ENV);
        return super::EXIT_USAGE;
    };
    let app = Arc::new(PusherApp::default());
    let server = match Server::build(ServerConfig {
        pusher: Some((*app).clone()),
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

    ui.log(stderr, &format!("{} clients x {} of {} channels...", cfg.clients, cfg.subscriptions, cfg.channels));
    let mut subs = vec![0u64; cfg.channels];
    let subsets: Vec<Vec<String>> = (0..cfg.clients)
        .map(|_| {
            let picked = load::pick(&mut rng, cfg.channels, cfg.subscriptions);
            for i in &picked {
                subs[*i] += 1;
            }
            picked.into_iter().map(channel).collect()
        })
        .collect();
    let proto = Proto::Pusher(Arc::clone(&app));
    let setup = Instant::now();
    let (clients, err) = block_on(load::open_many(&proto, port, &subsets));
    let setup_seconds = setup.elapsed().as_secs_f64();
    if let Some(e) = &err {
        let _ = writeln!(stdout, "client setup: {} of {} connected: {e}", clients.len(), cfg.clients);
        ok = false;
    }
    let complete = clients.len() == cfg.clients;
    let after_setup = server.resources().unwrap_or_default();

    let per_post = cfg.per_post();
    ui.log(stderr, &format!("{} broadcasts/s ({:?}, {per_post} per POST) for {:?}...", cfg.rate, cfg.mode, cfg.d));
    let timeline = Arc::new(Timeline::new(cfg.d + Duration::from_secs(5)));
    let stop = tokio_util::sync::CancellationToken::new();
    let readers: Vec<_> = if complete {
        clients.into_iter().map(|ws| rt().spawn(load::read(ws, Arc::clone(&timeline), stop.clone()))).collect()
    } else {
        Vec::new()
    };
    let cpu_start = crate::resources::cpu_time(&pid).unwrap_or_default();
    let window = Instant::now();
    let subs = Arc::new(subs);
    let (mode, channels) = (cfg.mode, cfg.channels);
    let post_app = Arc::clone(&app);
    let posts_per_second = cfg.rate as f64 / per_post as f64;
    let published = block_on(load::publish(port, cfg.workers, posts_per_second, cfg.d, cfg.seed, move |_, rng| {
        let picked = match mode {
            // One event's channels are distinct; a batch's events may repeat a channel.
            Mode::Multi => load::pick(rng, channels, per_post),
            Mode::Single | Mode::Batch => (0..per_post).map(|_| rng.below(channels as u64) as usize).collect(),
        };
        post(&post_app, mode, &picked, &subs)
    }));
    load::drain(&timeline, published.expected, Duration::from_secs(10));
    let server_window = ServerWindow {
        cpu: crate::resources::cpu_time(&pid).unwrap_or_default().saturating_sub(cpu_start),
        seconds: window.elapsed().as_secs_f64(),
    };
    let delivered = timeline.delivered.load(Ordering::Relaxed);
    let peaks = monitor.stop();

    out.push_str(&format!("clients={}\n", cfg.clients));
    out.push_str(&format!("clients_connected={}\n", readers.len()));
    out.push_str(&format!("setup_seconds={setup_seconds:.2}\n"));
    out.push_str(&format!("mode={:?}\n", cfg.mode).to_lowercase());
    out.push_str(&format!("broadcasts_per_post={per_post}\n"));
    out.push_str(&format!("posts={}\n", published.posts));
    out.push_str(&format!("failed_posts={}\n", published.failed));
    out.push_str(&format!("late_ticks={}\n", published.late));
    out.push_str(&format!("window_seconds={:.2}\n", published.seconds));
    out.push_str(&format!("expected={}\n", published.expected));
    out.push_str(&format!("delivered={delivered}\n"));
    timeline.write(&mut out, "latency");
    server_window.write(&mut out);
    out.push_str(&format!("peak_server_threads={}\n", peaks.threads));
    out.push_str(&format!("peak_server_rss_mb={:.1}\n", mib(peaks.rss_bytes)));
    out.push_str(&format!("baseline_server_rss_mb={:.1}\n", mib(baseline.rss_bytes)));
    out.push_str(&format!("server_rss_after_setup_mb={:.1}\n", mib(after_setup.rss_bytes)));
    let _ = stdout.write_all(out.as_bytes());

    stop.cancel();
    block_on(async move {
        for t in readers {
            let _ = tokio::time::timeout(Duration::from_secs(5), t).await;
        }
    });
    let _ = server.shutdown();
    let server_ok = super::write_server_exit(stdout, &server);
    if !ok || !server_ok || delivered < published.expected || published.failed > 0 { 1 } else { 0 }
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
        assert_eq!((1000, 100, 5, 1000, Mode::Single), (c.clients, c.channels, c.subscriptions, c.rate, c.mode));
        assert_eq!((5, 10, 16, 1), (c.channels_per_event, c.batch, c.workers, c.per_post()));
        let c = parse_flags(&args(&["--mode", "multi"]), &mut Vec::new()).unwrap();
        assert_eq!(5, c.per_post());
        let c = parse_flags(&args(&["--mode", "batch"]), &mut Vec::new()).unwrap();
        assert_eq!(10, c.per_post());
        assert!(parse_flags(&args(&["--mode", "fan"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--batch", "11"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--channels-per-event", "101", "--channels", "200"]), &mut Vec::new()).is_err());
        assert!(parse_flags(&args(&["--subscriptions", "101"]), &mut Vec::new()).is_err());
    }

    #[test]
    fn signed_posts() {
        let app = PusherApp::default();
        let subs = vec![2, 3, 4];
        let p = post(&app, Mode::Multi, &[0, 2], &subs);
        assert_eq!(6, p.expected);
        assert!(p.body.starts_with(r#"{"name":"bench","channels":["c0","c2"],"data":"{\"t\":"#), "{}", p.body);
        assert!(p.path.starts_with("/apps/cabby-bench/events?auth_key="), "{}", p.path);
        let p = post(&app, Mode::Batch, &[1, 1], &subs);
        assert_eq!(6, p.expected);
        assert!(p.body.starts_with(r#"{"batch":[{"name":"bench","channel":"c1","data":"#), "{}", p.body);
        assert!(p.path.starts_with("/apps/cabby-bench/batch_events?"), "{}", p.path);
        let p = post(&app, Mode::Single, &[2], &subs);
        assert!(p.body.starts_with(r#"{"name":"bench","channel":"c2","data":"#), "{}", p.body);
        let v: serde_json::Value = serde_json::from_str(&p.body).unwrap();
        assert!(load::stamp(v["data"].as_str().unwrap()).is_some());
    }
}
