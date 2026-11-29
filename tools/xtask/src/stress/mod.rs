//! `cargo xtask stress`: stress and worst-case scenarios, run only inside a Linux
//! container with hard limits (`docs/stress-testing.md`).
//!
//! * **Containment.** The server under test and the load generator run in one
//!   container started with a pids limit, a memory limit (swap equal to it), a CPU
//!   limit, a file descriptor limit, no network but loopback, and a wall-clock
//!   timeout after which the container is killed ([`limits`]). Nothing runs on the
//!   host: without Docker the command fails. Inside, `cabby-bench guard` refuses to
//!   start without cgroup limits.
//! * **Build once.** `cabby` and `cabby-bench` are built for Linux in a builder
//!   container (`compat/docker/Dockerfile.stress`, a pinned Rust image), with the
//!   cargo home and the target directory under `target/stress-build/`, so later
//!   builds are incremental. `--source-patch` builds a variant from a copy of the
//!   source with a patch applied inside the builder container (its own target
//!   directory); the working tree is not changed.
//! * **The guard.** `cabby-bench guard` is the container's first process: it
//!   samples the server's threads, RSS, descriptors and CPU time and stops the run
//!   when a ceiling is passed ([`limits::LimitArgs`]: `--max-threads`,
//!   `--max-rss-mb`).
//! * **The report.** `target/stress/<timestamp>-<scenario>.json` ([`report`]), with
//!   the raw outputs in `target/stress/<timestamp>-<scenario>/`; `cargo xtask
//!   stress compare <a> <b>` prints the differences.

pub mod limits;
pub mod report;

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use sha2::{Digest, Sha256};

use crate::root;
use limits::{LimitArgs, Limits, size};
use report::Report;

/// Name prefix of every container and image this command creates.
pub const PREFIX: &str = "cabby-stress";
const DOCKERFILE: &str = "compat/docker/Dockerfile.stress";
/// The builder container's limits: a build is not a scenario, but it runs under
/// limits as well.
const BUILD_TIMEOUT: Duration = Duration::from_secs(45 * 60);

#[derive(Subcommand, Debug)]
pub enum StressCmd {
    /// N idle WebSocket connections (one subscription each, one broadcast per
    /// second), to read memory per connection. Default 2000 connections, at most
    /// 20000 without --i-know.
    Idle {
        /// Connections (default 2000, maximum 20000 without --i-know).
        #[arg(long, default_value_t = 2000, allow_negative_numbers = true)]
        connections: i64,
        /// How long the connections stay open, in seconds (default 10, maximum 300).
        #[arg(long, default_value_t = 10, allow_negative_numbers = true)]
        hold: i64,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Broadcast fan-out (the benchmarks' fanout-50k workload): 1000 clients with 5
    /// of 100 streams each, 1000 broadcasts/s for 20 s. At most 5000 clients,
    /// 5000 broadcasts/s and 120 s without --i-know.
    Fanout {
        /// Clients (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        clients: i64,
        /// Broadcasts per second (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        rate: i64,
        /// Streams (default 100, maximum 10000).
        #[arg(long, default_value_t = 100, allow_negative_numbers = true)]
        streams: i64,
        /// Subscriptions per client (default 5, at most --streams).
        #[arg(long, default_value_t = 5, allow_negative_numbers = true)]
        subscriptions: i64,
        /// Publish window in seconds (default 20, maximum 120).
        #[arg(long, default_value_t = 20, allow_negative_numbers = true)]
        duration: i64,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Reconnect flood: 1000 RPC-backed clients, then waves that drop 250 and 500
    /// of them without a close frame. At most 5000 clients without --i-know.
    Reconnect {
        /// Clients (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        clients: i64,
        /// Wave sizes, comma-separated (default 250,500; each at most --clients).
        #[arg(long, default_value = "250,500")]
        waves: String,
        /// Seconds between waves (default 10, maximum 120).
        #[arg(long, default_value_t = 10, allow_negative_numbers = true)]
        wave_interval: i64,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Stalled SSE sessions whose writes and ping timers come due at the same
    /// time (up to Cabby 0.5.6 they waited on the task pool), plus reading
    /// clients that time their deliveries. Default 300 stalled and 10 readers
    /// for 20 s, each stalled connection filled with 40 broadcasts of 64 KiB;
    /// at most 800 stalled, 100 readers and 120 s without --i-know.
    Timers {
        /// SSE clients that never read (default 300, maximum 800).
        #[arg(long, default_value_t = 300, allow_negative_numbers = true)]
        stalled: i64,
        /// SSE clients that read (default 10, maximum 100).
        #[arg(long, default_value_t = 10, allow_negative_numbers = true)]
        readers: i64,
        /// Seconds of stamped broadcasts (default 20, maximum 120).
        #[arg(long, default_value_t = 20, allow_negative_numbers = true)]
        duration: i64,
        #[command(flatten)]
        fill: FillArgs,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Every session disconnected at once: by default the server stops (SIGTERM)
    /// with 300 stalled SSE clients (filled as for `timers`) and 50 readers. At
    /// most 800 stalled and 500 readers without --i-know.
    Disconnect {
        /// Clients that never read (default 300, maximum 800).
        #[arg(long, default_value_t = 300, allow_negative_numbers = true)]
        stalled: i64,
        /// Clients that read and time the disconnect (default 50, maximum 500).
        #[arg(long, default_value_t = 50, allow_negative_numbers = true)]
        readers: i64,
        /// Client transport: sse or ws.
        #[arg(long, default_value = "sse", value_parser = ["sse", "ws"])]
        transport: String,
        /// Who disconnects: server (SIGTERM) or client (every client closes its socket).
        #[arg(long, default_value = "server", value_parser = ["server", "client"])]
        by: String,
        #[command(flatten)]
        fill: FillArgs,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Many streams with history under the memory broker (some with presence)
    /// while a few take a steady broadcast load and history is requested: 20000
    /// streams of 3 messages, 500 presence clients, 200 readers of 5 of 200 hot
    /// streams, 1000 broadcasts/s and 100 history requests/s for 20 s. At most
    /// 200000 streams, 5000 presence clients, 2000 readers, 5000 broadcasts/s and
    /// 120 s without --i-know.
    Streams {
        /// Streams with history (default 20000, maximum 200000).
        #[arg(long, default_value_t = 20_000, allow_negative_numbers = true)]
        streams: i64,
        /// Messages stored in each stream before the run (default 3, maximum 20).
        #[arg(long, default_value_t = 3, allow_negative_numbers = true)]
        history: i64,
        /// Clients that join a stream's presence (default 500, maximum 5000).
        #[arg(long, default_value_t = 500, allow_negative_numbers = true)]
        presence: i64,
        /// Streams that take the broadcast load (default 200, maximum 10000).
        #[arg(long, default_value_t = 200, allow_negative_numbers = true)]
        hot: i64,
        /// Clients that time deliveries (default 200, maximum 2000).
        #[arg(long, default_value_t = 200, allow_negative_numbers = true)]
        readers: i64,
        /// Broadcasts per second (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        rate: i64,
        /// History requests per second (default 100, maximum 2000).
        #[arg(long, default_value_t = 100, allow_negative_numbers = true)]
        history_rate: i64,
        /// Seconds of load (default 20, maximum 120).
        #[arg(long, default_value_t = 20, allow_negative_numbers = true)]
        duration: i64,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Fan-out over the Pusher protocol with the Pusher HTTP API as the
    /// publisher, sized like `fanout`: 1000 clients with 5 of 100 channels, 1000
    /// channel broadcasts/s for 20 s, one channel per event (--mode single), 5
    /// channels per event (multi) or 10 events per batch_events request (batch).
    /// At most 5000 clients, 5000 broadcasts/s and 120 s without --i-know.
    Pusher {
        /// Clients (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        clients: i64,
        /// Channel broadcasts per second (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        rate: i64,
        /// Channels (default 100, maximum 10000).
        #[arg(long, default_value_t = 100, allow_negative_numbers = true)]
        channels: i64,
        /// Channels per client (default 5, at most --channels).
        #[arg(long, default_value_t = 5, allow_negative_numbers = true)]
        subscriptions: i64,
        /// How broadcasts are posted: single, multi or batch.
        #[arg(long, default_value = "single", value_parser = ["single", "multi", "batch"])]
        mode: String,
        /// Channels of a multi-channel event (default 5, at most 100 and --channels).
        #[arg(long, default_value_t = 5, allow_negative_numbers = true)]
        channels_per_event: i64,
        /// Publish window in seconds (default 20, maximum 120).
        #[arg(long, default_value_t = 20, allow_negative_numbers = true)]
        duration: i64,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Subscribe, unsubscribe and reconnect churn on streams that are being
    /// broadcast to: 1000 clients with 5 of 50 streams, 200 of them churning at
    /// 500 operations/s (20/s of them reconnects), 1000 broadcasts/s for 20 s. At
    /// most 5000 clients, 5000 operations/s, 500 reconnects/s, 5000 broadcasts/s
    /// and 120 s without --i-know.
    Churn {
        /// Clients, churners included (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        clients: i64,
        /// Clients that churn (default 200, below --clients).
        #[arg(long, default_value_t = 200, allow_negative_numbers = true)]
        churners: i64,
        /// Streams (default 50, maximum 10000).
        #[arg(long, default_value_t = 50, allow_negative_numbers = true)]
        streams: i64,
        /// Streams per churner (default 5, maximum 500, below --streams).
        #[arg(long, default_value_t = 5, allow_negative_numbers = true)]
        churner_subscriptions: i64,
        /// Broadcasts per second (default 1000, maximum 5000).
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        rate: i64,
        /// Churn operations per second in all (default 500, maximum 5000).
        #[arg(long, default_value_t = 500, allow_negative_numbers = true)]
        churn_rate: i64,
        /// Of those, reconnects per second (default 20, maximum 500, at most --churn-rate).
        #[arg(long, default_value_t = 20, allow_negative_numbers = true)]
        reconnect_rate: i64,
        /// Seconds of load (default 20, maximum 120).
        #[arg(long, default_value_t = 20, allow_negative_numbers = true)]
        duration: i64,
        #[command(flatten)]
        run: RunArgs,
    },
    /// Compares two reports: cargo xtask stress compare <a.json> <b.json>.
    Compare { a: PathBuf, b: PathBuf },
    /// Builds the Linux binaries (and the builder image) without running anything.
    Build {
        /// Build a variant from the source with this patch applied (inside the
        /// builder container; the working tree is not changed).
        #[arg(long)]
        source_patch: Option<PathBuf>,
    },
    /// Removes the containers and images named cabby-stress-* (the build cache
    /// under target/stress-build stays; `cargo clean` removes it).
    Clean,
}

/// The broadcasts that fill the stalled clients' connections before the
/// measurement.
#[derive(Args, Debug, Clone)]
pub struct FillArgs {
    /// Fill broadcasts (default 40, maximum 128 without --i-know). An SSE
    /// response queues about 2 MiB (1 MiB in Cabby's queue, the rest in the HTTP
    /// stack and the kernel) before its writes are refused (up to Cabby 0.5.6:
    /// wait).
    #[arg(long, default_value_t = 40, allow_negative_numbers = true)]
    pub fill: i64,
    /// Size of a fill broadcast in KiB (default 64, maximum 64 without --i-know).
    #[arg(long, default_value_t = 64, allow_negative_numbers = true)]
    pub fill_kib: i64,
}

impl FillArgs {
    /// Adds the fill flags to a scenario's arguments and parameters.
    fn apply(&self, i_know: bool, args: &mut Vec<String>, params: &mut BTreeMap<String, String>) -> Result<()> {
        let n = size("fill", self.fill, 128, i_know)?;
        let kib = size("fill-kib", self.fill_kib, 64, i_know)?;
        args.extend(strings(&["--fill", &n.to_string(), "--payload-bytes", &(kib * 1024).to_string()]));
        params.insert("fill".into(), n.to_string());
        params.insert("fill_kib".into(), kib.to_string());
        Ok(())
    }
}

/// Flags of every scenario.
#[derive(Args, Debug, Clone, Default)]
pub struct RunArgs {
    #[command(flatten)]
    pub limits: LimitArgs,
    /// Build the binaries with this patch applied to a copy of the source, inside
    /// the builder container (the working tree is not changed).
    #[arg(long)]
    pub source_patch: Option<PathBuf>,
    /// A name for this run in its report (for example `uncapped`).
    #[arg(long)]
    pub label: Option<String>,
    /// Extra server flag, passed on to the server (repeatable):
    /// --server-arg=--write_timeout=1.
    #[arg(long, allow_hyphen_values = true)]
    pub server_arg: Vec<String>,
    /// Print the docker commands instead of running them.
    #[arg(long)]
    pub dry_run: bool,
}

/// A validated scenario: its name, its parameters for the report, and the
/// `cabby-bench` command line inside the container.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    pub scenario: &'static str,
    pub params: BTreeMap<String, String>,
    pub bench_args: Vec<String>,
    pub limits: Limits,
    /// Network sysctls of the container (its own network namespace).
    pub sysctls: Vec<String>,
}

/// Small TCP buffers in the scenario container, for the scenarios with clients
/// that stop reading: a stalled connection then holds at most 64 KiB in the
/// kernel on each side, so the server's own queue fills, as with a slow client on
/// a real network, instead of megabytes of loopback buffers per connection.
const SMALL_BUFFERS: [&str; 2] = ["net.ipv4.tcp_wmem=4096 16384 65536", "net.ipv4.tcp_rmem=4096 16384 65536"];

fn params(pairs: &[(&str, String)]) -> BTreeMap<String, String> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), v.clone())).collect()
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

/// Checks a scenario's sizes and limits and builds its plan.
pub fn plan(cmd: &StressCmd) -> Result<(Plan, RunArgs)> {
    let (scenario, run): (&'static str, &RunArgs) = match cmd {
        StressCmd::Idle { run, .. } => ("idle", run),
        StressCmd::Fanout { run, .. } => ("fanout", run),
        StressCmd::Reconnect { run, .. } => ("reconnect", run),
        StressCmd::Timers { run, .. } => ("timers", run),
        StressCmd::Disconnect { run, .. } => ("disconnect", run),
        StressCmd::Streams { run, .. } => ("streams", run),
        StressCmd::Pusher { run, .. } => ("pusher", run),
        StressCmd::Churn { run, .. } => ("churn", run),
        _ => bail!("not a scenario"),
    };
    let limits = run.limits.validate()?;
    let k = limits.i_know;
    let (params, mut bench_args) = match cmd {
        StressCmd::Idle { connections, hold, .. } => {
            let c = size("connections", *connections, 20_000, k)?;
            let hold = size("hold", *hold, 300, k)?;
            // The benchmarks' idle workload (compat/scripts/bench-compare.sh, idle-1k).
            let args = vec![
                "stress_publications".into(),
                "-c".into(),
                c.to_string(),
                "-S".into(),
                "100".into(),
                "-s".into(),
                "1".into(),
                "-r".into(),
                "1".into(),
                "-d".into(),
                format!("{hold}s"),
            ];
            (params(&[("connections", c.to_string()), ("hold_seconds", hold.to_string())]), args)
        }
        StressCmd::Fanout { clients, rate, streams, subscriptions, duration, .. } => {
            let c = size("clients", *clients, 5000, k)?;
            let r = size("rate", *rate, 5000, k)?;
            let big_s = size("streams", *streams, 10_000, k)?;
            let s = size("subscriptions", *subscriptions, i64::try_from(big_s)?, k)?;
            if s > big_s {
                bail!("--subscriptions {s} must be at most --streams {big_s}");
            }
            let d = size("duration", *duration, 120, k)?;
            let args = vec![
                "stress_publications".into(),
                "-c".into(),
                c.to_string(),
                "-S".into(),
                big_s.to_string(),
                "-s".into(),
                s.to_string(),
                "-r".into(),
                r.to_string(),
                "-d".into(),
                format!("{d}s"),
            ];
            let p = params(&[
                ("clients", c.to_string()),
                ("rate", r.to_string()),
                ("streams", big_s.to_string()),
                ("subscriptions", s.to_string()),
                ("duration_seconds", d.to_string()),
            ]);
            (p, args)
        }
        StressCmd::Reconnect { clients, waves, wave_interval, .. } => {
            let c = size("clients", *clients, 5000, k)?;
            let mut sizes = Vec::new();
            for w in waves.split(',') {
                let w: i64 = w.trim().parse().with_context(|| format!("--waves {waves:?}: not a list of numbers"))?;
                sizes.push(size("waves", w, i64::try_from(c)?, k)?);
            }
            if sizes.iter().any(|w| *w > c) {
                bail!("--waves {waves}: a wave is larger than --clients {c}");
            }
            let interval = size("wave-interval", *wave_interval, 120, k)?;
            let waves = sizes.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
            // The benchmarks' churn workload (bench-compare.sh), smaller.
            let args = vec![
                "reconnect_floods".into(),
                "-c".into(),
                c.to_string(),
                "-s".into(),
                "2".into(),
                "--waves".into(),
                waves.clone(),
                "--wave-interval".into(),
                format!("{interval}s"),
                "--rpc-latency".into(),
                "5ms".into(),
            ];
            let p = params(&[
                ("clients", c.to_string()),
                ("waves", waves),
                ("wave_interval_seconds", interval.to_string()),
            ]);
            (p, args)
        }
        StressCmd::Timers { stalled, readers, duration, fill, .. } => {
            let st = size("stalled", *stalled, 800, k)?;
            let rd = size("readers", *readers, 100, k)?;
            let d = size("duration", *duration, 120, k)?;
            let mut args = strings(&["timers", "--stalled", &st.to_string(), "--readers", &rd.to_string(), "-d"]);
            args.push(format!("{d}s"));
            let mut p = params(&[
                ("stalled", st.to_string()),
                ("readers", rd.to_string()),
                ("duration_seconds", d.to_string()),
            ]);
            fill.apply(k, &mut args, &mut p)?;
            (p, args)
        }
        StressCmd::Disconnect { stalled, readers, transport, by, fill, .. } => {
            let st = size("stalled", *stalled, 800, k)?;
            let rd = size("readers", *readers, 500, k)?;
            let mut args = strings(&[
                "disconnect",
                "--stalled",
                &st.to_string(),
                "--readers",
                &rd.to_string(),
                "--transport",
                transport,
                "--by",
                by,
            ]);
            let mut p = params(&[
                ("stalled", st.to_string()),
                ("readers", rd.to_string()),
                ("transport", transport.clone()),
                ("by", by.clone()),
            ]);
            fill.apply(k, &mut args, &mut p)?;
            (p, args)
        }
        StressCmd::Streams { streams, history, presence, hot, readers, rate, history_rate, duration, .. } => {
            let n = size("streams", *streams, 200_000, k)?;
            let h = size("history", *history, 20, k)?;
            let pr = size("presence", *presence, 5000, k)?;
            let hot = size("hot", *hot, 10_000, k)?;
            if hot + pr > n {
                bail!("--hot {hot} and --presence {pr} must fit in --streams {n}");
            }
            let rd = size("readers", *readers, 2000, k)?;
            let r = size("rate", *rate, 5000, k)?;
            let hr = size("history-rate", *history_rate, 2000, k)?;
            let d = size("duration", *duration, 120, k)?;
            let mut args = strings(&["streams", "--streams", &n.to_string(), "--history", &h.to_string()]);
            args.extend(strings(&["--presence", &pr.to_string(), "--hot", &hot.to_string()]));
            args.extend(strings(&["--readers", &rd.to_string(), "--rate", &r.to_string()]));
            args.extend(strings(&["--history-rate", &hr.to_string(), "-d", &format!("{d}s")]));
            let p = params(&[
                ("streams", n.to_string()),
                ("history", h.to_string()),
                ("presence", pr.to_string()),
                ("hot", hot.to_string()),
                ("readers", rd.to_string()),
                ("rate", r.to_string()),
                ("history_rate", hr.to_string()),
                ("duration_seconds", d.to_string()),
            ]);
            (p, args)
        }
        StressCmd::Pusher { clients, rate, channels, subscriptions, mode, channels_per_event, duration, .. } => {
            let c = size("clients", *clients, 5000, k)?;
            let r = size("rate", *rate, 5000, k)?;
            let ch = size("channels", *channels, 10_000, k)?;
            let s = size("subscriptions", *subscriptions, i64::try_from(ch)?, k)?;
            if s > ch {
                bail!("--subscriptions {s} must be at most --channels {ch}");
            }
            let per = size("channels-per-event", *channels_per_event, 100, false)?;
            if per > ch {
                bail!("--channels-per-event {per} must be at most --channels {ch}");
            }
            let d = size("duration", *duration, 120, k)?;
            let mut args = strings(&["pusher_fanout", "--clients", &c.to_string(), "--rate", &r.to_string()]);
            args.extend(strings(&["--channels", &ch.to_string(), "--subscriptions", &s.to_string()]));
            args.extend(strings(&["--mode", mode, "--channels-per-event", &per.to_string(), "-d", &format!("{d}s")]));
            let p = params(&[
                ("clients", c.to_string()),
                ("rate", r.to_string()),
                ("channels", ch.to_string()),
                ("subscriptions", s.to_string()),
                ("mode", mode.clone()),
                ("channels_per_event", per.to_string()),
                ("duration_seconds", d.to_string()),
            ]);
            (p, args)
        }
        StressCmd::Churn {
            clients,
            churners,
            streams,
            churner_subscriptions,
            rate,
            churn_rate,
            reconnect_rate,
            duration,
            ..
        } => {
            let c = size("clients", *clients, 5000, k)?;
            let ch = u64::try_from(*churners).map_err(|_| anyhow::anyhow!("--churners {churners}: must be >= 0"))?;
            if ch >= c {
                bail!("--churners {ch} must be below --clients {c}");
            }
            let st = size("streams", *streams, 10_000, k)?;
            let cs = size("churner-subscriptions", *churner_subscriptions, 500, k)?;
            if cs >= st {
                bail!("--churner-subscriptions {cs} must be below --streams {st}");
            }
            let r = size("rate", *rate, 5000, k)?;
            let cr = size("churn-rate", *churn_rate, 5000, k)?;
            let rr = u64::try_from(*reconnect_rate).map_err(|_| anyhow::anyhow!("--reconnect-rate: must be >= 0"))?;
            if rr > 500 && !k {
                bail!("--reconnect-rate {rr} is above the maximum 500; pass --i-know to raise it");
            }
            if rr > cr {
                bail!("--reconnect-rate {rr} must be at most --churn-rate {cr}");
            }
            let d = size("duration", *duration, 120, k)?;
            let mut args = strings(&["churn", "--clients", &c.to_string(), "--churners", &ch.to_string()]);
            args.extend(strings(&["--streams", &st.to_string(), "--churner-subscriptions", &cs.to_string()]));
            args.extend(strings(&["--rate", &r.to_string(), "--churn-rate", &cr.to_string()]));
            args.extend(strings(&["--reconnect-rate", &rr.to_string(), "-d", &format!("{d}s")]));
            let p = params(&[
                ("clients", c.to_string()),
                ("churners", ch.to_string()),
                ("streams", st.to_string()),
                ("churner_subscriptions", cs.to_string()),
                ("rate", r.to_string()),
                ("churn_rate", cr.to_string()),
                ("reconnect_rate", rr.to_string()),
                ("duration_seconds", d.to_string()),
            ]);
            (p, args)
        }
        _ => unreachable!(),
    };
    bench_args.extend(["--sut".to_owned(), "/stress/bin/cabby".to_owned(), "--non-interactive".to_owned()]);
    for a in &run.server_arg {
        bench_args.push(format!("--server-arg={a}"));
    }
    let mut params = params;
    if !run.server_arg.is_empty() {
        params.insert("server_args".into(), run.server_arg.join(" "));
    }
    let sysctls = match scenario {
        "timers" | "disconnect" => SMALL_BUFFERS.iter().map(|s| (*s).to_owned()).collect(),
        _ => Vec::new(),
    };
    Ok((Plan { scenario, params, bench_args, limits, sysctls }, run.clone()))
}

/// The `docker run` arguments of a scenario container (after `docker`).
pub fn run_args(plan: &Plan, name: &str, image: &str, bin: &Path, out: &Path) -> Vec<String> {
    let l = &plan.limits;
    let mut a = strings(&["run", "--name", name, "--network", "none", "--init=false"]);
    a.extend(l.docker_flags());
    for s in &plan.sysctls {
        a.extend(["--sysctl".to_owned(), s.clone()]);
    }
    a.extend([
        "-v".into(),
        format!("{}:/stress/bin:ro", bin.display()),
        "-v".into(),
        format!("{}:/out", out.display()),
        image.to_owned(),
        // The guard is the container's first process.
        "/stress/bin/cabby-bench".into(),
        "guard".into(),
        "--max-threads".into(),
        l.max_threads.to_string(),
        "--max-rss-mb".into(),
        l.max_rss_mb.to_string(),
        "--interval".into(),
        format!("{}ms", l.interval_ms),
        // Before the host-side timeout, so the guard writes its report.
        "--timeout".into(),
        format!("{}s", inner_timeout(l.timeout_seconds)),
        "--out".into(),
        "/out/guard.json".into(),
        "--samples".into(),
        "/out/samples.csv".into(),
        "--".into(),
        "/stress/bin/cabby-bench".into(),
    ]);
    a.extend(plan.bench_args.iter().cloned());
    a
}

/// The guard's own timeout: a little before the host kills the container.
fn inner_timeout(timeout: u64) -> u64 {
    timeout.saturating_sub((timeout / 20).clamp(1, 30)).max(1)
}

/// The builder image's tag: `cabby-stress:<first 12 hex of the Dockerfile's SHA-256>`.
pub fn image_tag(dockerfile: &[u8]) -> String {
    format!("{PREFIX}:{}", &hex(&Sha256::digest(dockerfile))[..12])
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The shell script a builder container runs. A patched build copies the source
/// (without `target/`, `.git` and the reference checkout) and applies the patch
/// to the copy, in `/build/patched-src` (the build cache: on Linux the builder
/// runs as the invoking user, who cannot write to `/`). The files the patch
/// changed get the patch file's modification time, so the next build of the same
/// patch (its own target directory) finds them unchanged and builds
/// incrementally instead of recompiling the crates they belong to.
pub fn build_script(target_dir: &str, patched: bool) -> String {
    let cargo = format!(
        "cargo build --release --locked -p cabby-server -p cabby-bench --bin cabby --bin cabby-bench --target-dir {target_dir}"
    );
    if patched {
        format!(
            "set -eu; rm -rf /build/patched-src; mkdir -p /build/patched-src; cd /src; \
             tar --exclude=./target --exclude=./.git --exclude=./compat/reference -cf - . | tar -xf - -C /build/patched-src; \
             cd /build/patched-src; touch /build/patched-src.mark; patch -p1 --forward < /patch/source.diff; \
             find . -newer /build/patched-src.mark -type f -exec touch -r /patch/source.diff {{}} +; {cargo}"
        )
    } else {
        format!("set -eu; cd /src; {cargo}")
    }
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// Docker must answer; otherwise nothing runs (never on the host instead).
pub fn require_docker() -> Result<()> {
    require_docker_at("docker")
}

fn require_docker_at(docker: &str) -> Result<()> {
    let out = Command::new(docker).args(["version", "--format", "{{.Server.Version}}"]).stdin(Stdio::null()).output();
    match out {
        Ok(o) if o.status.success() => Ok(()),
        Ok(o) => bail!(
            "Docker is not available ({}): stress scenarios run only inside a container with limits, never on the host",
            String::from_utf8_lossy(&o.stderr).trim()
        ),
        Err(e) => bail!(
            "Docker is not available ({e}): stress scenarios run only inside a container with limits, never on the host"
        ),
    }
}

fn docker(args: &[&str]) -> Result<std::process::Output> {
    Command::new("docker")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .with_context(|| format!("docker {}", args.join(" ")))
}

/// Builds the builder image unless it exists. The Dockerfile goes on stdin, so the
/// build has no context.
fn ensure_image(dry_run: bool) -> Result<String> {
    let dockerfile = std::fs::read(root().join(DOCKERFILE)).with_context(|| format!("reading {DOCKERFILE}"))?;
    let tag = image_tag(&dockerfile);
    if dry_run {
        println!("docker build -t {tag} - < {DOCKERFILE}   (unless the image exists)");
        return Ok(tag);
    }
    if docker(&["image", "inspect", &tag])?.status.success() {
        return Ok(tag);
    }
    println!("stress: building the builder image {tag}");
    let mut child = Command::new("docker")
        .args(["build", "-q", "-t", &tag, "-"])
        .stdin(Stdio::piped())
        .spawn()
        .context("docker build")?;
    {
        use std::io::Write;
        let mut stdin = child.stdin.take().context("docker build stdin")?;
        stdin.write_all(&dockerfile)?;
    }
    if !child.wait()?.success() {
        bail!("docker build of {tag} failed");
    }
    Ok(tag)
}

/// Waits for `child` until `timeout`; then kills the container `name`.
/// Returns the exit code (None when killed or by signal) and whether it timed out.
fn wait_container(child: &mut std::process::Child, name: &str, timeout: Duration) -> Result<(Option<i32>, bool)> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok((status.code(), false));
        }
        if Instant::now() >= deadline {
            eprintln!("stress: {name} passed its wall-clock limit of {}s; killing it", timeout.as_secs());
            let _ = docker(&["kill", name]);
            // And the docker client, should it not return.
            let _ = child.kill();
            let status = child.wait()?;
            return Ok((status.code(), true));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Builds `cabby` and `cabby-bench` for Linux; returns the binaries' directory, the
/// build's name (`base` or `patch-<hash>`) and the patch's hash.
fn build(image: &str, patch: Option<&Path>, dry_run: bool) -> Result<(PathBuf, String, Option<String>, f64)> {
    let root = root();
    let cache = root.join("target/stress-build");
    let (variant, patch_hash) = match patch {
        Some(p) => {
            let text = std::fs::read(p).with_context(|| format!("reading {}", p.display()))?;
            let h = hex(&Sha256::digest(&text));
            (format!("patch-{}", &h[..12]), Some(h))
        }
        None => ("base".to_owned(), None),
    };
    let limits = LimitArgs::default().validate()?;
    let name = format!("{PREFIX}-build-{}", now_secs());
    let mut a = strings(&["run", "--rm", "--name", &name]);
    a.extend(limits.docker_flags());
    a.extend(strings(&["-e", "CARGO_HOME=/build/cargo-home", "-e", "CARGO_BUILD_JOBS=8"]));
    if let Some(uid) = host_user()? {
        a.extend(["--user".to_owned(), uid, "-e".to_owned(), "HOME=/build".to_owned()]);
    }
    a.extend(["-v".into(), format!("{}:/src:ro", root.display()), "-v".into(), format!("{}:/build", cache.display())]);
    if let Some(p) = patch {
        let p = p.canonicalize().with_context(|| format!("{}", p.display()))?;
        a.extend(["-v".into(), format!("{}:/patch/source.diff:ro", p.display())]);
    }
    a.extend([image.to_owned(), "sh".into(), "-c".into(), build_script(&format!("/build/{variant}"), patch.is_some())]);
    let bin = cache.join(&variant).join("release");
    if dry_run {
        println!("docker {}", a.join(" "));
        return Ok((bin, variant, patch_hash, 0.0));
    }
    std::fs::create_dir_all(cache.join("cargo-home"))?;
    println!("stress: building {variant} (cabby, cabby-bench) in {name}");
    let start = Instant::now();
    let mut child = Command::new("docker").args(&a).stdin(Stdio::null()).spawn().context("docker run (build)")?;
    let (code, timed_out) = wait_container(&mut child, &name, BUILD_TIMEOUT)?;
    if timed_out || code != Some(0) {
        bail!("the build failed (exit {code:?}{})", if timed_out { ", timed out" } else { "" });
    }
    let secs = start.elapsed().as_secs_f64();
    println!("stress: build {variant}: {secs:.1}s");
    Ok((bin, variant, patch_hash, secs))
}

/// On Linux, the build runs as the invoking user so the cache stays theirs
/// (Docker Desktop maps file ownership by itself).
fn host_user() -> Result<Option<String>> {
    if !cfg!(target_os = "linux") {
        return Ok(None);
    }
    let id = |flag: &str| -> Result<String> {
        Ok(String::from_utf8(Command::new("id").arg(flag).output()?.stdout)?.trim().to_owned())
    };
    Ok(Some(format!("{}:{}", id("-u")?, id("-g")?)))
}

fn git(args: &[&str]) -> String {
    Command::new("git")
        .args(args)
        .current_dir(root())
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_default()
}

/// `cargo xtask stress ...`.
pub fn main(cmd: StressCmd) -> Result<()> {
    match cmd {
        StressCmd::Compare { a, b } => {
            print!("{}", report::compare(&report::read(&a)?, &report::read(&b)?));
            Ok(())
        }
        StressCmd::Build { source_patch } => {
            require_docker()?;
            let image = ensure_image(false)?;
            build(&image, source_patch.as_deref(), false).map(|_| ())
        }
        StressCmd::Clean => clean(),
        scenario => run_scenario(&scenario),
    }
}

fn clean() -> Result<()> {
    require_docker()?;
    let names = docker(&["ps", "-a", "--filter", &format!("name=^{PREFIX}-"), "--format", "{{.Names}}"])?;
    for n in String::from_utf8_lossy(&names.stdout).lines().filter(|n| n.starts_with(&format!("{PREFIX}-"))) {
        println!("removing container {n}");
        let _ = docker(&["rm", "-f", n]);
    }
    let images = docker(&["image", "ls", PREFIX, "--format", "{{.Repository}}:{{.Tag}}"])?;
    for i in String::from_utf8_lossy(&images.stdout).lines().filter(|i| i.starts_with(&format!("{PREFIX}:"))) {
        println!("removing image {i}");
        let _ = docker(&["image", "rm", i]);
    }
    Ok(())
}

fn run_scenario(cmd: &StressCmd) -> Result<()> {
    let (plan, run) = plan(cmd)?;
    if !run.dry_run {
        require_docker()?;
    }
    let image = ensure_image(run.dry_run)?;
    let (bin, build_name, patch_hash, build_seconds) = build(&image, run.source_patch.as_deref(), run.dry_run)?;
    let started = now_secs();
    let (started_at, stamp) = report::timestamps(started);
    let base = root().join("target/stress");
    let out = base.join(format!("{stamp}-{}", plan.scenario));
    let name = format!("{PREFIX}-{}-{stamp}", plan.scenario).to_lowercase();
    let args = run_args(&plan, &name, &image, &bin, &out);
    if run.dry_run {
        println!("docker {}", args.join(" "));
        return Ok(());
    }
    std::fs::create_dir_all(&out)?;
    println!(
        "stress: {} in {name} (pids {}, memory {} MiB, cpus {}, timeout {}s; guard: {} threads, {} MiB)",
        plan.scenario,
        plan.limits.pids_limit,
        plan.limits.memory_mb,
        plan.limits.cpus,
        plan.limits.timeout_seconds,
        plan.limits.max_threads,
        plan.limits.max_rss_mb
    );
    let start = Instant::now();
    let mut child = Command::new("docker")
        .args(&args)
        .stdin(Stdio::null())
        .stdout(File::create(out.join("scenario.out"))?)
        .stderr(File::create(out.join("scenario.err"))?)
        .spawn()
        .context("docker run")?;
    let waited = wait_container(&mut child, &name, Duration::from_secs(plan.limits.timeout_seconds));
    let seconds = start.elapsed().as_secs_f64();
    // Whatever happened, the container goes.
    let state = docker(&["inspect", "-f", "{{.State.ExitCode}} {{.State.OOMKilled}}", &name]);
    let _ = docker(&["rm", "-f", &name]);
    let (_, timed_out) = waited?;
    let state = state.map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned()).unwrap_or_default();
    let mut parts = state.split_whitespace();
    let container_exit = parts.next().and_then(|c| c.parse::<i64>().ok());
    let oom_killed = parts.next() == Some("true");

    let summary = report::parse_summary(&std::fs::read_to_string(out.join("scenario.out")).unwrap_or_default());
    let guard: serde_json::Value = std::fs::read_to_string(out.join("guard.json"))
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or(serde_json::Value::Null);
    let scenario_exit = guard
        .get("scenario_exit")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<i64>().ok())
        .or(if guard.is_null() { container_exit } else { None });
    let patch = run.source_patch.as_ref().map(|p| p.display().to_string());
    let r = Report {
        schema: report::SCHEMA,
        scenario: plan.scenario.to_owned(),
        label: run.label.clone(),
        started_at,
        params: plan.params.clone(),
        limits: plan.limits.clone(),
        source: report::Source {
            commit: git(&["rev-parse", "HEAD"]),
            dirty: !git(&["status", "--porcelain", "--untracked-files=no"]).is_empty(),
            patch,
            patch_sha256: patch_hash,
            build: build_name,
            build_seconds: (build_seconds * 10.0).round() / 10.0,
        },
        server: report::server(&guard, &summary),
        load: report::load(plan.scenario, &summary, scenario_exit),
        run: report::run(&guard, timed_out, container_exit, oom_killed, seconds),
        summary,
    };
    let mut r = r;
    if plan.scenario == "idle"
        && let Some(n) = plan.params.get("connections").and_then(|c| c.parse().ok())
    {
        r.server.rss_per_connection_kib = report::per_connection_kib(r.server.peak_rss_mb, &r.summary, n);
    }
    let path = base.join(format!("{stamp}-{}.json", plan.scenario));
    std::fs::write(&path, serde_json::to_string_pretty(&r)? + "\n")?;
    for line in report::print_lines(&r) {
        println!("{line}");
    }
    let err = std::fs::read_to_string(out.join("scenario.err")).unwrap_or_default();
    for line in err.lines().filter(|l| l.starts_with("cabby-bench guard")) {
        println!("{line}");
    }
    if guard.is_null() {
        println!("stress: no guard report (see {})", out.join("scenario.err").display());
    }
    println!("report: {}", path.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        cmd: StressCmd,
    }

    fn parse(args: &[&str]) -> Result<Plan> {
        let cli = Cli::try_parse_from(std::iter::once("stress").chain(args.iter().copied()))?;
        Ok(plan(&cli.cmd)?.0)
    }

    #[test]
    fn default_plans() {
        let p = parse(&["timers"]).unwrap();
        assert_eq!("timers", p.scenario);
        assert_eq!(
            strings(&[
                "timers",
                "--stalled",
                "300",
                "--readers",
                "10",
                "-d",
                "20s",
                "--fill",
                "40",
                "--payload-bytes",
                "65536",
                "--sut",
                "/stress/bin/cabby",
                "--non-interactive"
            ]),
            p.bench_args
        );
        assert_eq!(SMALL_BUFFERS.len(), p.sysctls.len(), "small TCP buffers for stalled clients");
        let p = parse(&["idle"]).unwrap();
        assert_eq!("stress_publications -c 2000 -S 100 -s 1 -r 1 -d 10s", p.bench_args[..11].join(" "));
        assert!(p.sysctls.is_empty());
        let p = parse(&["fanout"]).unwrap();
        assert_eq!("stress_publications -c 1000 -S 100 -s 5 -r 1000 -d 20s", p.bench_args[..11].join(" "));
        let p = parse(&["reconnect"]).unwrap();
        assert!(
            p.bench_args.join(" ").starts_with("reconnect_floods -c 1000 -s 2 --waves 250,500 --wave-interval 10s")
        );
        let p = parse(&["disconnect", "--transport", "sse", "--by", "client", "--server-arg", "--write_timeout=1"])
            .unwrap();
        assert!(
            p.bench_args.join(" ").starts_with("disconnect --stalled 300 --readers 50 --transport sse --by client")
        );
        assert_eq!(Some("--server-arg=--write_timeout=1"), p.bench_args.last().map(String::as_str));
        assert_eq!(Some("client"), p.params.get("by").map(String::as_str));
        let p = parse(&["streams"]).unwrap();
        assert_eq!(
            "streams --streams 20000 --history 3 --presence 500 --hot 200 --readers 200 --rate 1000 --history-rate 100 -d 20s",
            p.bench_args[..17].join(" ")
        );
        assert!(p.sysctls.is_empty());
        let p = parse(&["pusher", "--mode", "multi"]).unwrap();
        assert_eq!(
            "pusher_fanout --clients 1000 --rate 1000 --channels 100 --subscriptions 5 --mode multi --channels-per-event 5 -d 20s",
            p.bench_args[..15].join(" ")
        );
        assert_eq!(Some("multi"), p.params.get("mode").map(String::as_str));
        let p = parse(&["churn"]).unwrap();
        assert_eq!(
            "churn --clients 1000 --churners 200 --streams 50 --churner-subscriptions 5 --rate 1000 --churn-rate 500 --reconnect-rate 20 -d 20s",
            p.bench_args[..17].join(" ")
        );
        assert_eq!(Some(&"/stress/bin/cabby".to_owned()), p.bench_args.get(18));
    }

    /// The limits of the `streams`, `pusher` and `churn` scenarios.
    #[test]
    fn new_scenario_limits() {
        for args in [
            &["streams", "--streams", "200001"][..],
            &["streams", "--history", "21"],
            &["streams", "--presence", "5001", "--streams", "100000"],
            &["streams", "--readers", "2001"],
            &["streams", "--rate", "5001"],
            &["streams", "--history-rate", "2001"],
            &["streams", "--duration", "121"],
            &["pusher", "--clients", "5001"],
            &["pusher", "--rate", "5001"],
            &["pusher", "--duration", "121"],
            &["churn", "--clients", "5001"],
            &["churn", "--churn-rate", "5001"],
            &["churn", "--reconnect-rate", "501", "--churn-rate", "1000"],
            &["churn", "--rate", "5001"],
            &["churn", "--duration", "121"],
        ] {
            let e = parse(args).unwrap_err().to_string();
            assert!(e.contains("pass --i-know"), "{args:?}: {e}");
            let mut with: Vec<&str> = args.to_vec();
            with.push("--i-know");
            assert!(parse(&with).is_ok(), "{with:?}");
        }
        assert!(parse(&["streams", "--streams", "600"]).is_err(), "hot and presence streams must fit");
        assert!(parse(&["streams", "--rate", "0"]).is_err());
        assert!(parse(&["pusher", "--subscriptions", "6", "--channels", "5"]).is_err());
        assert!(parse(&["pusher", "--channels-per-event", "101", "--channels", "200", "--i-know"]).is_err());
        assert!(parse(&["pusher", "--mode", "fan"]).is_err());
        assert!(parse(&["churn", "--churners", "1000"]).is_err());
        assert!(parse(&["churn", "--churner-subscriptions", "50"]).is_err());
        assert!(parse(&["churn", "--reconnect-rate", "600"]).is_err());
        assert!(parse(&["churn", "--churners", "-1"]).is_err());
        assert!(
            parse(&["churn", "--streams", "8", "--pids-limit", "8192"]).unwrap_err().to_string().contains("--i-know")
        );
    }

    #[test]
    fn sizes_above_the_maximum_need_i_know() {
        for args in [
            &["idle", "--connections", "20001"][..],
            &["fanout", "--clients", "5001"],
            &["fanout", "--rate", "5001"],
            &["fanout", "--duration", "121"],
            &["reconnect", "--clients", "5001"],
            &["timers", "--stalled", "801"],
            &["timers", "--readers", "101"],
            &["disconnect", "--stalled", "801"],
            &["timers", "--fill", "129"],
            &["disconnect", "--fill-kib", "65"],
        ] {
            let e = parse(args).unwrap_err().to_string();
            assert!(e.contains("pass --i-know"), "{args:?}: {e}");
            let mut with: Vec<&str> = args.to_vec();
            with.push("--i-know");
            assert!(parse(&with).is_ok(), "{with:?}");
        }
        assert!(parse(&["timers", "--stalled", "0", "--i-know"]).is_err());
        assert!(parse(&["fanout", "--subscriptions", "6", "--streams", "5"]).is_err());
        assert!(parse(&["reconnect", "--clients", "100", "--waves", "50,200"]).is_err());
        assert!(parse(&["reconnect", "--waves", "a,b"]).is_err());
        assert!(parse(&["timers", "--pids-limit", "8192"]).unwrap_err().to_string().contains("--i-know"));
    }

    #[test]
    fn the_container_has_every_limit_and_the_guard_first() {
        let p = parse(&["timers", "--max-threads", "1500", "--timeout", "300"]).unwrap();
        let a = run_args(&p, "cabby-stress-timers-x", "cabby-stress:abc", Path::new("/b"), Path::new("/o")).join(" ");
        for part in [
            "run --name cabby-stress-timers-x --network none",
            "--pids-limit 4096 --memory 4096m --memory-swap 4096m --cpus 8 --ulimit nofile=65536:65536",
            "-v /b:/stress/bin:ro -v /o:/out cabby-stress:abc /stress/bin/cabby-bench guard --max-threads 1500 --max-rss-mb 2048",
            "--interval 100ms --timeout 285s --out /out/guard.json --samples /out/samples.csv -- /stress/bin/cabby-bench timers",
            "--sysctl net.ipv4.tcp_wmem=4096 16384 65536 --sysctl net.ipv4.tcp_rmem=4096 16384 65536",
        ] {
            assert!(a.contains(part), "{part:?} not in {a}");
        }
        assert!(!a.contains("--rm"), "the container is inspected after the run");
    }

    /// Without Docker the command fails, and says it does not fall back to the host.
    #[test]
    fn no_docker_no_run() {
        let e = require_docker_at("/nonexistent/docker").unwrap_err().to_string();
        assert!(e.starts_with("Docker is not available") && e.contains("never on the host"), "{e}");
        // A Docker client without a daemon answers with an error.
        let e = require_docker_at("false").unwrap_err().to_string();
        assert!(e.contains("never on the host"), "{e}");
    }

    /// The host-side wall-clock limit: the container is killed, and so is the
    /// client process waiting for it.
    #[test]
    fn a_run_past_its_wall_clock_limit_is_killed() {
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let start = Instant::now();
        let (code, timed_out) =
            wait_container(&mut child, "cabby-stress-test-nonexistent", Duration::from_millis(300)).unwrap();
        assert!(timed_out);
        assert_eq!(None, code, "killed by a signal");
        assert!(start.elapsed() < Duration::from_secs(10), "{:?}", start.elapsed());
    }

    #[test]
    fn inner_timeouts() {
        assert_eq!(570, inner_timeout(600));
        assert_eq!(1770, inner_timeout(1800));
        assert_eq!(57, inner_timeout(60));
        assert_eq!(1, inner_timeout(1));
    }

    #[test]
    fn builds() {
        assert_eq!("cabby-stress:".len() + 12, image_tag(b"FROM x").len(), "the tag names the Dockerfile's hash");
        assert_ne!(image_tag(b"FROM x"), image_tag(b"FROM y"));
        let s = build_script("/build/base", false);
        assert!(s.contains("cd /src;") && s.contains("--locked") && s.contains("--target-dir /build/base"), "{s}");
        let s = build_script("/build/patch-abc", true);
        assert!(s.contains("patch -p1 --forward < /patch/source.diff") && s.contains("cd /build/patched-src;"), "{s}");
        assert!(!s.contains(" /work"), "nothing outside the build cache is written: {s}");
        assert!(s.contains("-exec touch -r /patch/source.diff {} +;"), "patched files keep a stable time: {s}");
        assert!(s.contains("--exclude=./target"), "{s}");
    }

    #[test]
    fn every_container_is_named_for_cleanup() {
        let p = parse(&["idle"]).unwrap();
        let a = run_args(&p, &format!("{PREFIX}-idle-1"), "img", Path::new("/b"), Path::new("/o"));
        assert!(a[2].starts_with("cabby-stress-"));
    }
}
