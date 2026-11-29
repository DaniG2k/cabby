//! The report of a stress run (`target/stress/<timestamp>-<scenario>.json`) and the
//! comparison of two reports.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::limits::Limits;

/// Version of the report's shape.
pub const SCHEMA: u32 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub schema: u32,
    pub scenario: String,
    /// A free-form name for the run (`--label`).
    pub label: Option<String>,
    /// UTC, `YYYY-MM-DDTHH:MM:SSZ`.
    pub started_at: String,
    /// The scenario's sizes, as given on the command line or by default.
    pub params: BTreeMap<String, String>,
    pub limits: Limits,
    pub source: Source,
    pub server: Server,
    pub load: Load,
    pub run: Run,
    /// Every `key=value` line the load generator printed.
    pub summary: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Source {
    pub commit: String,
    /// The working tree had uncommitted changes to tracked files.
    pub dirty: bool,
    /// `--source-patch`: the patch the binaries were built with, and its SHA-256.
    pub patch: Option<String>,
    pub patch_sha256: Option<String>,
    /// `base`, or `patch-<hash>` for a patched build.
    pub build: String,
    pub build_seconds: f64,
}

/// The server process, as the guard sampled it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Server {
    pub peak_threads: u64,
    pub peak_rss_mb: f64,
    pub peak_fds: u64,
    pub cpu_seconds: f64,
    pub samples: u64,
    /// `stopped`, `killed`, `exited_early`, `killed_by_guard` or `unknown`.
    pub exit: String,
    /// The exit code, `signal <n>` or `unknown`.
    pub exit_status: String,
    /// `idle`: (peak RSS - RSS before the clients connected) / connections.
    #[serde(default)]
    pub rss_per_connection_kib: Option<f64>,
    /// The most threads seen with each thread name; `cabby-node-task` is the
    /// task pool, `cabby-command` the command pool.
    #[serde(default)]
    pub peak_threads_by_name: BTreeMap<String, u64>,
}

/// What the load generator measured.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Load {
    /// Which latency the percentiles are (`latency`, `healthy`, `close_latency`; see
    /// [`load`]).
    pub latency: String,
    pub latency_p50_ms: Option<f64>,
    pub latency_p95_ms: Option<f64>,
    pub latency_p99_ms: Option<f64>,
    /// p99.9 (`streams`, `pusher`, `churn`).
    #[serde(default)]
    pub latency_p999_ms: Option<f64>,
    pub latency_max_ms: Option<f64>,
    /// The worst and the median p99 of the ten 100 ms phases of a second
    /// (`streams`, `pusher`, `churn`): a pause that comes back once a second
    /// raises the worst one.
    #[serde(default)]
    pub phase_p99_worst_ms: Option<f64>,
    #[serde(default)]
    pub phase_p99_median_ms: Option<f64>,
    /// Server CPU seconds over the measured window only (`streams`, `pusher`,
    /// `churn`; `server.cpu_seconds` covers the whole run).
    #[serde(default)]
    pub window_cpu_seconds: Option<f64>,
    pub delivered: Option<u64>,
    pub expected: Option<u64>,
    /// The load generator's exit code (0: clean; see the scenario's docs).
    pub exit_code: Option<i64>,
}

/// How the run ended.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Run {
    /// The guard stopped the run: `threads`, `rss_bytes` or `timeout_seconds`.
    pub ceiling: Option<String>,
    pub ceiling_value: Option<f64>,
    pub ceiling_limit: Option<f64>,
    pub ceiling_at_seconds: Option<f64>,
    /// The container passed the host-side wall-clock limit and was killed.
    pub timed_out: bool,
    pub container_exit_code: Option<i64>,
    pub oom_killed: bool,
    pub oom_kills: u64,
    pub peak_container_pids: u64,
    pub peak_container_memory_mb: f64,
    pub seconds: f64,
}

/// `key=value` lines; other lines are skipped.
pub fn parse_summary(text: &str) -> BTreeMap<String, String> {
    text.lines()
        .filter_map(|l| {
            let (k, v) = l.split_once('=')?;
            (!k.is_empty() && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
                .then(|| (k.to_owned(), v.trim().to_owned()))
        })
        .collect()
}

fn num(summary: &BTreeMap<String, String>, key: &str) -> Option<f64> {
    summary.get(key)?.parse().ok()
}

fn int(summary: &BTreeMap<String, String>, key: &str) -> Option<u64> {
    num(summary, key).filter(|v| *v >= 0.0).map(|v| v as u64)
}

/// The load figures of `scenario`'s summary.
///
/// * `idle`: clients set up of all clients; the latency of the one broadcast a
///   second.
/// * `fanout`: deliveries counted by message id (missing ones were never received).
/// * `reconnect`: clients that reconnected of those the waves dropped; the time a
///   client took to be healthy again (`healthy_*`).
/// * `timers`: stamped broadcasts the readers received; their delivery latency.
/// * `disconnect`: readers that saw their connection end; the time from the
///   disconnect to that (`close_latency_*`).
/// * `streams`, `pusher`, `churn`: broadcasts the readers received; their delivery
///   latency, with p99.9, the worst and median phase p99, and the server CPU over
///   the load (`server_cpu_seconds`).
pub fn load(scenario: &str, summary: &BTreeMap<String, String>, exit_code: Option<i64>) -> Load {
    let latency = match scenario {
        "reconnect" => "healthy",
        "disconnect" => "close_latency",
        _ => "latency",
    };
    let q = |label: &str| num(summary, &format!("{latency}_{label}_ms"));
    let (delivered, expected) = match scenario {
        "idle" => {
            let complete = int(summary, "clients_complete");
            (complete, complete.map(|c| c + int(summary, "clients_short").unwrap_or(0)))
        }
        "fanout" => {
            let received = int(summary, "latency_count");
            let missing = int(summary, "messages_missing_ids").unwrap_or(0);
            (received, received.map(|r| r + missing))
        }
        "reconnect" => {
            let dropped: u64 = (1..).map_while(|n| int(summary, &format!("wave_{n}_dropped"))).sum();
            (int(summary, "reconnects"), int(summary, "waves_fired").map(|_| dropped))
        }
        _ => (int(summary, "delivered"), int(summary, "expected")),
    };
    Load {
        latency: latency.to_owned(),
        latency_p50_ms: q("p50"),
        latency_p95_ms: q("p95"),
        latency_p99_ms: q("p99"),
        latency_p999_ms: q("p999"),
        latency_max_ms: q("max"),
        phase_p99_worst_ms: num(summary, &format!("{latency}_phase_p99_worst_ms")),
        phase_p99_median_ms: num(summary, &format!("{latency}_phase_p99_median_ms")),
        window_cpu_seconds: match scenario {
            "streams" | "pusher" | "churn" => num(summary, "server_cpu_seconds"),
            _ => None,
        },
        delivered,
        expected,
        exit_code,
    }
}

const MIB: f64 = (1u64 << 20) as f64;

/// The server figures from the guard's JSON report and the load generator's summary.
pub fn server(guard: &Value, summary: &BTreeMap<String, String>) -> Server {
    let u = |k: &str| guard.get(k).and_then(Value::as_u64).unwrap_or(0);
    let f = |k: &str| guard.get(k).and_then(Value::as_f64).unwrap_or(0.0);
    let stopped = guard.get("stopped").is_some_and(|s| !s.is_null());
    let (exit, exit_status) = match (summary.get("server_exit"), summary.get("server_exit_status")) {
        (Some(e), Some(s)) => (e.clone(), s.clone()),
        _ if stopped => ("killed_by_guard".to_owned(), "signal 9".to_owned()),
        _ => ("unknown".to_owned(), "unknown".to_owned()),
    };
    Server {
        peak_threads: u("peak_threads"),
        peak_rss_mb: round1(u("peak_rss_bytes") as f64 / MIB),
        peak_fds: u("peak_fds"),
        cpu_seconds: round2(f("cpu_seconds")),
        samples: u("samples"),
        exit,
        exit_status,
        rss_per_connection_kib: None,
        peak_threads_by_name: guard
            .get("peak_threads_by_name")
            .and_then(Value::as_object)
            .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_u64()?))).collect())
            .unwrap_or_default(),
    }
}

/// Thread name of the task pool's workers.
pub const TASK_POOL_THREAD: &str = "cabby-node-task";

/// `idle`'s memory per connection: the guard's peak RSS less the RSS before the
/// clients connected (`baseline_server_rss_mb`), per connection, in KiB.
pub fn per_connection_kib(peak_rss_mb: f64, summary: &BTreeMap<String, String>, connections: u64) -> Option<f64> {
    let baseline = num(summary, "baseline_server_rss_mb")?;
    (connections > 0 && peak_rss_mb > baseline).then(|| round1((peak_rss_mb - baseline) * 1024.0 / connections as f64))
}

/// How the run ended, from the guard's JSON and the container's state.
pub fn run(guard: &Value, timed_out: bool, container_exit_code: Option<i64>, oom_killed: bool, seconds: f64) -> Run {
    let stop = guard.get("stopped").filter(|s| !s.is_null());
    let sf = |k: &str| stop.and_then(|s| s.get(k)).and_then(Value::as_f64);
    Run {
        ceiling: stop.and_then(|s| s.get("reason")).and_then(Value::as_str).map(str::to_owned),
        ceiling_value: sf("value"),
        ceiling_limit: sf("limit"),
        ceiling_at_seconds: sf("at_seconds"),
        timed_out,
        container_exit_code,
        oom_killed,
        oom_kills: guard.get("oom_kills").and_then(Value::as_u64).unwrap_or(0),
        peak_container_pids: guard.get("peak_container_pids").and_then(Value::as_u64).unwrap_or(0),
        peak_container_memory_mb: round1(
            guard.get("peak_container_memory_bytes").and_then(Value::as_u64).unwrap_or(0) as f64 / MIB,
        ),
        seconds: round2(seconds),
    }
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// UTC civil time of `secs` since the Unix epoch: `(y, m, d, hh, mm, ss)`.
pub fn civil(secs: u64) -> (i64, u32, u32, u32, u32, u32) {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Howard Hinnant's days-to-civil algorithm.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d, (rem / 3600) as u32, (rem / 60 % 60) as u32, (rem % 60) as u32)
}

/// `YYYY-MM-DDTHH:MM:SSZ` and the file-name form `YYYYMMDDTHHMMSSZ`.
pub fn timestamps(secs: u64) -> (String, String) {
    let (y, mo, d, h, mi, s) = civil(secs);
    (format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z"), format!("{y:04}{mo:02}{d:02}T{h:02}{mi:02}{s:02}Z"))
}

/// The lines a terminal summary of `r` prints.
pub fn print_lines(r: &Report) -> Vec<String> {
    let mut lines = vec![
        format!(
            "scenario {}{}  commit {}{}  build {}",
            r.scenario,
            r.label.as_ref().map(|l| format!(" ({l})")).unwrap_or_default(),
            short(&r.source.commit),
            if r.source.dirty { " (dirty)" } else { "" },
            r.source.build
        ),
        format!("params   {}", r.params.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(" ")),
        format!(
            "limits   pids {} memory {} MiB cpus {} nofile {} timeout {}s; guard threads {} rss {} MiB",
            r.limits.pids_limit,
            r.limits.memory_mb,
            r.limits.cpus,
            r.limits.nofile,
            r.limits.timeout_seconds,
            r.limits.max_threads,
            r.limits.max_rss_mb
        ),
    ];
    for (name, a) in rows(r) {
        lines.push(format!("  {name:<24} {a}"));
    }
    let mut names: Vec<(&String, &u64)> = r.server.peak_threads_by_name.iter().collect();
    names.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
    if !names.is_empty() {
        let top: Vec<String> = names.iter().take(5).map(|(n, c)| format!("{n} {c}")).collect();
        lines.push(format!("  {:<24} {}", "peak threads by name", top.join(", ")));
    }
    lines
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

fn opt(v: Option<f64>) -> String {
    v.map_or("-".to_owned(), |v| format!("{v}"))
}

fn opt_u(v: Option<u64>) -> String {
    v.map_or("-".to_owned(), |v| v.to_string())
}

/// The compared figures of a report, in order.
fn rows(r: &Report) -> Vec<(&'static str, String)> {
    let ceiling = match (&r.run.ceiling, r.run.ceiling_value, r.run.ceiling_limit) {
        (Some(c), _, _) if c == "signal" => "signal".to_owned(),
        (Some(c), Some(v), Some(l)) => format!("{c} {v} > {l}"),
        (Some(c), _, _) => c.clone(),
        (None, ..) => "no".to_owned(),
    };
    vec![
        ("peak threads", r.server.peak_threads.to_string()),
        (
            "peak task pool threads",
            r.server.peak_threads_by_name.get(TASK_POOL_THREAD).map_or("-".to_owned(), u64::to_string),
        ),
        ("peak RSS (MiB)", format!("{}", r.server.peak_rss_mb)),
        ("peak fds", r.server.peak_fds.to_string()),
        ("RSS per connection (KiB)", r.server.rss_per_connection_kib.map_or("-".to_owned(), |v| format!("{v}"))),
        ("server CPU (s)", format!("{}", r.server.cpu_seconds)),
        ("latency", r.load.latency.clone()),
        ("latency p50 (ms)", opt(r.load.latency_p50_ms)),
        ("latency p95 (ms)", opt(r.load.latency_p95_ms)),
        ("latency p99 (ms)", opt(r.load.latency_p99_ms)),
        ("latency p99.9 (ms)", opt(r.load.latency_p999_ms)),
        ("latency max (ms)", opt(r.load.latency_max_ms)),
        ("worst phase p99 (ms)", opt(r.load.phase_p99_worst_ms)),
        ("median phase p99 (ms)", opt(r.load.phase_p99_median_ms)),
        ("window server CPU (s)", opt(r.load.window_cpu_seconds)),
        ("delivered", opt_u(r.load.delivered)),
        ("expected", opt_u(r.load.expected)),
        ("stopped by the guard", ceiling),
        ("timed out", r.run.timed_out.to_string()),
        ("OOM killed", (r.run.oom_killed || r.run.oom_kills > 0).to_string()),
        ("peak container pids", r.run.peak_container_pids.to_string()),
        ("peak container MiB", format!("{}", r.run.peak_container_memory_mb)),
        ("server exit", format!("{} ({})", r.server.exit, r.server.exit_status)),
        ("load generator exit", r.load.exit_code.map_or("-".to_owned(), |c| c.to_string())),
    ]
}

fn change(a: &str, b: &str) -> String {
    match (a.parse::<f64>(), b.parse::<f64>()) {
        (Ok(x), Ok(y)) if x == y => "=".to_owned(),
        (Ok(x), Ok(y)) if x != 0.0 => format!("{:+.1}%", (y - x) / x * 100.0),
        (Ok(_), Ok(y)) => format!("{y:+}"),
        _ if a == b => "=".to_owned(),
        _ => "differs".to_owned(),
    }
}

/// The comparison table of two reports.
pub fn compare(a: &Report, b: &Report) -> String {
    let name = |r: &Report| {
        format!(
            "{} {} {} {}{}",
            r.scenario,
            r.started_at,
            short(&r.source.commit),
            r.source.build,
            r.label.as_ref().map(|l| format!(" {l}")).unwrap_or_default()
        )
    };
    let mut out = format!("a: {}\nb: {}\n", name(a), name(b));
    let differing: Vec<String> = a
        .params
        .iter()
        .filter(|(k, v)| b.params.get(*k) != Some(v))
        .map(|(k, v)| format!("{k} {v} -> {}", b.params.get(k).map_or("-", String::as_str)))
        .collect();
    if !differing.is_empty() {
        out.push_str(&format!("parameters differ: {}\n", differing.join(", ")));
    }
    if a.limits != b.limits {
        out.push_str("limits differ\n");
    }
    let lines: Vec<(&str, String, String, String)> = rows(a)
        .into_iter()
        .zip(rows(b))
        .map(|((label, x), (_, y))| {
            let c = change(&x, &y);
            (label, x, y, c)
        })
        .collect();
    let w =
        |f: fn(&(&str, String, String, String)) -> usize, min: usize| lines.iter().map(f).max().unwrap_or(0).max(min);
    let (wa, wb, wc) = (w(|l| l.1.len(), 1), w(|l| l.2.len(), 1), w(|l| l.3.len(), 6));
    out.push_str(&format!("{:<24}  {:>wa$}  {:>wb$}  {:>wc$}\n", "metric", "a", "b", "change"));
    for (label, x, y, c) in &lines {
        out.push_str(&format!("{label:<24}  {x:>wa$}  {y:>wb$}  {c:>wc$}\n"));
    }
    out
}

/// Reads a report file.
pub fn read(path: &std::path::Path) -> Result<Report> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("{} is not a stress report", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stress::limits::LimitArgs;

    const TIMERS_OUT: &str = "stalled_clients=1000\nstalled_connected=1000\nexpected=4000\ndelivered=3990\n\
        latency_count=3990\nlatency_p50_ms=1.50\nlatency_p95_ms=8.00\nlatency_p99_ms=20.00\nlatency_max_ms=2100.00\n\
        peak_server_threads=530\nserver_exit=stopped\nserver_exit_status=0\nnot a key line\n";

    fn guard(stopped: bool) -> Value {
        let stop = if stopped {
            serde_json::json!({"reason": "threads", "value": 2104.0, "limit": 2000.0, "at_seconds": 3.2})
        } else {
            Value::Null
        };
        serde_json::json!({
            "peak_threads": if stopped { 2104 } else { 530 },
            "peak_rss_bytes": 104_857_600u64,
            "peak_fds": 2025,
            "peak_threads_by_name": {"cabby-node-task": if stopped { 2050 } else { 512 }, "cabby": 1},
            "cpu_seconds": 3.456,
            "samples": 210,
            "peak_container_pids": 560,
            "peak_container_memory_bytes": 314_572_800u64,
            "oom_kills": 0,
            "stopped": stop,
        })
    }

    fn report(stopped: bool) -> Report {
        let summary = parse_summary(TIMERS_OUT);
        let none = BTreeMap::new();
        let g = guard(stopped);
        Report {
            schema: SCHEMA,
            scenario: "timers".into(),
            label: stopped.then(|| "uncapped".to_owned()),
            started_at: "2026-11-29T10:00:00Z".into(),
            params: [("stalled".to_owned(), "1000".to_owned())].into(),
            limits: LimitArgs::default().validate().unwrap(),
            source: Source {
                commit: "95f7b244540efe2cbf551b9459e5ed0640034f7e".into(),
                build: "base".into(),
                ..Source::default()
            },
            server: server(&g, if stopped { &none } else { &summary }),
            load: load("timers", &summary, Some(0)),
            run: run(&g, false, Some(if stopped { 3 } else { 0 }), false, 30.0),
            summary,
        }
    }

    #[test]
    fn summary_lines() {
        let s = parse_summary(TIMERS_OUT);
        assert_eq!(Some("1000"), s.get("stalled_clients").map(String::as_str));
        assert!(!s.keys().any(|k| k.contains(' ')));
    }

    #[test]
    fn load_figures_per_scenario() {
        let l = load("timers", &parse_summary(TIMERS_OUT), Some(0));
        assert_eq!((Some(1.5), Some(20.0), Some(2100.0)), (l.latency_p50_ms, l.latency_p99_ms, l.latency_max_ms));
        assert_eq!((Some(3990), Some(4000)), (l.delivered, l.expected));
        let fanout = parse_summary("latency_count=99000\nmessages_missing_ids=1000\nlatency_p50_ms=2.00\n");
        let l = load("fanout", &fanout, Some(1));
        assert_eq!((Some(99_000), Some(100_000), Some(2.0)), (l.delivered, l.expected, l.latency_p50_ms));
        let reconnect = "waves_fired=2\nwave_1_dropped=250\nwave_2_dropped=500\nreconnects=749\nhealthy_p99_ms=7.00\n";
        let l = load("reconnect", &parse_summary(reconnect), None);
        assert_eq!(
            ("healthy", Some(749), Some(750), Some(7.0)),
            (l.latency.as_str(), l.delivered, l.expected, l.latency_p99_ms)
        );
        let l = load("idle", &parse_summary("clients_complete=1990\nclients_short=10\n"), Some(1));
        assert_eq!((Some(1990), Some(2000)), (l.delivered, l.expected));
        assert_eq!("close_latency", load("disconnect", &BTreeMap::new(), None).latency);
        let streams = "latency_p999_ms=9.50\nlatency_phase_p99_worst_ms=4.00\nlatency_phase_p99_median_ms=2.00\n\
            server_cpu_seconds=3.25\nexpected=10\ndelivered=10\n";
        let l = load("streams", &parse_summary(streams), Some(0));
        assert_eq!((Some(9.5), Some(4.0), Some(2.0)), (l.latency_p999_ms, l.phase_p99_worst_ms, l.phase_p99_median_ms));
        assert_eq!((Some(3.25), Some(10), Some(10)), (l.window_cpu_seconds, l.delivered, l.expected));
        assert_eq!(None, load("timers", &parse_summary(streams), Some(0)).window_cpu_seconds);
    }

    #[test]
    fn memory_per_idle_connection() {
        let s = parse_summary("baseline_server_rss_mb=10.0\n");
        assert_eq!(Some(15.4), per_connection_kib(40.0, &s, 2000));
        assert_eq!(None, per_connection_kib(40.0, &BTreeMap::new(), 2000));
        assert_eq!(None, per_connection_kib(9.0, &s, 2000));
    }

    #[test]
    fn server_and_run_from_the_guard() {
        let r = report(false);
        assert_eq!(
            (530, 100.0, 2025, 3.46),
            (r.server.peak_threads, r.server.peak_rss_mb, r.server.peak_fds, r.server.cpu_seconds)
        );
        assert_eq!(("stopped", "0"), (r.server.exit.as_str(), r.server.exit_status.as_str()));
        assert_eq!(Some(&512), r.server.peak_threads_by_name.get(TASK_POOL_THREAD));
        assert_eq!(
            (None, 560, 300.0),
            (r.run.ceiling.clone(), r.run.peak_container_pids, r.run.peak_container_memory_mb)
        );
        let r = report(true);
        assert_eq!(Some("threads"), r.run.ceiling.as_deref());
        assert_eq!((Some(2104.0), Some(2000.0)), (r.run.ceiling_value, r.run.ceiling_limit));
        assert_eq!("killed_by_guard", r.server.exit);
    }

    /// The JSON shape the docs describe: these keys are what `compare` and other
    /// tools read.
    #[test]
    fn report_json_shape() {
        let v = serde_json::to_value(report(true)).unwrap();
        for path in [
            "/schema",
            "/scenario",
            "/params/stalled",
            "/limits/pids_limit",
            "/limits/memory_mb",
            "/limits/cpus",
            "/limits/nofile",
            "/limits/timeout_seconds",
            "/limits/max_threads",
            "/limits/max_rss_mb",
            "/source/commit",
            "/server/peak_threads",
            "/server/peak_rss_mb",
            "/server/peak_fds",
            "/server/peak_threads_by_name/cabby-node-task",
            "/server/cpu_seconds",
            "/server/exit_status",
            "/load/latency_p50_ms",
            "/load/latency_p99_ms",
            "/load/delivered",
            "/load/expected",
            "/run/ceiling",
            "/run/timed_out",
            "/run/oom_killed",
            "/summary/stalled_clients",
        ] {
            assert!(v.pointer(path).is_some(), "{path} missing");
        }
        let back: Report = serde_json::from_value(v).unwrap();
        assert_eq!(report(true), back);
    }

    #[test]
    fn comparison_table() {
        let t = compare(&report(false), &report(true));
        assert!(
            t.starts_with(
                "a: timers 2026-11-29T10:00:00Z 95f7b244540e base\nb: timers 2026-11-29T10:00:00Z 95f7b244540e base uncapped\n"
            ),
            "{t}"
        );
        let line =
            |name: &str| t.lines().find(|l| l.starts_with(name)).unwrap_or_else(|| panic!("{name}: {t}")).to_owned();
        let threads = line("peak threads");
        assert!(threads.contains("530") && threads.contains("2104") && threads.ends_with("+297.0%"), "{threads}");
        assert!(line("peak RSS (MiB)").ends_with('='));
        assert!(line("peak task pool threads").ends_with("+300.4%"), "{t}");
        let guard = line("stopped by the guard");
        assert!(guard.contains("no") && guard.contains("threads 2104 > 2000") && guard.ends_with("differs"), "{guard}");
        assert!(!t.contains("parameters differ") && !t.contains("limits differ"));
    }

    #[test]
    fn utc_timestamps() {
        assert_eq!(("1970-01-01T00:00:00Z".to_owned(), "19700101T000000Z".to_owned()), timestamps(0));
        // 2026-11-29T09:00:42Z (the date of the commit in the fixture).
        assert_eq!("2026-11-29T09:00:42Z", timestamps(1_795_942_842).0);
        assert_eq!("2000-02-29T23:59:59Z", timestamps(951_868_799).0);
    }
}
