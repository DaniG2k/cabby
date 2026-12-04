//! The limits of a stress run and the rules for changing them.
//!
//! Every scenario container gets a pids limit, a memory limit (swap equal to it,
//! so no swap), a CPU limit, a file descriptor limit and a wall-clock timeout.
//! The defaults are also the maximums: a flag may lower a limit; raising one
//! above its maximum needs `--i-know`, and even then the pids and memory limits
//! stay in place (a value of 0 or less is refused). The guard's ceilings (server
//! threads and RSS) must stay below the container's pids and memory limits, so
//! the guard stops a run before the container's limits are reached.

use anyhow::{Result, bail};
use clap::Args;
use serde::{Deserialize, Serialize};

/// Defaults, which are also the maximums without `--i-know`. Docker Desktop's
/// Linux VM on a laptop has about 8 GB and 8 to 18 CPUs: one run uses at most
/// half of its memory and eight CPUs.
pub const PIDS_LIMIT: i64 = 4096;
pub const MEMORY_MB: i64 = 4096;
pub const CPUS: f64 = 8.0;
pub const NOFILE: i64 = 65_536;
pub const TIMEOUT_SECONDS: i64 = 600;
/// The longest run without `--i-know`.
pub const MAX_TIMEOUT_SECONDS: i64 = 1800;
pub const MAX_THREADS: i64 = 2000;
pub const MAX_RSS_MB: i64 = 2048;
pub const INTERVAL_MS: i64 = 100;

/// Limit flags shared by every scenario.
#[derive(Args, Debug, Clone, PartialEq)]
pub struct LimitArgs {
    /// Container pids limit: processes and threads of everything in the container
    /// (maximum 4096 without --i-know; never removed).
    #[arg(long, default_value_t = PIDS_LIMIT, allow_negative_numbers = true)]
    pub pids_limit: i64,
    /// Container memory limit in MiB, swap included (maximum 4096 without --i-know).
    #[arg(long, default_value_t = MEMORY_MB, allow_negative_numbers = true)]
    pub memory_mb: i64,
    /// Container CPU limit (maximum 8 without --i-know).
    #[arg(long, default_value_t = CPUS, allow_negative_numbers = true)]
    pub cpus: f64,
    /// Open file limit of each process in the container (maximum 65536 without --i-know).
    #[arg(long, default_value_t = NOFILE, allow_negative_numbers = true)]
    pub nofile: i64,
    /// Wall-clock limit of the run in seconds; the container is killed after it
    /// (default 600, maximum 1800 without --i-know).
    #[arg(long, default_value_t = TIMEOUT_SECONDS, allow_negative_numbers = true)]
    pub timeout: i64,
    /// Guard ceiling: stop the run when the server has more threads than this
    /// (default 2000; below --pids-limit).
    #[arg(long, default_value_t = MAX_THREADS, allow_negative_numbers = true)]
    pub max_threads: i64,
    /// Guard ceiling: stop the run when the server's RSS passes this many MiB
    /// (default 2048; below --memory-mb).
    #[arg(long, default_value_t = MAX_RSS_MB, allow_negative_numbers = true)]
    pub max_rss_mb: i64,
    /// Guard sampling interval in milliseconds (10 to 1000).
    #[arg(long, default_value_t = INTERVAL_MS, allow_negative_numbers = true)]
    pub interval_ms: i64,
    /// Allow limits and scenario sizes above their maximums. The pids and memory
    /// limits and the guard stay in place.
    #[arg(long)]
    pub i_know: bool,
}

impl Default for LimitArgs {
    fn default() -> Self {
        Self {
            pids_limit: PIDS_LIMIT,
            memory_mb: MEMORY_MB,
            cpus: CPUS,
            nofile: NOFILE,
            timeout: TIMEOUT_SECONDS,
            max_threads: MAX_THREADS,
            max_rss_mb: MAX_RSS_MB,
            interval_ms: INTERVAL_MS,
            i_know: false,
        }
    }
}

/// The limits in force for a run (also recorded in its report).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Limits {
    pub pids_limit: u64,
    pub memory_mb: u64,
    pub cpus: f64,
    pub nofile: u64,
    pub timeout_seconds: u64,
    pub max_threads: u64,
    pub max_rss_mb: u64,
    pub interval_ms: u64,
    pub i_know: bool,
}

/// `value` must be positive and, without `--i-know`, at most `max`.
fn bounded(flag: &str, value: i64, max: i64, i_know: bool) -> Result<u64> {
    if value <= 0 {
        bail!("--{flag} {value}: must be > 0 (a limit is never removed)");
    }
    if value > max && !i_know {
        bail!("--{flag} {value} is above the maximum {max}; pass --i-know to raise it");
    }
    Ok(value as u64)
}

impl LimitArgs {
    /// Checks the flags against the rules (see the module docs).
    pub fn validate(&self) -> Result<Limits> {
        let i = self.i_know;
        let pids_limit = bounded("pids-limit", self.pids_limit, PIDS_LIMIT, i)?;
        let memory_mb = bounded("memory-mb", self.memory_mb, MEMORY_MB, i)?;
        if !(self.cpus.is_finite() && self.cpus > 0.0) {
            bail!("--cpus {}: must be > 0", self.cpus);
        }
        if self.cpus > CPUS && !i {
            bail!("--cpus {} is above the maximum {CPUS}; pass --i-know to raise it", self.cpus);
        }
        let nofile = bounded("nofile", self.nofile, NOFILE, i)?;
        let timeout_seconds = bounded("timeout", self.timeout, MAX_TIMEOUT_SECONDS, i)?;
        let max_threads = bounded("max-threads", self.max_threads, i64::MAX, i)?;
        let max_rss_mb = bounded("max-rss-mb", self.max_rss_mb, i64::MAX, i)?;
        if max_threads >= pids_limit {
            bail!(
                "--max-threads {max_threads} must be below --pids-limit {pids_limit}, so the guard stops the run first"
            );
        }
        if max_rss_mb >= memory_mb {
            bail!("--max-rss-mb {max_rss_mb} must be below --memory-mb {memory_mb}, so the guard stops the run first");
        }
        if !(10..=1000).contains(&self.interval_ms) {
            bail!("--interval-ms {}: must be between 10 and 1000", self.interval_ms);
        }
        Ok(Limits {
            pids_limit,
            memory_mb,
            cpus: self.cpus,
            nofile,
            timeout_seconds,
            max_threads,
            max_rss_mb,
            interval_ms: self.interval_ms as u64,
            i_know: i,
        })
    }
}

/// A scenario size: positive and, without `--i-know`, at most `max`.
pub fn size(flag: &str, value: i64, max: i64, i_know: bool) -> Result<u64> {
    bounded(flag, value, max, i_know)
}

impl Limits {
    /// The `docker run` flags that apply the limits.
    pub fn docker_flags(&self) -> Vec<String> {
        let memory = format!("{}m", self.memory_mb);
        vec![
            "--pids-limit".into(),
            self.pids_limit.to_string(),
            "--memory".into(),
            memory.clone(),
            "--memory-swap".into(),
            memory,
            "--cpus".into(),
            format!("{}", self.cpus),
            "--ulimit".into(),
            format!("nofile={0}:{0}", self.nofile),
        ]
    }

    /// The flags of `cabby-bench guard` that apply the ceilings, with its own
    /// timeout a little before the host kills the container.
    pub fn guard_flags(&self) -> Vec<String> {
        vec![
            "--max-threads".into(),
            self.max_threads.to_string(),
            "--max-rss-mb".into(),
            self.max_rss_mb.to_string(),
            "--interval".into(),
            format!("{}ms", self.interval_ms),
            "--timeout".into(),
            format!("{}s", inner_timeout(self.timeout_seconds)),
        ]
    }

    /// For scripts that start their own containers (`cargo xtask stress limits`):
    /// shell assignments of the `docker run` flags, the guard's flags and the
    /// host-side timeout in seconds. No value has a space or a quote.
    pub fn shell(&self) -> String {
        format!(
            "LIMIT_DOCKER='{}'\nLIMIT_GUARD='{}'\nLIMIT_TIMEOUT={}\n",
            self.docker_flags().join(" "),
            self.guard_flags().join(" "),
            self.timeout_seconds
        )
    }
}

/// The guard's own timeout: a little before the host kills the container.
pub fn inner_timeout(timeout: u64) -> u64 {
    timeout.saturating_sub((timeout / 20).clamp(1, 30)).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(f: impl FnOnce(&mut LimitArgs)) -> Result<Limits> {
        let mut a = LimitArgs::default();
        f(&mut a);
        a.validate()
    }

    fn err(f: impl FnOnce(&mut LimitArgs)) -> String {
        with(f).unwrap_err().to_string()
    }

    #[test]
    fn defaults_are_the_documented_limits() {
        let l = LimitArgs::default().validate().unwrap();
        assert_eq!((4096, 4096, 8.0, 65_536, 600), (l.pids_limit, l.memory_mb, l.cpus, l.nofile, l.timeout_seconds));
        assert_eq!((2000, 2048, 100, false), (l.max_threads, l.max_rss_mb, l.interval_ms, l.i_know));
    }

    #[test]
    fn limits_may_be_lowered() {
        let l = with(|a| {
            a.pids_limit = 512;
            a.memory_mb = 1024;
            a.cpus = 2.0;
            a.max_threads = 400;
            a.max_rss_mb = 512;
            a.timeout = 60;
        })
        .unwrap();
        assert_eq!(
            (512, 1024, 2.0, 400, 512, 60),
            (l.pids_limit, l.memory_mb, l.cpus, l.max_threads, l.max_rss_mb, l.timeout_seconds)
        );
    }

    #[test]
    fn raising_a_limit_needs_i_know() {
        assert!(err(|a| a.pids_limit = 8192).contains("above the maximum 4096; pass --i-know"));
        assert!(err(|a| a.memory_mb = 6144).contains("above the maximum 4096"));
        assert!(err(|a| a.cpus = 12.0).contains("above the maximum 8"));
        assert!(err(|a| a.nofile = 1 << 20).contains("above the maximum 65536"));
        assert!(err(|a| a.timeout = 3600).contains("above the maximum 1800"));
        let l = with(|a| {
            a.i_know = true;
            a.pids_limit = 8192;
            a.memory_mb = 6144;
            a.timeout = 3600;
        })
        .unwrap();
        assert_eq!((8192, 6144, 3600, true), (l.pids_limit, l.memory_mb, l.timeout_seconds, l.i_know));
    }

    #[test]
    fn limits_are_never_removed() {
        for v in [0, -1] {
            assert!(err(|a| a.pids_limit = v).contains("never removed"));
            assert!(
                err(|a| {
                    a.i_know = true;
                    a.pids_limit = v;
                })
                .contains("never removed"),
                "--i-know does not remove the pids limit"
            );
            assert!(err(|a| a.memory_mb = v).contains("never removed"));
            assert!(err(|a| a.timeout = v).contains("never removed"));
        }
        assert!(err(|a| a.cpus = 0.0).contains("must be > 0"));
        assert!(err(|a| a.cpus = f64::NAN).contains("must be > 0"));
    }

    #[test]
    fn the_guard_stops_first() {
        assert!(err(|a| a.max_threads = 4096).contains("below --pids-limit"));
        assert!(err(|a| a.pids_limit = 1000).contains("below --pids-limit 1000"));
        assert!(err(|a| a.max_rss_mb = 4096).contains("below --memory-mb"));
        assert!(
            err(|a| {
                a.i_know = true;
                a.max_threads = 5000;
            })
            .contains("below --pids-limit"),
            "--i-know keeps the guard below the container's limits"
        );
        assert!(err(|a| a.interval_ms = 5).contains("between 10 and 1000"));
    }

    #[test]
    fn scenario_sizes() {
        assert_eq!(3000, size("stalled", 3000, 3000, false).unwrap());
        assert!(size("stalled", 3001, 3000, false).unwrap_err().to_string().contains("pass --i-know"));
        assert_eq!(10_000, size("stalled", 10_000, 3000, true).unwrap());
        assert!(size("stalled", 0, 3000, true).is_err());
    }

    #[test]
    fn shell_assignments() {
        let l = with(|a| {
            a.cpus = 4.0;
            a.timeout = 900;
            a.interval_ms = 500;
        })
        .unwrap();
        assert_eq!(
            "LIMIT_DOCKER='--pids-limit 4096 --memory 4096m --memory-swap 4096m --cpus 4 --ulimit nofile=65536:65536'\n\
             LIMIT_GUARD='--max-threads 2000 --max-rss-mb 2048 --interval 500ms --timeout 870s'\n\
             LIMIT_TIMEOUT=900\n",
            l.shell()
        );
    }

    #[test]
    fn inner_timeouts() {
        assert_eq!(570, inner_timeout(600));
        assert_eq!(1770, inner_timeout(1800));
        assert_eq!(57, inner_timeout(60));
        assert_eq!(1, inner_timeout(1));
    }

    #[test]
    fn docker_flags_carry_every_limit() {
        let f = LimitArgs::default().validate().unwrap().docker_flags().join(" ");
        assert_eq!("--pids-limit 4096 --memory 4096m --memory-swap 4096m --cpus 8 --ulimit nofile=65536:65536", f);
    }
}
