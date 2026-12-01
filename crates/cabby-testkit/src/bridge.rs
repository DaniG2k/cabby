//! Client for `compat/reference-adapters/bridge`, a Go program that exposes
//! exported functions of the pinned reference over JSON lines (protocol v1).
//!
//! One bridge process is shared per test binary; calls are serialized and each
//! has a deadline. Requests carry no id, so a reply belongs to the request before
//! it: a bridge that did not answer a call in time (or whose pipe broke) is
//! stopped, and the next call starts a fresh one instead of reading the late reply.

use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Mutex;
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

const PROTOCOL_VERSION: u64 = 1;
const CALL_DEADLINE: Duration = Duration::from_secs(30);

struct Bridge {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<std::io::Result<String>>,
    deadline: Duration,
    /// A call failed without its reply: a late reply would answer the next call.
    out_of_step: bool,
}

static BRIDGE: Mutex<Option<Bridge>> = Mutex::new(None);

/// Path to the bridge binary: `CABBY_GO_BRIDGE`, or built once with `go build`.
fn bridge_binary() -> Result<PathBuf> {
    if let Ok(p) = std::env::var("CABBY_GO_BRIDGE") {
        return Ok(PathBuf::from(p));
    }
    let root = crate::workspace_root();
    let how = crate::go_build::Build {
        what: "the reference bridge",
        hint: "run `cargo xtask reference-checkout` first",
        reuse: crate::go_build::Reuse::Rebuild,
    };
    crate::go_build::build(&root.join("target/reference-adapters/bridge"), &how, |tmp| {
        let mut cmd = Command::new("go");
        cmd.args(["build", "-o"]).arg(tmp).arg(".").current_dir(root.join("compat/reference-adapters/bridge"));
        cmd
    })
}

fn start() -> Result<Bridge> {
    spawn(Command::new(bridge_binary()?))
}

fn spawn(mut cmd: Command) -> Result<Bridge> {
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .context("spawning the reference bridge")?;
    let stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let mut bridge = Bridge { child, stdin, lines: rx, deadline: CALL_DEADLINE, out_of_step: false };
    let v = bridge.call_raw("Version", json!({}))?;
    if v != json!(PROTOCOL_VERSION) {
        bail!("bridge protocol version {v}, expected {PROTOCOL_VERSION}");
    }
    Ok(bridge)
}

impl Bridge {
    fn call_raw(&mut self, op: &str, args: Value) -> Result<Value> {
        let reply = self.exchange(op, args);
        if reply.is_err() {
            self.out_of_step = true;
        }
        let mut resp = reply?;
        if let Some(err) = resp.get("err").and_then(Value::as_str) {
            bail!("bridge op {op} failed: {err}");
        }
        Ok(resp.get_mut("ok").map(Value::take).unwrap_or(Value::Null))
    }

    /// Sends one request and reads one reply.
    fn exchange(&mut self, op: &str, args: Value) -> Result<Value> {
        let req = json!({"v": PROTOCOL_VERSION, "op": op, "args": args});
        writeln!(self.stdin, "{req}").context("writing to bridge")?;
        self.stdin.flush()?;
        let deadline = self.deadline;
        let line = self
            .lines
            .recv_timeout(deadline)
            .map_err(|_| anyhow!("bridge did not answer {op} within {deadline:?}"))??;
        serde_json::from_str(&line).with_context(|| format!("bridge reply: {line}"))
    }

    fn stop(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Runs `op` on the bridge in `slot`, started with `start` when there is none. A
/// bridge that fell out of step is stopped, so the next call starts another.
fn call_in(slot: &mut Option<Bridge>, start: impl FnOnce() -> Result<Bridge>, op: &str, args: Value) -> Result<Value> {
    let bridge = match slot {
        Some(b) => b,
        None => slot.insert(start()?),
    };
    let result = bridge.call_raw(op, args);
    if bridge.out_of_step
        && let Some(b) = slot.take()
    {
        b.stop();
    }
    result
}

/// Calls a bridge op and decodes its result. Panics on bridge failures: those are
/// harness errors, never test outcomes.
pub fn call<A: Serialize, R: DeserializeOwned>(op: &str, args: A) -> R {
    let mut slot = BRIDGE.lock().unwrap_or_else(|e| e.into_inner());
    let args = serde_json::to_value(args).expect("serializable bridge args");
    let start = || start().context("starting the Go reference bridge");
    let value = call_in(&mut slot, start, op, args).unwrap_or_else(|e| panic!("{e:#}"));
    serde_json::from_value(value.clone()).unwrap_or_else(|e| panic!("decoding {op} result {value}: {e}"))
}

/// Calls a bridge op in a fresh bridge process with exactly `env` as its environment
/// (nothing is inherited) and a new empty working directory. For Go code that reads
/// the process environment or working directory (presets, CLI flags, log filtering),
/// so tests never mutate the shared bridge's or the test process's state.
pub fn call_isolated<A: Serialize, R: DeserializeOwned>(env: &[(&str, &str)], op: &str, args: A) -> R {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let cwd = std::env::temp_dir().join(format!("cabby-bridge-{}-{seq}", std::process::id()));
    std::fs::create_dir_all(&cwd).unwrap_or_else(|e| panic!("creating {}: {e}", cwd.display()));
    let result = (|| -> Result<Value> {
        let mut cmd = Command::new(bridge_binary()?);
        cmd.env_clear().envs(env.iter().copied()).current_dir(&cwd);
        let mut bridge = spawn(cmd)?;
        let args = serde_json::to_value(args).expect("serializable bridge args");
        let value = bridge.call_raw(op, args);
        bridge.stop();
        value
    })();
    let _ = std::fs::remove_dir_all(&cwd);
    let value = result.unwrap_or_else(|e| panic!("{e:#}"));
    serde_json::from_value(value.clone()).unwrap_or_else(|e| panic!("decoding {op} result {value}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake(script: &str) -> Command {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", script]);
        cmd
    }

    /// A call the bridge did not answer in time puts it out of step: it is
    /// replaced, so its late reply never answers the next call.
    #[test]
    fn a_bridge_that_did_not_answer_in_time_is_replaced() {
        let late = r#"read l; echo '{"ok":1}'; read l; sleep 0.5; echo '{"ok":"late"}'; read l; echo '{"ok":"stale"}'"#;
        let fresh = r#"read l; echo '{"ok":1}'; read l; echo '{"ok":"fresh"}'"#;
        let mut started = 0;
        let mut start = || {
            started += 1;
            let mut bridge = spawn(fake(if started == 1 { late } else { fresh }))?;
            bridge.deadline = Duration::from_millis(200);
            Ok(bridge)
        };
        let mut slot = None;
        let err = call_in(&mut slot, &mut start, "Slow", json!({})).expect_err("no answer in time");
        assert!(err.to_string().starts_with("bridge did not answer Slow"), "{err:#}");
        assert!(slot.is_none(), "the bridge out of step is stopped");
        assert_eq!(json!("fresh"), call_in(&mut slot, &mut start, "Next", json!({})).expect("answered"));
        drop(start);
        assert_eq!(2, started);
    }

    /// An op that fails answers its own request: the bridge stays.
    #[test]
    fn a_failed_op_keeps_the_bridge() {
        let script = r#"read l; echo '{"ok":1}'; read l; echo '{"err":"no such op"}'; read l; echo '{"ok":2}'"#;
        let mut slot = None;
        let err = call_in(&mut slot, || spawn(fake(script)), "Nope", json!({})).expect_err("op error");
        assert!(err.to_string().contains("no such op"), "{err:#}");
        assert!(slot.is_some());
        assert_eq!(json!(2), call_in(&mut slot, || bail!("not started again"), "Next", json!({})).expect("answered"));
        slot.take().expect("bridge").stop();
    }
}
