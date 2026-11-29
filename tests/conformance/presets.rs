//! Configuration presets detected from the environment, observed through the
//! server binary: the Fly.io preset on a Machine without a `nats-server`
//! executable (D-139).
//!
//! Go links its NATS server into the binary, so the Fly preset's embedded NATS
//! always starts there. Cabby runs the `nats-server` executable (D-026); these
//! tests hide it (no `CABBY_NATS_SERVER_BIN` or `CABBY_NATS_SERVER`, and a
//! `PATH` with no executables), so they assume no `nats-server` next to the
//! Cabby binary under test.

use std::time::Duration;

use cabby_testkit::raw_http;
use cabby_testkit::sut::{Listeners, Sut, SutOptions};
use cabby_testkit::{Backend, backend};

const IO_DEADLINE: Duration = Duration::from_secs(5);

/// The warning Cabby logs when the detected Fly preset leaves embedded NATS off.
const SKIPPED: &str = "no nats-server executable was found";

/// The variables Fly.io sets on every Machine, which select the `fly` preset.
const FLY_ENV: [(&str, &str); 3] = [("FLY_APP_NAME", "demo"), ("FLY_ALLOC_ID", "abc123"), ("FLY_REGION", "iad")];

/// The Fly variables, with no way to find a `nats-server` executable: the
/// variables that name it are empty and `PATH` is a directory that does not exist.
fn fly_env_without_nats_server(path: &str) -> Vec<(&str, &str)> {
    let mut env = FLY_ENV.to_vec();
    env.extend([("CABBY_NATS_SERVER_BIN", ""), ("CABBY_NATS_SERVER", ""), ("PATH", path)]);
    env
}

fn missing_dir() -> String {
    std::env::temp_dir().join(cabby_testkit::services::unique("cabby-no-such-dir")).display().to_string()
}

/// Starts a server with the Fly variables and `args`. The embedded NATS
/// listeners (Go's, in-process) get reserved loopback ports instead of the
/// preset's fixed `0.0.0.0:4222` and `0.0.0.0:5222`.
fn start_on_fly(args: &[&str]) -> Result<Sut, String> {
    let path = missing_dir();
    let env = fly_env_without_nats_server(&path);
    Sut::try_start_with_reserved(args, &env, SutOptions::default(), |[service, cluster]| Listeners {
        args: vec![
            format!("--enats_addr=nats://127.0.0.1:{service}"),
            format!("--enats_cluster=nats://127.0.0.1:{cluster}"),
            format!("--enats_cluster_routes=nats://127.0.0.1:{cluster}"),
        ],
        env: Vec::new(),
    })
    .map(|(sut, _)| sut)
    .map_err(|e| format!("{e:#}"))
}

fn health(sut: &Sut) -> u16 {
    raw_http::request(sut.addr(), "GET", "/health", &[], None)
        .unwrap_or_else(|e| {
            sut.process.propagate_pending();
            panic!("GET /health failed: {e}\nSUT output:\n{}", sut.process.output())
        })
        .status
}

/// Waits (bounded) until the server has logged its WebSocket handler, the
/// last start-up line both servers write; returns the output.
fn started_output(sut: &Sut) -> String {
    let until = std::time::Instant::now() + IO_DEADLINE;
    loop {
        let out = sut.process.output();
        if out.contains("Handle WebSocket connections at") || std::time::Instant::now() >= until {
            return out;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Pins D-139: with the Fly variables set and no `nats-server` executable,
/// the detected Fly preset leaves embedded NATS off instead of stopping the
/// server. Cabby starts, logs one warning at `WRN` with `context=config` that
/// says what was skipped and how to get it, and serves; it does not try to
/// start a NATS server. Go embeds its NATS server, starts and logs no warning.
/// external-for: config/presets_test.go#TestFlyPresets
#[test]
fn deviation_d139_fly_preset_without_nats_server_starts_alone() {
    let sut = start_on_fly(&["--noauth"]).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(200, health(&sut));
    let out = started_output(&sut);

    match backend() {
        Backend::Rust => {
            let lines: Vec<&str> = out.lines().filter(|l| l.contains(SKIPPED)).collect();
            assert_eq!(lines.len(), 1, "one warning expected. Output:\n{out}");
            let line = lines[0];
            assert!(line.contains(" WRN ") && line.contains("context=config"), "{line}");
            for part in [
                "fly preset",
                "broadcasts are not shared with other Machines",
                "CABBY_NATS_SERVER_BIN",
                "--pubsub=none",
            ] {
                assert!(line.contains(part), "{part:?} missing from {line}");
            }
            assert!(!out.contains("Embedded NATS server started"), "{out}");
            assert!(!out.contains("failed to start embedded NATS"), "{out}");
        }
        Backend::Go => {
            assert!(!out.contains(SKIPPED), "{out}");
        }
    }
}

/// Pins D-139: an explicit `--presets=fly` still turns embedded NATS on, so
/// without a `nats-server` executable Cabby stops at startup, as before
/// (D-026). Go starts with its in-process NATS server.
/// external-for: config/presets_test.go#TestFlyPresets
#[test]
fn deviation_d139_explicit_fly_preset_still_needs_nats_server() {
    let started = start_on_fly(&["--noauth", "--presets=fly"]);
    match backend() {
        Backend::Rust => {
            let e = started.err().expect("the server stops without nats-server");
            assert!(e.contains("failed to start embedded NATS server"), "{e}");
            assert!(!e.contains(SKIPPED), "{e}");
        }
        Backend::Go => {
            let sut = started.unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(200, health(&sut));
        }
    }
}

/// Pins D-139: `--pubsub=none` keeps the Fly preset's other settings and
/// leaves embedded NATS off, so neither server starts NATS and Cabby logs no
/// warning about it.
/// external-for: config/presets_test.go#TestFlyPresets
#[test]
fn deviation_d139_fly_preset_with_pubsub_none_logs_no_warning() {
    let sut = start_on_fly(&["--noauth", "--pubsub=none"]).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(200, health(&sut));
    let out = started_output(&sut);
    assert!(!out.contains(SKIPPED), "{out}");
    assert!(!out.contains("Embedded NATS server started"), "{out}");
}
