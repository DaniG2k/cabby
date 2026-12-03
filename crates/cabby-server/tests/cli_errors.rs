//! The `cabby` executable on configuration errors: status 1 and a message, no panic.

use std::process::Command;

/// Runs `cabby --ignore-config-path --print-config <args>` with only `env`
/// set; returns its exit code and standard error. `--print-config` makes a
/// configuration that is accepted exit 0 at once instead of starting the server.
fn cabby(args: &[&str], env: &[(&str, &str)]) -> (Option<i32>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_cabby"))
        .env_clear()
        .envs(env.iter().copied())
        .args(["--ignore-config-path", "--print-config"])
        .args(args)
        .output()
        .expect("running cabby");
    (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
}

/// Pins D-018: a metrics tag without a value, from the flag or a variable.
#[test]
fn deviation_d018_malformed_metrics_tag_exits_1() {
    for (args, env) in [(&["--metrics_tags=env"][..], &[][..]), (&[], &[("CABBY_METRICS_TAGS", "env")])] {
        let (code, stderr) = cabby(args, env);
        assert_eq!(code, Some(1), "{stderr}");
        assert!(stderr.contains("invalid metrics tag \"env\" in --metrics_tags: expected key:value"), "{stderr}");
        assert!(!stderr.contains("panicked"), "{stderr}");
    }
}
