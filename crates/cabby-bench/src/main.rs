//! `cabby-bench` executable: `cabby-bench <scenario> [flags]`, where scenario is
//! `stress_publications`, `reconnect_floods` (upstream: one binary per scenario),
//! `soak` (Cabby's memory-stability run), or `timers`, `disconnect`, `streams`,
//! `pusher_fanout` and `churn` (scenarios of `cargo xtask stress`), or `rolling` (a server
//! replaced behind a load balancer, `compat/scripts/rolling.sh`). `cabby-bench guard [flags] -- <command>`
//! is the watchdog `cargo xtask stress` runs scenarios under (`guard`).
//! Exit codes and the key=value stdout contract follow the upstream scenarios.

fn main() {
    let mut args = std::env::args().skip(1);
    let scenario = args.next().unwrap_or_default();
    let rest: Vec<String> = args.collect();
    let mut stdout = std::io::stdout();
    let mut stderr = std::io::stderr();
    let code = match scenario.as_str() {
        "stress_publications" => cabby_bench::scenarios::stress_publications::run(
            &rest,
            &mut stdout,
            &mut stderr,
            cabby_bench::scenarios::stress_publications::RunOpts::default(),
        ),
        "reconnect_floods" => cabby_bench::scenarios::reconnect_floods::run(&rest, &mut stdout, &mut stderr),
        "soak" => cabby_bench::scenarios::soak::run(&rest, &mut stdout, &mut stderr),
        "timers" => cabby_bench::scenarios::timers::run(&rest, &mut stdout, &mut stderr),
        "disconnect" => cabby_bench::scenarios::disconnect::run(&rest, &mut stdout, &mut stderr),
        "streams" => cabby_bench::scenarios::streams::run(&rest, &mut stdout, &mut stderr),
        "pusher_fanout" => cabby_bench::scenarios::pusher_fanout::run(&rest, &mut stdout, &mut stderr),
        "churn" => cabby_bench::scenarios::churn::run(&rest, &mut stdout, &mut stderr),
        "rolling" => cabby_bench::scenarios::rolling::run(&rest, &mut stdout, &mut stderr),
        "guard" => cabby_bench::guard::run(&rest, &mut stderr),
        _ => {
            eprintln!(
                "usage: cabby-bench <stress_publications|reconnect_floods|soak|timers|disconnect|streams|pusher_fanout|churn|rolling|guard> [flags]  (-h: flags)"
            );
            2
        }
    };
    let _ = std::io::Write::flush(&mut stdout);
    std::process::exit(code);
}
