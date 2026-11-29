# Stress testing

Stress and worst-case scenarios run only inside a Linux container with hard limits, never directly
on the host. A runaway test can exhaust the host's threads or memory; the container's limits keep
that inside the container, so the worst outcome is a killed container.

`cargo xtask stress` is the one command for these runs. It needs Docker, and fails when Docker is
not available rather than run anything on the host.

## Run and compare

```sh
cargo xtask stress timers                     # one scenario at its defaults
cargo xtask stress timers --stalled 100       # smaller
cargo xtask stress timers --help              # sizes, their defaults and maximums, the limits
cargo xtask stress compare target/stress/A.json target/stress/B.json
```

Each run prints a summary and writes `target/stress/<timestamp>-<scenario>.json`; the load
generator's output, the guard's report and a CSV of every sample are in
`target/stress/<timestamp>-<scenario>/`. `compare` prints the two reports' figures side by side
with the change, and says when their parameters or limits differ.

Start small and step up: raise a size only after the previous run finished cleanly with its peak
threads and memory well under the limits.

`--source-patch <file>` builds the binaries from a copy of the source with a patch applied, inside
the builder container, and leaves the working tree as it is. `--label <name>` names the run in its
report. For example, to measure a change kept as a patch file against the committed code:

```sh
cargo xtask stress timers --stalled 800 --label before
cargo xtask stress timers --stalled 800 --source-patch change.diff --label after
cargo xtask stress compare target/stress/<before>.json target/stress/<after>.json
```

## Limits

Every scenario container gets these limits. The defaults are also the maximums: a flag may lower
them; raising one above its maximum needs `--i-know`, and the pids and memory limits are never
removed.

| Flag | Default and maximum | Why |
|---|---|---|
| `--pids-limit` | 4096 | processes and threads of everything in the container |
| `--memory-mb` | 4096 MiB, swap equal to it (no swap) | half of a laptop's Docker VM (about 8 GB) |
| `--cpus` | 8 | leaves CPUs to the host |
| `--nofile` | 65536 open files per process | enough for 20,000 connections on each side |
| `--timeout` | 600 s (at most 1800) | the container is killed after it |
| `--max-threads` | 2000, below `--pids-limit` | guard ceiling: server threads |
| `--max-rss-mb` | 2048, below `--memory-mb` | guard ceiling: server resident memory |
| `--interval-ms` | 100 | guard sampling interval |

The container has no network besides loopback. Run one scenario container at a time.

### The guard

The container's first process is `cabby-bench guard`. It refuses to start without a pids limit
and a memory limit on its cgroup, or with ceilings at or above them, so it cannot run a scenario
outside such a container. It then starts the load generator, which starts the server, and samples
the server every interval: threads (`/proc/<pid>/status`, also counted by thread name), resident
memory, open file descriptors and CPU time, plus the container's `pids.current` and
`memory.current`. It stops the run, with a message naming the reason, when:

- the server passes `--max-threads` or `--max-rss-mb`;
- the whole container passes 90% of its pids or memory limit (the load generator and the kernel's
  socket buffers count too);
- the run passes its timeout (a little before the host kills the container);
- it gets SIGTERM or SIGINT (`docker stop`).

The guard's exit ends every process in the container. If the container itself reaches its limits
first (a burst faster than one sampling interval), thread creation fails or the kernel's OOM
killer stops a process inside it; the report shows `OOM killed` and the container's exit code.

## Scenarios

| Scenario | Default | Maximum without `--i-know` | What it shows |
|---|---|---|---|
| `idle` | 2000 connections for 10 s | 20000 | memory per idle WebSocket connection (one subscription each) |
| `fanout` | 1000 clients, 5 of 100 streams each, 1000 broadcasts/s, 20 s | 5000 clients, 5000/s, 120 s | the benchmarks' `fanout-50k` workload: delivery latency, CPU |
| `reconnect` | 1000 RPC-backed clients, waves of 250 and 500, 10 s apart | 5000 clients | a reconnect flood: time to healthy again, threads during the storm |
| `timers` | 300 stalled SSE clients, 10 readers, 20 s | 800 stalled, 100 readers, 120 s | writes and ping timers of stalled sessions due at once (up to 0.5.6 they waited on the task pool) |
| `disconnect` | 300 stalled SSE clients and 50 readers; the server stops (SIGTERM) | 800 stalled, 500 readers | every session disconnected at once |

`idle`, `fanout` and `reconnect` run `cabby-bench stress_publications` and `reconnect_floods` (see
[`benchmarks.md`](benchmarks.md)). `timers` and `disconnect` are `cabby-bench timers` and
`cabby-bench disconnect`:

- **`timers`.** The stalled clients connect in one burst, so their ping timers come due in the same
  window, and never read. Forty broadcasts of 64 KiB fill each stalled connection (`--fill`,
  `--fill-kib`): about 2 MiB per SSE response (1 MiB in Cabby's queue, the rest in the HTTP stack)
  before the server's writes to it are refused. After 0.5.6 a refused write waits for nothing: the
  session keeps the event, its ping is queued behind it, and no thread waits; the queues hold the
  broadcasts' shared payloads, not copies. Each stalled session is closed once its client has taken
  nothing for 5 s, and counts in `timeout_server_msg_total` (`server_write_timeouts` in the
  summary). Up to 0.5.6 every write to a stalled session waited for that write timeout on the
  node's task pool (`crates/cabby-server/src/node/tasks.rs`), and its ping callback waited behind
  it: about two threads and 2 MiB of copies per stalled session, so the guard's thread ceiling
  stopped the run at 800 stalled clients. The readers time stamped broadcasts sent 20 times a
  second. The report shows the task pool's peak threads (`peak task pool threads`) and the
  readers' latency.
- **`disconnect`.** Stalled and reading clients over `--transport sse` (default) or `ws`, filled as
  for `timers`; then `--by server` (default) stops the server, or `--by client` closes every
  client's socket at the same moment. `disconnect_seconds` in the load generator's output is the
  time from SIGTERM to the server's exit, or from the close to the server's descriptors being
  back to their baseline; the latency is the time until each reader saw its connection end.

These two scenarios set small TCP buffers in the container (`net.ipv4.tcp_wmem` and `tcp_rmem` at
most 64 KiB): a stalled connection then fills the server's own queue, as a slow client on a real
network does, instead of megabytes of loopback buffers per connection.

## The report

`target/stress/<timestamp>-<scenario>.json`:

- `scenario`, `label`, `started_at` (UTC), `params` (the scenario's sizes);
- `limits`: the limits and guard ceilings in force;
- `source`: the git commit, whether the tree had uncommitted changes, the source patch and its
  SHA-256, the build and its time;
- `server`: peak threads, peak threads by name (`cabby-node-task` is the task pool), peak RSS
  (MiB), peak file descriptors, CPU seconds, memory per connection (`idle`), and how the server
  ended (`stopped`, `killed` after the 5 s grace period, `exited_early`, `killed_by_guard`) with
  its exit status;
- `load`: latency percentiles (p50, p95, p99, max) and delivered/expected counts, as the scenario
  defines them, and the load generator's exit code;
- `run`: the guard's stop (reason, value, ceiling, time), whether the host-side timeout fired, the
  container's exit code, OOM kills, the container's peak pids and memory, the run's duration;
- `summary`: every `key=value` line of the load generator.

## Builds

`cabby` and `cabby-bench` are built for Linux in a builder container from
`compat/docker/Dockerfile.stress` (the pinned `rust:1.100.0-slim-bookworm` image plus protoc,
procps and patch), with the source mounted read-only and the cargo home and target directory under
`target/stress-build/`. The scenario containers run the same image, so the binaries match its
glibc. The image is reused while the Dockerfile is unchanged (its tag is the Dockerfile's hash);
`cargo xtask stress build` builds without running a scenario, and `cargo xtask stress clean`
removes the image and any container left behind. `cargo clean` removes the build cache.

The first build downloads and compiles the dependencies (about 1.5 minutes on an Apple silicon
laptop); later builds compile what changed (under a minute when only the server changed, a few
seconds when nothing did). A patched build has its own target directory, so its first build takes
as long as a first build.

## Larger sizes on a Linux VM

Sizes too large for a laptop run the same way on a throwaway Linux VM with Docker and a Rust
toolchain (rustup; `cargo xtask` runs on the VM, the scenarios in containers on it): the command
and its limits are the same, and `--i-know` raises them to fit the VM. For example, on a VM with 16
CPUs and 32 GB:

```sh
git clone https://github.com/DaniG2k/cabby && cd cabby
cargo xtask stress idle --connections 50000 --i-know --memory-mb 16384 --max-rss-mb 12288 \
  --pids-limit 16384 --max-threads 8000 --nofile 262144 --cpus 12
```

On Linux the builder runs as the invoking user, so `target/stress-build` stays theirs. Copy the
reports from `target/stress/` before deleting the VM.
