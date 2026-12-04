#!/usr/bin/env bash
# Fault scenarios (docs/stress-testing.md, "Fault scenarios"): `cabby-bench soak --fault-schedule`
# against a cabby built from the tree, one bounded container per scenario. Each scenario runs the
# soak for DURATION with one fault a third of the way in; the bench judges it after the fault
# clears and says so in its exit code and its `fault_result` / `fault_summary` lines.
#
#   sentinel-failover  Redis broker and pub/sub through the Sentinel set; SENTINEL FAILOVER
#   redis-freeze       Redis broker and pub/sub through the bench's fault proxy, frozen 30 s
#   rpc-restart        the fake RPC application down for 20 s (connections refused and dropped)
#   rpc-5xx            20% of RPC calls answered with a 500 for 60 s
#   postgres-sever     Postgres broker and pub/sub through the proxy; every connection closed,
#                      new ones refused for 10 s
#   stop-reading       5% of the clients (extra ones) stop reading a fed stream for 60 s
#
# Usage: [DURATION=10m] [CLIENTS=500] [RATE=50] [SETTLE=30s] [HISTORY_SHARE=0.25]
#        [CPUS=4] [MEMORY=4g] [PIDS=4096] [SOAK_ARGS="..."] \
#        compat/scripts/faults.sh [scenario...]
# Results go to OUT (default target/faults/<UTC time>): <scenario>.txt (the bench's summary),
# <scenario>.stderr, <scenario>.guard.json. Needs Docker (running; this script does not start it);
# the binaries come from `cargo xtask stress build`, the services from compat/scripts/services.sh
# (left running: `compat/scripts/services.sh stop`).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ALL=(sentinel-failover redis-freeze rpc-restart rpc-5xx postgres-sever stop-reading)
SCENARIOS=("$@")
((${#SCENARIOS[@]})) || SCENARIOS=("${ALL[@]}")
OUT="${OUT:-${ROOT}/target/faults/$(date -u +%Y%m%dT%H%M%SZ)}"
DURATION="${DURATION:-10m}"
CLIENTS="${CLIENTS:-500}"
RATE="${RATE:-50}"
SETTLE="${SETTLE:-30s}"
HISTORY_SHARE="${HISTORY_SHARE:-0.25}"
CPUS="${CPUS:-4}"
MEMORY="${MEMORY:-4g}"
PIDS="${PIDS:-4096}"
EXTRA=(); read -r -a EXTRA <<<"${SOAK_ARGS:-}" || true

# Seconds of a duration written as <n>, <n>s or <n>m.
secs() { case "$1" in *m) echo $((${1%m} * 60)) ;; *s) echo "${1%s}" ;; *) echo "$1" ;; esac; }
D=$(secs "${DURATION}")
S=$(secs "${SETTLE}")
AT=$((D / 3))
# Clients of the soak plus at most 5% that stop reading: at most 2,000 connections on a laptop.
((CLIENTS <= 1900)) || { echo "faults.sh: CLIENTS=${CLIENTS} is above 1900" >&2; exit 2; }
for s in "${SCENARIOS[@]}"; do
  [[ " ${ALL[*]} " == *" ${s} "* ]] || { echo "faults.sh: unknown scenario ${s} (${ALL[*]})" >&2; exit 2; }
done

cargo xtask stress build >&2
BIN="${ROOT}/target/stress-build/base/release"
IMAGE="cabby-stress:$(shasum -a 256 "${ROOT}/compat/docker/Dockerfile.stress" | cut -c1-12)"
eval "$("${ROOT}/compat/scripts/services.sh" start)"
ip() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }
# The Postgres scenario has a database of its own; Redis a database number of its own.
docker exec cabby-svc-postgres psql -q -U cabby -c 'CREATE DATABASE cabby_faults' >/dev/null 2>&1 || true
REDIS_URL="redis://$(ip cabby-svc-redis):6379/7"
POSTGRES_URL="postgres://cabby:cabby@$(ip cabby-svc-postgres):5432/cabby_faults"
SMALL_BUFFERS=(--sysctl "net.ipv4.tcp_wmem=4096 16384 65536" --sysctl "net.ipv4.tcp_rmem=4096 16384 65536")

mkdir -p "${OUT}"
NAME=""
cleanup() { [[ -z "${NAME}" ]] || docker rm -f "${NAME}" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# run <scenario> <docker network flags...> -- <soak flags...>
run() {
  local scenario="$1" net=() soak=()
  shift
  while [[ "$1" != "--" ]]; do net+=("$1"); shift; done
  shift
  soak=("$@")
  NAME="cabby-faults-${scenario}-$$"
  echo "faults: ${scenario} (${DURATION})" >&2
  local code=0
  docker run --rm --name "${NAME}" --init=false --cpus "${CPUS}" --memory "${MEMORY}" --memory-swap "${MEMORY}" \
    --pids-limit "${PIDS}" --ulimit nofile=65536:65536 "${net[@]}" \
    -v "${BIN}:/faults/bin:ro" -v "${OUT}:/out" "${IMAGE}" \
    /faults/bin/cabby-bench guard --max-threads 2000 --max-rss-mb 2048 --interval 500ms \
    --timeout "$((D + 300))s" --out "/out/${scenario}.guard.json" -- \
    /faults/bin/cabby-bench soak --sut /faults/bin/cabby --non-interactive --duration "${DURATION}" \
    --warmup "$((AT / 2))s" --sample-interval 10s --fault-settle "${SETTLE}" \
    -c "${CLIENTS}" -r "${RATE}" --samples-out "/out/${scenario}.csv" "${soak[@]}" ${EXTRA[@]+"${EXTRA[@]}"} \
    >"${OUT}/${scenario}.txt" 2>"${OUT}/${scenario}.stderr" || code=$?
  NAME=""
  local summary
  summary=$(sed -n 's/^fault_summary=//p' "${OUT}/${scenario}.txt")
  echo "${scenario}: exit ${code} ${summary:-(no fault summary: see ${OUT}/${scenario}.stderr)}"
  ((code == 0)) || STATUS=1
}

STATUS=0
for s in "${SCENARIOS[@]}"; do
  case "${s}" in
    sentinel-failover)
      # The Sentinel set announces 127.0.0.1: the bench shares its network.
      run "${s}" --network container:cabby-svc-redis-sentinel -- --backend-url "${CABBY_TEST_REDIS_SENTINEL_URL}" \
        --history-share "${HISTORY_SHARE}" --fault-schedule "redis-failover@${AT}s" ;;
    redis-freeze)
      run "${s}" --network bridge -- --backend-url "${REDIS_URL}" --history-share "${HISTORY_SHARE}" \
        --fault-schedule "redis-freeze@${AT}s+30s" ;;
    rpc-restart)
      run "${s}" --network none -- --fault-schedule "rpc-down@${AT}s+20s" ;;
    rpc-5xx)
      run "${s}" --network none -- --fault-schedule "rpc-5xx=20%@${AT}s+60s" ;;
    postgres-sever)
      run "${s}" --network bridge -- --backend-url "${POSTGRES_URL}" --history-share "${HISTORY_SHARE}" \
        --fault-schedule "postgres-sever@${AT}s+10s" ;;
    stop-reading)
      # Small TCP buffers: unread broadcasts fill the server's queue, as on a real network.
      run "${s}" --network none "${SMALL_BUFFERS[@]}" -- --fault-schedule "stop-reading=5%@${AT}s+60s" ;;
  esac
done
echo "faults: results in ${OUT}" >&2
exit "${STATUS}"
