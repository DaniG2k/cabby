#!/usr/bin/env bash
# Rolling replacement (docs/stress-testing.md, "Rolling replacement"): `cabby-bench rolling` against
# a cabby built from the tree, once with --shutdown_drain_window=0 and once with WINDOW, each in a
# bounded container of its own. In each run, server A holds CLIENTS clients behind the bench's
# proxy (the load balancer), server B waits behind it too, new clients arrive at RATE per second
# (up to MAX_CLIENTS in all), and A gets SIGTERM; its clients reconnect to B.
#
# The comparison passes when the peak of authentications per second on B with WINDOW is at most
# 1/5 of the peak without a window, and each run passes on its own: every client connected again,
# A exited by itself before its shutdown timeout, and every Disconnect call of A answered by then.
#
# Usage: [CLIENTS=1500] [MAX_CLIENTS=2000] [RATE=50] [WINDOW=20] [DELAY=2] [TIMEOUT=40]
#        [CPUS=4] [MEMORY_MB=4096] [PIDS=4096] [I_KNOW=0] [ROLLING_ARGS="..."] \
#        compat/scripts/rolling.sh
# MAX_CLIENTS is at most 2000 (connections on a laptop) unless I_KNOW=1, as on a Linux host sized
# for CLIENTS=10000 MAX_CLIENTS=12000. The container limits follow `cargo xtask stress`
# (tools/xtask/src/stress/limits.rs): a limit may be lowered, never removed, and raised above its
# maximum only with I_KNOW=1. Results go to OUT (default target/rolling/<UTC time>):
# window-<w>.txt (the bench's summary), window-<w>.stderr, window-<w>.guard.json. A signal (INT,
# TERM, HUP) stops the running container and the invocation with exit 130. Needs Docker (running;
# this script does not start it); the binaries come from `cargo xtask stress build`.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="${OUT:-${ROOT}/target/rolling/$(date -u +%Y%m%dT%H%M%SZ)}"
CLIENTS="${CLIENTS:-1500}"
MAX_CLIENTS="${MAX_CLIENTS:-2000}"
RATE="${RATE:-50}"
WINDOW="${WINDOW:-20}"
DELAY="${DELAY:-2}"
TIMEOUT="${TIMEOUT:-40}"
CPUS="${CPUS:-4}"
MEMORY_MB="${MEMORY_MB:-4096}"
PIDS="${PIDS:-4096}"
I_KNOW="${I_KNOW:-0}"
EXTRA=(); read -r -a EXTRA <<<"${ROLLING_ARGS:-}" || true

fail() { echo "rolling.sh: $*" >&2; exit 2; }
# `$2` must be a whole number from `$4` (default 1) to `$3`; above `$3` only with I_KNOW=1.
bounded() {
  [[ "$2" =~ ^[0-9]+$ ]] && ((10#$2 >= ${4:-1})) || fail "$1=$2: must be a whole number >= ${4:-1}"
  ((10#$2 <= $3)) || [[ "${I_KNOW}" == 1 ]] || fail "$1=$2 is above the maximum $3; set I_KNOW=1 to raise it"
}
bounded MAX_CLIENTS "${MAX_CLIENTS}" 2000
bounded CLIENTS "${CLIENTS}" "${MAX_CLIENTS}"
bounded RATE "${RATE}" 500 0
bounded WINDOW "${WINDOW}" 600
bounded DELAY "${DELAY}" 600 0
bounded TIMEOUT "${TIMEOUT}" 1200
for a in ${EXTRA[@]+"${EXTRA[@]}"}; do
  case "${a%%=*}" in
    -n | --n | -max-clients | --max-clients | -arrival-rate | --arrival-rate | -drain-window | --drain-window | \
      -shutdown-delay | --shutdown-delay | -shutdown-timeout | --shutdown-timeout)
      fail "ROLLING_ARGS may not set ${a%%=*}: CLIENTS, MAX_CLIENTS, RATE, WINDOW, DELAY and TIMEOUT set it" ;;
  esac
done
# Startup, the initial connections, A's shutdown and the settling of the clients.
RUN_SECS=$((60 + 10#${CLIENTS} / 500 + 10#${TIMEOUT} + 60))
LIMIT_FLAGS=(--cpus "${CPUS}" --memory-mb "${MEMORY_MB}" --pids-limit "${PIDS}" --timeout "$((RUN_SECS + 300))"
  --interval-ms 500)
[[ "${I_KNOW}" != 1 ]] || LIMIT_FLAGS+=(--i-know)
# Sets LIMIT_DOCKER, LIMIT_GUARD and LIMIT_TIMEOUT, or stops on a limit the rules refuse.
LIMITS=$(cd "${ROOT}" && cargo xtask stress limits "${LIMIT_FLAGS[@]}") || fail "limits refused (I_KNOW=1 passes --i-know)"
eval "${LIMITS}"
# shellcheck disable=SC2154 # set by the eval above
read -r -a DOCKER_LIMITS <<<"${LIMIT_DOCKER}"
read -r -a GUARD_LIMITS <<<"${LIMIT_GUARD}"

mkdir -p "${OUT}"
NAME="" PID=""
cleanup() {
  trap '' INT TERM HUP
  if [[ -n "${PID}" ]]; then
    kill "${PID}" 2>/dev/null || true
    [[ -z "${NAME}" ]] || docker rm -f "${NAME}" >/dev/null 2>&1 || true
    wait "${PID}" 2>/dev/null || true
  fi
  [[ -z "${NAME}" ]] || docker rm -f "${NAME}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'echo "rolling: interrupted" >&2; exit 130' INT TERM HUP

cargo xtask stress build >&2
BIN="${ROOT}/target/stress-build/base/release"
IMAGE="cabby-stress:$(shasum -a 256 "${ROOT}/compat/docker/Dockerfile.stress" | cut -c1-12)"

STATUS=0
# run <window>: one rolling replacement in a bounded container, killed from the host after
# LIMIT_TIMEOUT seconds; sets CODE to its exit code.
run() {
  local w="$1"
  NAME="cabby-rolling-${w}-$$"
  echo "rolling: --shutdown_drain_window=${w}" >&2
  CODE=0
  docker run --rm --name "${NAME}" --init=false "${DOCKER_LIMITS[@]}" --network none \
    -v "${BIN}:/rolling/bin:ro" -v "${OUT}:/out" "${IMAGE}" \
    /rolling/bin/cabby-bench guard "${GUARD_LIMITS[@]}" --out "/out/window-${w}.guard.json" -- \
    /rolling/bin/cabby-bench rolling --sut /rolling/bin/cabby --non-interactive -n "${CLIENTS}" \
    --max-clients "${MAX_CLIENTS}" --arrival-rate "${RATE}" --drain-window "${w}" \
    --shutdown-delay "${DELAY}" --shutdown-timeout "${TIMEOUT}" ${EXTRA[@]+"${EXTRA[@]}"} \
    >"${OUT}/window-${w}.txt" 2>"${OUT}/window-${w}.stderr" &
  PID=$!
  local deadline=$((SECONDS + LIMIT_TIMEOUT))
  while kill -0 "${PID}" 2>/dev/null; do
    if ((SECONDS >= deadline)); then
      echo "rolling: window ${w} passed its wall-clock limit of ${LIMIT_TIMEOUT}s; killing it" >&2
      docker kill "${NAME}" >/dev/null 2>&1 || true
      break
    fi
    sleep 1
  done
  wait "${PID}" || CODE=$?
  PID="" NAME=""
  ((CODE != 130)) || { echo "rolling: window ${w} was interrupted" >&2; exit 130; }
  local summary
  summary=$(grep -E '^(b_peak_auth_per_s|clients_total|clients_reconnected|a_exit_after_s|a_disconnects_in_budget|a_disconnects_last_s)=' \
    "${OUT}/window-${w}.txt" | tr '\n' ' ' || true)
  if ((CODE == 0)); then
    echo "window ${w}: PASS ${summary}"
  else
    STATUS=1
    echo "window ${w}: FAIL (exit ${CODE}) ${summary:-(see ${OUT}/window-${w}.stderr)}"
  fi
}
peak() { sed -n 's/^b_peak_auth_per_s=//p' "${OUT}/window-$1.txt" 2>/dev/null || true; }

run 0
run "${WINDOW}"
P0=$(peak 0)
PW=$(peak "${WINDOW}")
if [[ "${P0}" =~ ^[0-9]+$ && "${PW}" =~ ^[0-9]+$ ]] && ((P0 > 0)) && ((PW * 5 <= P0)); then
  echo "peak auth/s on B: ${P0} without a window, ${PW} with ${WINDOW}s: PASS (at most 1/5)"
else
  STATUS=1
  echo "peak auth/s on B: ${P0:-?} without a window, ${PW:-?} with ${WINDOW}s: FAIL (must be at most 1/5)"
fi
echo "rolling: results in ${OUT}" >&2
exit "${STATUS}"
