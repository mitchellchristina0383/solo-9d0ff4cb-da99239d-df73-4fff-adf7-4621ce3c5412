#!/usr/bin/env bash
# Local self-test: runs the three services as plain processes (same topology
# as docker-compose.yml) and drives the full drill, including a real
# collector kill+restart between phase1 and phase2.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYSITE="${PYSITE:-/tmp/pybase/lib/python3.11/site-packages}"
export PYTHONPATH="${PYSITE}${PYTHONPATH:+:${PYTHONPATH}}"

C_PORT="${C_PORT:-8000}"; R_PORT="${R_PORT:-8001}"; W_PORT="${W_PORT:-8002}"
export COLLECTOR="http://127.0.0.1:${C_PORT}"
export RECEIVER="http://127.0.0.1:${R_PORT}"
export WRITER="http://127.0.0.1:${W_PORT}"

WORK="$(mktemp -d /tmp/logdrill.XXXXXX)"
mkdir -p "${WORK}/logs" "${WORK}/data"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do kill "${pid}" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [[ "${KEEP_WORK:-0}" == "1" ]]; then
    echo "work dir kept at: ${WORK}"
  else
    rm -rf "${WORK}"
  fi
}
trap cleanup EXIT

start_receiver() {
  DB_PATH="${WORK}/data/receiver.db" \
    python3 -m uvicorn receiver:app --app-dir "${ROOT}/app" \
      --host 127.0.0.1 --port "${R_PORT}" >"${WORK}/receiver.log" 2>&1 &
  PIDS+=($!)
}
start_writer() {
  LOG_DIR="${WORK}/logs" \
    python3 -m uvicorn writer:app --app-dir "${ROOT}/app" \
      --host 127.0.0.1 --port "${W_PORT}" >"${WORK}/writer.log" 2>&1 &
  PIDS+=($!)
}
start_collector() {
  LOG_DIR="${WORK}/logs" DB_PATH="${WORK}/data/collector.db" \
  RECEIVER_URL="${RECEIVER}" \
    python3 -m uvicorn collector:app --app-dir "${ROOT}/app" \
      --host 127.0.0.1 --port "${C_PORT}" >"${WORK}/collector.log" 2>&1 &
  COLLECTOR_PID=$!
  PIDS+=($!)
}
wait_health() {
  local url="$1" name="$2"
  for _ in $(seq 1 60); do
    if curl -fsS "${url}/health" >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  echo "ERROR: ${name} did not become healthy" >&2
  exit 1
}

echo "work dir: ${WORK}"
start_receiver; start_writer; start_collector
wait_health "${RECEIVER}" receiver
wait_health "${WRITER}" writer
wait_health "${COLLECTOR}" collector

python3 "${ROOT}/scripts/drill.py" phase1

echo "--- restarting collector (kill ${COLLECTOR_PID}) ---"
kill "${COLLECTOR_PID}"; wait "${COLLECTOR_PID}" 2>/dev/null || true
sleep 1
start_collector
wait_health "${COLLECTOR}" collector

python3 "${ROOT}/scripts/drill.py" phase2
echo "SELF-TEST PASSED"
