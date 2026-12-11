#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT_DIR"
PYTHON_BIN="${PYTHON_BIN:-python3}"
LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/taskflow-demo.XXXXXX")"
PIDS=()
cleanup() {
  trap - EXIT INT TERM
  for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  echo "TaskFlow processes stopped. Logs: $LOG_DIR"
}
trap cleanup EXIT INT TERM

echo "Starting TaskFlow infrastructure..."
docker compose -f deploy/docker-compose.yml up -d redis kafka prometheus grafana

echo "Starting API, worker and controlled customer endpoint..."
PYTHONPATH="$ROOT_DIR" "$PYTHON_BIN" -m uvicorn api.main:app --host 127.0.0.1 --port 8000 >"$LOG_DIR/api.log" 2>&1 & PIDS+=("$!")
PYTHONPATH="$ROOT_DIR" "$PYTHON_BIN" worker/main.py >"$LOG_DIR/worker.log" 2>&1 & PIDS+=("$!")
PYTHONPATH="$ROOT_DIR" "$PYTHON_BIN" -m uvicorn examples.demo_server:app --host 127.0.0.1 --port 9100 >"$LOG_DIR/mock.log" 2>&1 & PIDS+=("$!")

echo "Waiting for the dashboard readiness contract..."
for attempt in {1..60}; do
  if health="$($PYTHON_BIN -c 'import json,sys,urllib.request; r=urllib.request.urlopen("http://127.0.0.1:8000/demo/health", timeout=1); print(json.load(r)["ready"])' 2>/dev/null)" && [[ "$health" == "True" ]]; then
    echo "TaskFlow ready: http://127.0.0.1:8000"
    echo "Grafana: http://127.0.0.1:3000 · Prometheus: http://127.0.0.1:9090"
    echo "Press Ctrl-C to stop the complete local demo. Logs: $LOG_DIR"
    wait
  fi
  sleep 1
done
echo "TaskFlow did not become ready. Inspect logs in $LOG_DIR and the service readiness panel." >&2
exit 1
