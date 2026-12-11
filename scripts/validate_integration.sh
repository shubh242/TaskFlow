#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
compose_file="$repo_root/deploy/docker-compose.yml"
health_file="$(mktemp "${TMPDIR:-/tmp}/taskflow-health.XXXXXX")"
test_output="$(mktemp "${TMPDIR:-/tmp}/taskflow-tests.XXXXXX")"
cleanup() {
  rm -f "$health_file" "$test_output"
}
trap cleanup EXIT

if [[ ! -f "$compose_file" ]]; then
  echo "INCOMPLETE: Docker Compose configuration not found: $compose_file" >&2
  exit 2
fi

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "INCOMPLETE: Docker Desktop and a running Docker daemon are required." >&2
  exit 2
fi

echo "Starting Kafka, Redis, Prometheus and Grafana..."
docker compose -f "$compose_file" up -d redis kafka prometheus grafana

echo "Waiting for the API and required services. If they are not running, start ./run_demo.sh in another terminal."
ready=false
for attempt in {1..60}; do
  if curl --fail --silent --show-error http://127.0.0.1:8000/demo/health >"$health_file" 2>/dev/null; then
    if python3 - "$health_file" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    health = json.load(handle)
raise SystemExit(0 if health.get("ready") else 1)
PY
    then
      ready=true
      break
    fi
  fi
  sleep 1
done

if [[ "$ready" != true ]]; then
  echo "INCOMPLETE: TaskFlow readiness was not achieved at http://127.0.0.1:8000/demo/health." >&2
  if [[ -s "$health_file" ]]; then
    python3 - "$health_file" <<'PY'
import json
import sys
with open(sys.argv[1], encoding='utf-8') as handle:
    print(json.dumps(json.load(handle), indent=2))
PY
  else
    echo "Start the complete demo with: $repo_root/run_demo.sh" >&2
  fi
  exit 2
fi

echo "TaskFlow readiness confirmed. Running integration tests..."
set +e
PYTHONPATH="$repo_root" pytest -q -r s | tee "$test_output"
pytest_status=${PIPESTATUS[0]}
set -e

if [[ "$pytest_status" -ne 0 ]]; then
  echo "INCOMPLETE: integration tests failed with exit code $pytest_status." >&2
  exit "$pytest_status"
fi

if grep -Eq '[0-9]+ skipped' "$test_output"; then
  echo "INCOMPLETE: mandatory integration validation contains skipped tests." >&2
  exit 2
fi
