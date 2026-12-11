# TaskFlow — distributed webhook delivery

TaskFlow is a small, inspectable demonstration of reliable outbound webhook delivery. The API accepts a payment event quickly, Kafka buffers it, and a worker delivers it asynchronously to a customer endpoint. Redis prevents duplicate side effects, transient failures are retried with delayed redelivery, and permanent failures are routed to a Kafka DLQ.

This is a local engineering demo, not a production-ready hosted service. Its value is that the failure-handling path is real and easy to exercise.

The bundled Grafana password (`admin`) is a local-demo default only. Do not expose Grafana publicly; set `GF_SECURITY_ADMIN_PASSWORD` and use a deployment secret manager before any hosted deployment. Hosted API deployments must also set `TASKFLOW_ENV=production` and a strong `TASKFLOW_SESSION_SECRET`.

## What is implemented

| Capability | Status | Evidence |
|---|---|---|
| FastAPI `POST /payments` returns 202 after Kafka enqueue | Implemented | `api/main.py` |
| Kafka topic keyed by `customer_id` | Implemented | API producer |
| Redis idempotency guard with bounded processing lease and 24h terminal-state TTL | Implemented | `worker/main.py` |
| HTTP 2xx delivery | Implemented | `process_job` |
| HTTP 5xx/timeout retry with exponential delay | Implemented | `process_after`, max 5 attempts |
| HTTP 4xx and exhausted retries to `webhooks.dlq` | Implemented | worker DLQ producer |
| Prometheus API/worker metrics | Implemented | `/metrics`, port 8001 |
| Live event feed and customer outcomes for the demo | Implemented | Redis list, `/demo/events` |
| Controlled healthy/flaky/broken/slow endpoints | Implemented | `examples/demo_server.py` |
| Kafka queue depth / consumer lag | Not currently exposed | Future Kafka offset exporter |
| Bounded concurrent worker delivery | Implemented | `TASKFLOW_WORKER_CONCURRENCY`, keyed ordering, contiguous Kafka commits |
| Per-customer rate limits, circuit breakers, auth/signatures | Planned | Outside current scope |

## Architecture

```mermaid
flowchart LR
  D[Dashboard / demo controls] --> A[FastAPI API\nPOST /payments]
  A -->|key customer_id| K[(Kafka: webhooks)]
  K --> W[TaskFlow worker]
  W --> R[(Redis\nSETNX + event feed)]
  W --> C[Customer endpoint]
  W -->|4xx or retries exhausted| DLQ[(Kafka: webhooks.dlq)]
  A -. scrape .-> P[Prometheus]
  W -. scrape .-> P
  P --> G[Grafana]
```

The worker commits Kafka offsets after a terminal outcome. A retry is a new Kafka message carrying the same `job_id` and a future `process_after` timestamp. Redis state is written before the terminal offset commit, so a replay after a worker crash can be suppressed. This provides at-least-once transport with an idempotent customer-visible effect; it is not Kafka exactly-once processing.

## Local demo

Requirements: Python 3.11+, Docker, and the packages in `requirements.txt`.

```bash
./run_demo.sh
```

The launcher starts Redis, Kafka, Prometheus, Grafana, the API, worker, mock customer service, and the dashboard-serving FastAPI process. Open [http://localhost:8000](http://localhost:8000). Grafana is at [http://localhost:3000](http://localhost:3000) and Prometheus at [http://localhost:9090](http://localhost:9090). The dashboard calls the actual API origin; worker metrics and mock controls are proxied through it, so browser CORS and three-port localhost coordination are not required.

Buttons exercise normal delivery, temporary failure/recovery, persistent failure/DLQ, duplicate replay, slow endpoint, and small concurrent traffic. The mock returns 503 twice in flaky mode, 500 in broken mode, and waits three seconds in slow mode. The worker uses bounded concurrent delivery with per-key ordering and contiguous offset commits; shared Kafka, Redis, mock, and worker capacity remains finite.

The configurable workload builder exposes controls wired to execution: request count, concurrency, simulated customer count, arrival pacing, endpoint latency, failure probability, timed temporary failures, persistent failure, per-job max attempts, custom payload JSON, duplicate replay, and per-customer behavior overrides. The readiness panel disables these controls until API, Redis, Kafka, worker, and mock customer services are reachable.

The workload field is expressed as maximum retries. A job with `max_attempts: 0` receives one delivery attempt; `max_attempts: 5` permits the initial attempt plus five retries. The value is copied into each Kafka job and preserved through retry and DLQ publication.

Each run records its workload start, submission completion, first delivery, terminal completion, ingestion throughput, delivery throughput, end-to-end duration, and p50/p95 delivery latency in Redis-backed run state. A run remains `processing` after request submission until its unique accepted jobs reach a terminal delivery or DLQ outcome, then becomes `completed`.

## Observability

The existing Grafana dashboard remains the time-series view. The control plane adds a compact live view for API acceptance, delivered outcomes, retries, DLQ outcomes, duplicate suppression, in-flight jobs, active retries, customer mode, and recent worker events. Values come from Prometheus exposition and Redis; live counters are not fabricated.

The current code does not expose Kafka consumer lag or true queue depth. The UI labels that limitation explicitly instead of presenting an approximation as telemetry. Adding Kafka Exporter or querying Kafka group offsets is a future extension.

The dashboard restores the current run from the session API after reload, supports previous-run inspection, filters events by run/customer/job/outcome, and prevents overlapping refresh responses from overwriting newer state. Reset advances the generation, clears the visible inspector and inputs, and leaves already accepted jobs running with their captured configuration.

## Recorded benchmark

`taskflow_e2e_report.json` records two separate local phases. It is historical evidence, not live dashboard data and was not rerun as part of this implementation.

| Phase | Recorded result | Interpretation |
|---|---:|---|
| Volume | 50,000 requests; 49,996 accepted | 49,996 / 50,000 = 99.992% API acceptance |
| Ingestion | 210.8917 requests/s | API acceptance throughput, not delivery throughput |
| Delivery | 49,996 successful; 0 missing | Successful customer completions among accepted jobs |
| Side effects | 0 duplicate successes | Receiver-side effects, not number of duplicate attempts |
| Completion | p50 195.1s; p95 246.8s; p99 268.4s | API-to-terminal completion while a backlog drained |
| Resilience | 40 accepted; 34 successful; 6 DLQ | Separate 40-request fault-injection denominator |
| Idempotency | passed | Recorded duplicate `job_id` replay had no duplicate side effect |

The four API failures explain why 50,000 requests became 49,996 accepted jobs. See [docs/benchmark.md](docs/benchmark.md) for validation notes.

## Engineering tradeoffs and limitations

- Kafka provides durable buffering and customer-keyed partitioning; Redis provides fast idempotency state, not the queue.
- The worker is single-process with bounded concurrent delivery. Jobs sharing a Kafka key remain ordered; unrelated keys can progress concurrently. Kafka partitions, HTTP capacity, Redis, and the global active-workload limit remain shared resources.
- `/demo/health` probes Kafka broker metadata, Redis, worker readiness, mock service, and Prometheus before enabling scenarios.
- The dashboard is dependency-free and complements Grafana.
- There is no delivery database or authenticated customer registry. Redis events are a bounded demo feed, not an audit store.

## Further material

- [Two-minute demo script](docs/demo-script.md)
- [Portfolio case study](docs/case-study.md)
- [Recorded benchmark notes](docs/benchmark.md)
- [Existing walkthrough](walkthrough.md)

## Multi-user playground architecture

The local dashboard is served by FastAPI at `http://localhost:8000`; it is no longer a separate static server with hard-coded cross-origin calls. On first visit, the API sets an `HttpOnly`, signed anonymous session cookie. The cookie contains no user data and is backed by a random session ID. In production, set `TASKFLOW_SESSION_SECRET` to the same strong secret on every API replica; production startup rejects an unset secret.

Each workload receives a separate `run_id` and captures a configuration snapshot. Jobs carry `session_id`, `run_id`, `generation`, `job_id`, retry policy, and endpoint behavior through Kafka, Redis, worker retries, mock requests, and DLQ records. Redis keys are namespaced by session and generation, including idempotency, pending jobs, metrics, run records, and event feeds. Prometheus keeps infrastructure metrics without session/run labels; detailed visitor metrics are bounded Redis aggregates to avoid label-cardinality growth.

Reset advances the current session generation. It clears the visible generation without deleting state needed by accepted jobs; accepted jobs are not cancelled and retain their original configuration. Stop prevents new submissions for a run but does not cancel jobs already accepted or scheduled for retry. New session rotates the signed cookie and starts with no history. Session/run details and events expire after seven days; event feeds are capped at 200 entries per generation.

The server enforces limits of 100 requests per run, 20 concurrent clients, 50 simulated customers, 50 requests/second arrival rate, 10,000 ms simulated latency, 5 retry attempts, 16 KiB payloads, 32 KiB configuration, and eight active workloads. Only the local controlled mock endpoint is accepted; arbitrary external webhook destinations are rejected.

Run the multi-user integration tests when Kafka and Redis are available:

```bash
PYTHONPATH=. .venv/bin/pytest -q tests/test_multisession.py
```

They cover same-session replay, same-job-ID cross-session isolation, lifecycle route presence, request validation, and an isolated real worker. In restricted environments they skip with an explicit infrastructure reason; skips are not represented as successful end-to-end validation.

For host-side validation, start Docker Desktop, run `./scripts/validate_integration.sh`, and follow its prompt to start `./run_demo.sh` in a second terminal. The script exits with status 2 and reports incomplete validation when Docker, the API, or required dependencies are unavailable.

See [docs/audit-reconciliation.md](docs/audit-reconciliation.md) for the final audit status and [docs/noisy-neighbor.md](docs/noisy-neighbor.md) for the bounded-concurrency validation.

The noisy-neighbor regression benchmark compares independent healthy work with concurrent healthy, slow, persistent-failure, and bounded high-volume workloads:

```bash
PYTHONPATH=. pytest -q tests/test_multisession.py -k noisy_neighbor -s
```

It requires live Kafka and Redis. Validation scripts report infrastructure-dependent skips as incomplete rather than treating them as successful release evidence.
