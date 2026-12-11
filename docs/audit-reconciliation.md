# Final correctness audit

This report reconciles the earlier parallel audit against the final source tree.

| Finding | Final status | Evidence / decision |
|---|---|---|
| Dashboard could bypass session-aware runs | Resolved | `dashboard/index.html` uses `/demo/*` session APIs only. |
| Mock endpoint behavior was global and mutable | Resolved | `examples/demo_server.py` reads immutable per-job configuration headers; global configure/reset routes are absent. |
| Idempotency collided across visitors | Resolved | Worker status keys include session, generation, run, and job identifiers. |
| Accepted jobs lost endpoint configuration | Resolved | Configuration is serialized into each `WebhookJob` and propagated through retries, DLQ, and mock headers. |
| Persistent failures did not reliably reach the DLQ | Resolved in code | DLQ publication precedes terminal accounting and offset commit; failed publication remains recoverable. Requires live Kafka validation. |
| Processing claims could survive a worker crash indefinitely | Fixed | `worker/main.py` uses an ownership token and bounded `TASKFLOW_PROCESSING_LEASE_SECONDS` lease. |
| Retry transition could leave ambiguous state | Improved | Retry publication occurs before committing the source offset; failed publication is recoverable. |
| Health reported configured Kafka as healthy | Fixed | `/demo/health` performs a broker metadata probe and checks worker readiness. |
| Legacy `/payments` bypassed workload limits | Fixed | Customer, currency, payload, and per-session-generation admission limits apply. |
| Prometheus labels could grow with customer IDs | Fixed | Worker outcome counters no longer use customer-controlled labels; visitor detail stays in bounded Redis aggregates. |
| Session retention could grow without bound | Resolved for demo scope | Session/run/config/metrics/events/pending keys have seven-day TTLs; events are capped at 200 and active-run leases expire. |
| Slow endpoints block unrelated work | Mitigated, bounded | The worker now delivers unrelated keys concurrently with `TASKFLOW_WORKER_CONCURRENCY`, keeps per-key ordering, and bounds scheduled work. Shared capacity can still contend under saturation; see `docs/noisy-neighbor.md`. |

## Verification classification

- Source, syntax, and dashboard JavaScript validation: completed locally.
- Degraded API behavior and controlled mock configuration checks: completed locally.
- Real Kafka/Redis worker, retry, DLQ, crash-recovery, and browser multi-context validation: not completed here because Docker, local sockets, and browser access were unavailable.
- Infrastructure-dependent tests skip with an explicit reason in `tests/test_multisession.py`; `scripts/validate_integration.sh` exits with status 2 when required infrastructure is unavailable.
