# Noisy-neighbor validation

The regression benchmark is `test_noisy_neighbor_benchmark_reports_isolation` in
`tests/test_multisession.py`. It uses a unique Kafka topic, Redis namespace,
worker process, and local receiver for each test execution. It measures an
independent healthy workload, healthy and slow workloads submitted together,
healthy work while persistent failures route to the DLQ, and bounded high-volume
healthy traffic.

The test prints completion durations and generation metrics for each logical
session. Healthy workloads must complete within the local eight-second guard
while persistent failures must produce the expected DLQ count. These are local
contention measurements, not production SLOs.

Run it with actual Kafka and Redis:

```bash
PYTHONPATH=. pytest -q tests/test_multisession.py -k noisy_neighbor -s
```

The worker limits active deliveries with `TASKFLOW_WORKER_CONCURRENCY` (default
8), keeps per-key ordering, waits for contiguous partition completion before
committing offsets, and seeks back to the oldest outstanding record after a
recoverable processing failure. Retry timers are bounded scheduled tasks rather
than a sequential consumer sleep that blocks unrelated keys.
