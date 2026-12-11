# Two-minute TaskFlow demo script

**0:00–0:15 — orient.** Open the control plane and say: “TaskFlow accepts a payment event, puts it on Kafka, and lets a worker deliver it asynchronously. Redis makes the side effect idempotent; Prometheus and Grafana make the behavior visible.”

**0:15–0:35 — normal path.** Click Normal delivery. Point to API acceptance, then the `delivered` event. Explain that the UI reads actual API and worker telemetry, not a canned animation.

**0:35–1:00 — recovery.** Click Temporary failure → recovery. Show two `retry_scheduled` events followed by `delivered`. Explain that 503/timeout is retryable and the job keeps its `job_id` while the worker republishes with a future `process_after`.

**1:00–1:25 — permanent failure.** Click Persistent failure → DLQ. Show the retry counter, then the final `dlq` event and Grafana DLQ panel. Explain that 4xx failures fast-fail while repeated 5xx failures consume the retry budget.

**1:25–1:45 — idempotency.** Click Replay duplicate. Point out the same job ID and `duplicate_suppressed` state. The mock receiver sees one customer-visible POST.

**1:45–2:00 — close with evidence.** Show the benchmark section: 49,996/50,000 accepted, zero missing deliveries and zero duplicate side effects in the recorded volume phase; separately, 34 successes and 6 DLQ entries in resilience. Call out that 246.8s p95 is terminal completion after backlog processing, not API latency.

For a multi-user demonstration, open a second private browser window and start a persistent-failure run there while the first window runs normal traffic. Show the different session IDs, event feeds, and metrics. Use Stop workload to stop new submissions, Reset playground to advance only the current session generation, and New session to rotate to a fresh anonymous session.
