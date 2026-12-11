# TaskFlow benchmark notes

Source: `taskflow_e2e_report.json`, a recorded local run. These numbers are historical local load-test results, not production SLOs or live telemetry.

The `volume` phase configured 50,000 requests and 500 concurrent clients. It accepted 49,996 requests and recorded 4 API failures, so `49,996 / 50,000 = 99.992%` API acceptance. Its 210.8917 req/s figure is measured at ingestion; it does not mean the worker delivered 210.9 webhooks/s.

All 49,996 accepted jobs reached successful customer delivery, with zero missing successes and zero duplicate success effects in the report. End-to-end completion p95 was 246.8 seconds (246,833.9 ms), while API p95 was 7.54 seconds. The gap is consistent with the high-concurrency backlog: API admission and terminal webhook completion are different stages.

The separate `resilience` phase configured 40 requests at concurrency 20. It accepted all 40; 34 completed successfully and 6 were found in the DLQ. The report also records `idempotency.passed: true` for a duplicate job replay.

The report does not establish production capacity, sustained throughput, queue lag, or a p95 SLO. It also does not measure duplicate attempts—only duplicate side effects. A retried HTTP request can be an additional attempt while still producing zero duplicate customer effects.
