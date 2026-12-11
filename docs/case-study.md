# Portfolio case study: TaskFlow

## Reliable webhooks under failure

Customer webhooks are a distributed-systems boundary: the producer controls admission, but not the downstream endpoint's latency, availability, or correctness. TaskFlow separates those concerns with an asynchronous Kafka pipeline.

The API acknowledges only after a job is enqueued. A worker consumes by customer key, checks a Redis idempotency key, and POSTs to the customer. 5xx responses and transport failures are delayed and retried with exponential backoff. 4xx responses and exhausted retries go to a dedicated DLQ for operator inspection.

## Why the design is defensible

Kafka provides durable buffering and keyed ordering. Redis gives the worker a fast `SETNX` guard with a bounded TTL. Offset commits happen after the terminal state is recorded, which makes crash redelivery safe for the customer-visible effect. Prometheus covers admission, delivery outcomes, retries and deduplication; Grafana provides the time-series view.

## Evidence

The committed E2E artifact reports a 50,000-request phase with 500 concurrent clients: 49,996 accepted (99.992%), 49,996 successful deliveries, zero missing deliveries and zero duplicate side effects. A separate 40-request resilience phase produced 34 successes and 6 DLQ entries. The recorded idempotency replay passed.

These are local load-test results. The 246.8-second p95 end-to-end completion latency belongs to the backlog-draining stress phase and is intentionally distinguished from API acceptance latency.

## Honest boundary

The demo uses one worker process with bounded concurrent delivery and per-key ordering. It has no delivery database, customer authentication, circuit breaker, per-customer rate limit, or Kafka lag exporter. Those are clear next steps for a production design; the current implementation does not pretend to provide them.

The playground now adds an anonymous signed session boundary and execution-level attribution without creating a Kafka or Redis cluster per visitor. Immutable endpoint behavior travels with each job, while Redis stores bounded session aggregates and event feeds. Reset is generation-based rather than destructive, so queued jobs keep their original semantics. Shared capacity remains a real limitation: session state is isolated and unrelated keys can progress concurrently, but the bounded worker, Kafka partitions, Redis, and downstream mock endpoint can still contend under saturation.
