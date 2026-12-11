# Walkthrough: Webhook Delivery Infrastructure (Milestones 1 - 5)

We have successfully built the core asynchronous webhook delivery pipeline, implemented robust delivery retry capabilities, integrated client error fast-failing with Dead-Letter Queue (DLQ) routing, and configured Redis-based atomic idempotency keys. All features are fully verified with a comprehensive suite of integration tests.

## Key Changes Accomplished

### 1. Project Initialization & Shared Models
* Created [models.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/shared/models.py) defining the `WebhookJob` schema which includes tracking attributes like `attempt_count` and `process_after` (timestamp for delayed execution).
* Created package structure initializers [__init__.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/shared/__init__.py), [api/__init__.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/api/__init__.py), and [worker/__init__.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/worker/__init__.py).

### 2. Ingestion API Endpoint
* Created [main.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/api/main.py), exposing a `POST /payments` endpoint.
* It simulates the core PingPay backend, generating a unique `job_id`, mapping requests to customer endpoints, and producing the job to the Kafka `webhooks` topic, partitioning by `customer_id` to guarantee ordering.

### 3. Worker Process & Retry Flow
* Created [main.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/worker/main.py) running the asynchronous consumption loop.
* Implemented **Happy Path** (commits Kafka offsets on HTTP 2xx webhook responses).
* Implemented **Exponential Backoff & Delayed Redelivery**: upon receiving 5xx server errors or connection timeouts, the worker re-enqueues the job to Kafka with incremented `attempt_count` and calculated `process_after` timestamp, committing the old offset so other partition messages are not blocked.
* Implemented **Fast-Failing & DLQ Routing**: non-retryable `4xx` client errors route jobs immediately to `webhooks.dlq` on the first attempt. Retryable failures that exceed the limit of `5` attempts are also routed to `webhooks.dlq`.

### 4. Idempotency Guards
* Enabled Redis deduplication in the worker using atomic `SETNX` commands on `done:{job_id}`.
* Concurrent or duplicate messages with already-processed `job_id`s are immediately skipped and offset-committed without invoking merchant webhooks again.

### 5. Mock Servers for Merchants
* Built [echo_server.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/examples/echo_server.py) (healthy merchant on port `9001` returning 200).
* Built [flaky_server.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/examples/flaky_server.py) (flaky merchant on port `9002` returning 500 twice, then 200).
* Built [broken_server.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/examples/broken_server.py) (broken merchant on port `9003` returning 500 always).

---

## Test Verification & Results

We wrote integration tests covering all milestones inside the `tests/` directory:
* [test_milestone1.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/tests/test_milestone1.py) (Serializing, producing, and consuming standard jobs)
* [test_milestone2.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/tests/test_milestone2.py) (Happy path webhook delivery and offset commits)
* [test_milestone3.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/tests/test_milestone3.py) (Exponential backoff retries and re-enqueueing)
* [test_milestone4.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/tests/test_milestone4.py) (Fast-failing on 4xx status codes and max-attempt DLQ routing)
* [test_milestone5.py](file:///Users/shubhsanghvi/Desktop/Projects/Task-Flow/tests/test_milestone5.py) (Redis-based SETNX idempotency checks)

All 6 integration tests execute successfully against the local Docker development environment in under 2 seconds:

```bash
$ make test
PYTHONPATH=. ./venv/bin/pytest tests/
============================= test session starts ==============================
platform darwin -- Python 3.11.0, pytest-9.0.3, pluggy-1.6.0
rootdir: /Users/shubhsanghvi/Desktop/Projects/Task-Flow
plugins: asyncio-1.4.0, anyio-4.13.0
asyncio: mode=Mode.STRICT, debug=False

tests/test_milestone1.py .                                               [ 16%]
tests/test_milestone2.py .                                               [ 33%]
tests/test_milestone3.py .                                               [ 50%]
tests/test_milestone4.py ..                                              [ 83%]
tests/test_milestone5.py .                                               [100%]

============================== 6 passed in 1.96s ===============================
```
