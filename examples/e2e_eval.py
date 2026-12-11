import argparse
import asyncio
import json
import math
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

import httpx
import redis.asyncio as aioredis
import uvicorn
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from fastapi import FastAPI, Request, Response


# -----------------------------
# Utilities
# -----------------------------

def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    data = sorted(values)
    k = (len(data) - 1) * (p / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return data[lo]
    return data[lo] * (hi - k) + data[hi] * (k - lo)


def ms(seconds: float) -> float:
    return seconds * 1000.0


async def safe_kafka_stop(client, label: str = "Kafka client") -> None:
    """
    Best-effort shutdown for aiokafka clients.

    With some aiokafka/Python 3.14 combinations, stop() can propagate an
    asyncio.CancelledError from an internal coordinator task even though the
    client is already shutting down. That should not fail an evaluation run.
    """
    try:
        await client.stop()
    except asyncio.CancelledError:
        print(f"  WARNING: {label} raised CancelledError during shutdown; ignored.")
    except Exception as exc:
        print(f"  WARNING: {label} shutdown raised {type(exc).__name__}: {exc}")


@dataclass
class JobMeta:
    scenario: str
    submitted_at: float
    api_latency_s: float
    customer_id: str
    api_status: int


@dataclass
class CallbackRecord:
    scenario: str
    attempts: int = 0
    success_count: int = 0
    first_seen_at: Optional[float] = None
    first_success_at: Optional[float] = None
    attempt_headers: List[int] = field(default_factory=list)
    transaction_ids: Set[str] = field(default_factory=set)


class EvalState:
    def __init__(self, flaky_failures: int, receiver_delay_ms: int):
        self.flaky_failures = flaky_failures
        self.receiver_delay_ms = receiver_delay_ms
        self.jobs: Dict[str, JobMeta] = {}
        self.callbacks: Dict[str, CallbackRecord] = {}
        self._lock = asyncio.Lock()

    async def register_job(self, job_id: str, meta: JobMeta):
        async with self._lock:
            self.jobs[job_id] = meta

    async def record_callback(self, request: Request, scenario: str) -> tuple[str, int]:
        body = await request.json()
        job_id = request.headers.get("x-job-id") or body.get("job_id") or "unknown"
        raw_attempt = request.headers.get("x-attempt-count", "-1")
        try:
            attempt_header = int(raw_attempt)
        except ValueError:
            attempt_header = -1

        transaction_id = (
            body.get("data", {}).get("transaction_id")
            if isinstance(body, dict)
            else None
        )

        now = time.perf_counter()
        async with self._lock:
            rec = self.callbacks.setdefault(job_id, CallbackRecord(scenario=scenario))
            rec.attempts += 1
            rec.attempt_headers.append(attempt_header)
            if rec.first_seen_at is None:
                rec.first_seen_at = now
            if transaction_id:
                rec.transaction_ids.add(transaction_id)
            attempt_number = rec.attempts

        if self.receiver_delay_ms > 0:
            await asyncio.sleep(self.receiver_delay_ms / 1000.0)

        return job_id, attempt_number

    async def mark_success(self, job_id: str):
        now = time.perf_counter()
        async with self._lock:
            rec = self.callbacks.setdefault(job_id, CallbackRecord(scenario="unknown"))
            rec.success_count += 1
            if rec.first_success_at is None:
                rec.first_success_at = now

    async def snapshot(self):
        async with self._lock:
            return dict(self.jobs), {
                k: CallbackRecord(
                    scenario=v.scenario,
                    attempts=v.attempts,
                    success_count=v.success_count,
                    first_seen_at=v.first_seen_at,
                    first_success_at=v.first_success_at,
                    attempt_headers=list(v.attempt_headers),
                    transaction_ids=set(v.transaction_ids),
                )
                for k, v in self.callbacks.items()
            }


def build_receiver_app(state: EvalState) -> FastAPI:
    app = FastAPI(title="TaskFlow E2E Evaluation Receiver")

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.post("/webhook/healthy")
    async def healthy(request: Request):
        job_id, _ = await state.record_callback(request, "healthy")
        await state.mark_success(job_id)
        return {"status": "success"}

    @app.post("/webhook/flaky")
    async def flaky(request: Request, response: Response):
        job_id, attempt = await state.record_callback(request, "flaky")
        if attempt <= state.flaky_failures:
            response.status_code = 500
            return {"status": "temporary_failure", "attempt": attempt}
        await state.mark_success(job_id)
        return {"status": "success", "attempt": attempt}

    @app.post("/webhook/broken")
    async def broken(request: Request, response: Response):
        _, attempt = await state.record_callback(request, "broken")
        response.status_code = 500
        return {"status": "permanent_failure", "attempt": attempt}

    @app.post("/webhook/client-error")
    async def client_error(request: Request, response: Response):
        _, attempt = await state.record_callback(request, "client_error")
        response.status_code = 400
        return {"status": "bad_request", "attempt": attempt}

    return app


async def start_receiver(app: FastAPI, host: str, port: int):
    config = uvicorn.Config(
        app,
        host=host,
        port=port,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())

    deadline = time.monotonic() + 10
    while not server.started:
        if task.done():
            raise RuntimeError("Evaluation receiver failed to start")
        if time.monotonic() > deadline:
            raise RuntimeError("Timed out starting evaluation receiver")
        await asyncio.sleep(0.05)

    return server, task


async def preflight(api_url: str, receiver_url: str, kafka_bootstrap: str, topic: str):
    print("\n[Preflight]")

    async with httpx.AsyncClient(timeout=5.0) as client:
        base = api_url.rsplit("/", 1)[0]

        api_health = await client.get(f"{base}/health")
        api_health.raise_for_status()

        receiver_health = await client.get(f"{receiver_url}/health")
        receiver_health.raise_for_status()

        print("  API health:      OK")
        print("  Receiver health: OK")

    # We only need Kafka metadata here, so use a producer rather than a
    # consumer. This avoids creating a consumer-group coordinator solely for
    # preflight metadata inspection, which is where Python 3.14 + aiokafka can
    # surface a CancelledError during consumer.stop().
    producer = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap)
    await producer.start()
    try:
        partitions = await producer.partitions_for(topic)
        count = len(partitions or [])

        if count:
            print(f"  Kafka topic:     {topic} ({count} partition(s))")
        else:
            print(f"  Kafka topic:     {topic} (partition count unavailable)")

        if count == 1:
            print(
                "  WARNING: topic has one partition; multiple consumers "
                "cannot process it in parallel."
            )
    finally:
        await safe_kafka_stop(producer, "preflight Kafka producer")


# -----------------------------
# Load generation
# -----------------------------

def scenario_for_index(index: int, total: int, ratios: Dict[str, float]) -> str:
    # Deterministic distribution makes repeated runs comparable.
    if total <= 0:
        return "healthy"
    x = (index + 0.5) / total
    cumulative = 0.0
    for name in ("healthy", "flaky", "broken", "client_error"):
        cumulative += ratios.get(name, 0.0)
        if x <= cumulative:
            return name
    return "healthy"


async def submit_one(
    client: httpx.AsyncClient,
    api_url: str,
    receiver_url: str,
    customer_id: str,
    scenario: str,
):
    payload = {
        "customer_id": customer_id,
        "amount": 10.0,
        "currency": "USD",
        "webhook_url": f"{receiver_url}/webhook/{scenario.replace('_', '-')}",
    }

    start = time.perf_counter()
    try:
        response = await client.post(api_url, json=payload)
        latency = time.perf_counter() - start
        body = response.json() if response.content else {}
        return {
            "ok": response.status_code == 202 and bool(body.get("job_id")),
            "status": response.status_code,
            "job_id": body.get("job_id"),
            "latency": latency,
            "submitted_at": start,
            "error": None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "status": 0,
            "job_id": None,
            "latency": time.perf_counter() - start,
            "submitted_at": start,
            "error": repr(exc),
        }


async def run_ingestion_phase(
    *,
    name: str,
    state: EvalState,
    api_url: str,
    receiver_url: str,
    total: int,
    concurrency: int,
    merchants: int,
    ratios: Dict[str, float],
    request_timeout: float,
):
    print(f"\n[{name}] Submitting {total:,} payments with concurrency={concurrency} ...")

    queue: asyncio.Queue[int] = asyncio.Queue()
    for i in range(total):
        queue.put_nowait(i)

    results = []
    completed = 0
    completed_lock = asyncio.Lock()
    print_every = max(1, total // 10)

    limits = httpx.Limits(
        max_connections=concurrency,
        max_keepalive_connections=concurrency,
    )
    timeout = httpx.Timeout(request_timeout)

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        async def load_worker():
            nonlocal completed
            while True:
                try:
                    i = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                scenario = scenario_for_index(i, total, ratios)
                customer_id = f"eval-{name.lower()}-merchant-{i % max(1, merchants):05d}"
                result = await submit_one(
                    client,
                    api_url,
                    receiver_url,
                    customer_id,
                    scenario,
                )
                result["scenario"] = scenario
                result["customer_id"] = customer_id
                results.append(result)

                if result["ok"]:
                    await state.register_job(
                        result["job_id"],
                        JobMeta(
                            scenario=scenario,
                            submitted_at=result["submitted_at"],
                            api_latency_s=result["latency"],
                            customer_id=customer_id,
                            api_status=result["status"],
                        ),
                    )

                queue.task_done()
                async with completed_lock:
                    completed += 1
                    if completed % print_every == 0 or completed == total:
                        print(f"  submitted {completed:,}/{total:,} ({completed / total * 100:.0f}%)")

        start = time.perf_counter()
        tasks = [asyncio.create_task(load_worker()) for _ in range(concurrency)]
        await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - start

    accepted = [r for r in results if r["ok"]]
    api_lat_ms = [ms(r["latency"]) for r in results]

    print(f"  API accepted:    {len(accepted):,}/{total:,}")
    print(f"  Ingest rate:     {total / elapsed:,.1f} req/s")
    print(
        "  API latency:     "
        f"p50={percentile(api_lat_ms, 50):.1f} ms  "
        f"p95={percentile(api_lat_ms, 95):.1f} ms  "
        f"p99={percentile(api_lat_ms, 99):.1f} ms"
    )

    return results, elapsed


async def redis_statuses(redis_client, job_ids: List[str], chunk_size: int = 2000):
    result = {}
    for start in range(0, len(job_ids), chunk_size):
        chunk = job_ids[start:start + chunk_size]
        keys = [f"done:{job_id}" for job_id in chunk]
        values = await redis_client.mget(keys)
        result.update(zip(chunk, values))
    return result


async def wait_for_phase_completion(
    *,
    state: EvalState,
    redis_client,
    job_ids: List[str],
    timeout_s: float,
    poll_interval: float = 0.5,
):
    deadline = time.monotonic() + timeout_s
    expected = set(job_ids)

    while True:
        jobs, callbacks = await state.snapshot()
        statuses = await redis_statuses(redis_client, job_ids)

        terminal = 0
        for job_id in expected:
            meta = jobs.get(job_id)
            if not meta:
                continue
            if meta.scenario in ("healthy", "flaky", "duplicate"):
                rec = callbacks.get(job_id)
                if rec and rec.success_count >= 1 and statuses.get(job_id) == "success":
                    terminal += 1
            else:
                if statuses.get(job_id) == "failed_dlq":
                    terminal += 1

        if terminal == len(expected):
            return True, statuses

        if time.monotonic() >= deadline:
            return False, statuses

        await asyncio.sleep(poll_interval)


async def collect_dlq_matches(
    kafka_bootstrap: str,
    dlq_topic: str,
    expected_ids: Set[str],
    timeout_s: float,
) -> Set[str]:
    if not expected_ids:
        return set()

    consumer = AIOKafkaConsumer(
        dlq_topic,
        bootstrap_servers=kafka_bootstrap,
        group_id=None,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )

    found: Set[str] = set()
    await consumer.start()
    try:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline and found != expected_ids:
            batches = await consumer.getmany(timeout_ms=500, max_records=5000)
            if not batches:
                continue
            for records in batches.values():
                for msg in records:
                    try:
                        data = json.loads(msg.value.decode("utf-8"))
                        job_id = data.get("job_id")
                        if job_id in expected_ids:
                            found.add(job_id)
                    except Exception:
                        pass
        return found
    finally:
        await safe_kafka_stop(consumer, "DLQ Kafka consumer")


async def run_duplicate_test(
    *,
    state: EvalState,
    kafka_bootstrap: str,
    topic: str,
    receiver_url: str,
    redis_client,
    timeout_s: float,
):
    print("\n[Idempotency] Publishing the exact same Kafka job twice ...")

    job_id = f"eval-duplicate-{uuid.uuid4()}"
    customer_id = "eval-duplicate-merchant"
    now = time.time()
    submitted = time.perf_counter()
    job = {
        "job_id": job_id,
        "customer_id": customer_id,
        "url": f"{receiver_url}/webhook/healthy",
        "payload": {
            "event": "payment.succeeded",
            "data": {
                "customer_id": customer_id,
                "amount": 10.0,
                "currency": "USD",
                "transaction_id": f"trx-eval-{uuid.uuid4().hex[:16]}",
            },
        },
        "attempt_count": 0,
        "process_after": now,
    }

    await state.register_job(
        job_id,
        JobMeta(
            scenario="duplicate",
            submitted_at=submitted,
            api_latency_s=0.0,
            customer_id=customer_id,
            api_status=202,
        ),
    )

    producer = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap)
    await producer.start()
    try:
        raw = json.dumps(job).encode("utf-8")
        key = customer_id.encode("utf-8")
        await producer.send_and_wait(topic, value=raw, key=key)
        await producer.send_and_wait(topic, value=raw, key=key)
    finally:
        await safe_kafka_stop(producer, "duplicate-test Kafka producer")

    done, _ = await wait_for_phase_completion(
        state=state,
        redis_client=redis_client,
        job_ids=[job_id],
        timeout_s=timeout_s,
    )
    await asyncio.sleep(1.0)  # allow a duplicate redelivery, if any, to surface
    _, callbacks = await state.snapshot()
    rec = callbacks.get(job_id)
    callback_attempts = rec.attempts if rec else 0
    success_count = rec.success_count if rec else 0

    passed = done and success_count == 1 and callback_attempts == 1
    print(f"  Receiver calls:     {callback_attempts}")
    print(f"  Successful effects: {success_count}")
    print(f"  Result:             {'PASS' if passed else 'FAIL'}")
    return passed, job_id


# -----------------------------
# Reporting
# -----------------------------

def phase_report(name: str, results, jobs, callbacks, redis_states, elapsed):
    accepted = [r for r in results if r["ok"]]
    accepted_ids = [r["job_id"] for r in accepted]
    scenarios = Counter(r["scenario"] for r in accepted)

    success_ids = []
    missing_success_ids = []
    duplicate_success_ids = []
    end_to_end_ms = []

    for job_id in accepted_ids:
        meta = jobs.get(job_id)
        rec = callbacks.get(job_id)
        if not meta:
            continue
        if meta.scenario in ("healthy", "flaky"):
            if rec and rec.first_success_at is not None:
                success_ids.append(job_id)
                end_to_end_ms.append(ms(rec.first_success_at - meta.submitted_at))
                if rec.success_count > 1:
                    duplicate_success_ids.append(job_id)
            else:
                missing_success_ids.append(job_id)

    expected_dlq = {
        job_id
        for job_id in accepted_ids
        if jobs.get(job_id) and jobs[job_id].scenario in ("broken", "client_error")
    }
    redis_dlq = {job_id for job_id in expected_dlq if redis_states.get(job_id) == "failed_dlq"}
    redis_success = {
        job_id
        for job_id in accepted_ids
        if redis_states.get(job_id) == "success"
    }

    api_lat_ms = [ms(r["latency"]) for r in results]
    api_failures = len(results) - len(accepted)

    print(f"\n{'=' * 72}")
    print(f"{name.upper()} REPORT")
    print(f"{'=' * 72}")
    print(f"Requests attempted:        {len(results):,}")
    print(f"API accepted (202):        {len(accepted):,}")
    print(f"API failures:              {api_failures:,}")
    print(f"API success rate:          {(len(accepted) / max(1, len(results))) * 100:.3f}%")
    print(f"Ingestion throughput:      {len(results) / max(elapsed, 1e-9):,.1f} req/s")
    print(
        "API latency:               "
        f"p50={percentile(api_lat_ms, 50):.1f} ms  "
        f"p95={percentile(api_lat_ms, 95):.1f} ms  "
        f"p99={percentile(api_lat_ms, 99):.1f} ms"
    )
    print(f"Scenario counts:           {dict(scenarios)}")
    print(f"Successful webhook jobs:   {len(success_ids):,}")
    print(f"Missing successful jobs:   {len(missing_success_ids):,}")
    print(f"Duplicate success effects: {len(duplicate_success_ids):,}")
    print(f"Redis success states:      {len(redis_success):,}")
    print(f"Expected DLQ jobs:         {len(expected_dlq):,}")
    print(f"Redis failed_dlq states:   {len(redis_dlq):,}")

    if end_to_end_ms:
        print(
            "E2E delivery latency:      "
            f"p50={percentile(end_to_end_ms, 50):.1f} ms  "
            f"p95={percentile(end_to_end_ms, 95):.1f} ms  "
            f"p99={percentile(end_to_end_ms, 99):.1f} ms  "
            f"max={max(end_to_end_ms):.1f} ms"
        )

    flaky_attempts = [
        callbacks[job_id].attempts
        for job_id in accepted_ids
        if jobs.get(job_id)
        and jobs[job_id].scenario == "flaky"
        and job_id in callbacks
    ]
    broken_attempts = [
        callbacks[job_id].attempts
        for job_id in accepted_ids
        if jobs.get(job_id)
        and jobs[job_id].scenario == "broken"
        and job_id in callbacks
    ]
    client_attempts = [
        callbacks[job_id].attempts
        for job_id in accepted_ids
        if jobs.get(job_id)
        and jobs[job_id].scenario == "client_error"
        and job_id in callbacks
    ]

    if flaky_attempts:
        print(f"Flaky attempts/job:        min={min(flaky_attempts)}, max={max(flaky_attempts)}")
    if broken_attempts:
        print(f"Broken attempts/job:       min={min(broken_attempts)}, max={max(broken_attempts)}")
    if client_attempts:
        print(f"4xx attempts/job:          min={min(client_attempts)}, max={max(client_attempts)}")

    print(f"{'=' * 72}")

    return {
        "name": name,
        "requests": len(results),
        "accepted": len(accepted),
        "api_failures": api_failures,
        "api_success_rate": len(accepted) / max(1, len(results)),
        "ingestion_req_s": len(results) / max(elapsed, 1e-9),
        "api_p50_ms": percentile(api_lat_ms, 50),
        "api_p95_ms": percentile(api_lat_ms, 95),
        "api_p99_ms": percentile(api_lat_ms, 99),
        "successful_webhooks": len(success_ids),
        "missing_successes": len(missing_success_ids),
        "duplicate_success_effects": len(duplicate_success_ids),
        "expected_dlq": len(expected_dlq),
        "redis_dlq": len(redis_dlq),
        "e2e_p50_ms": percentile(end_to_end_ms, 50),
        "e2e_p95_ms": percentile(end_to_end_ms, 95),
        "e2e_p99_ms": percentile(end_to_end_ms, 99),
        "expected_dlq_ids": sorted(expected_dlq),
        "missing_success_ids": missing_success_ids[:100],
        "duplicate_success_ids": duplicate_success_ids[:100],
    }


async def main():
    parser = argparse.ArgumentParser(description="TaskFlow end-to-end high-volume evaluator")
    parser.add_argument("--api-url", default="http://localhost:8000/payments")
    parser.add_argument("--receiver-bind-host", default="0.0.0.0")
    parser.add_argument("--receiver-port", type=int, default=9100)
    parser.add_argument(
        "--receiver-url",
        default="http://localhost:9100",
        help="URL TaskFlow workers can use to reach this evaluator. If workers run in Docker, use http://host.docker.internal:9100.",
    )
    parser.add_argument("--kafka-bootstrap", default="localhost:29092")
    parser.add_argument("--topic", default="webhooks")
    parser.add_argument("--dlq-topic", default="webhooks.dlq")
    parser.add_argument("--redis-url", default="redis://localhost:6379")

    parser.add_argument("--volume-requests", type=int, default=20000)
    parser.add_argument("--volume-concurrency", type=int, default=300)
    parser.add_argument("--merchants", type=int, default=1000)

    parser.add_argument("--resilience-requests", type=int, default=40)
    parser.add_argument("--resilience-concurrency", type=int, default=20)
    parser.add_argument("--healthy-ratio", type=float, default=0.60)
    parser.add_argument("--flaky-ratio", type=float, default=0.25)
    parser.add_argument("--broken-ratio", type=float, default=0.10)
    parser.add_argument("--client-error-ratio", type=float, default=0.05)
    parser.add_argument("--flaky-failures", type=int, default=2)

    parser.add_argument("--request-timeout", type=float, default=10.0)
    parser.add_argument("--completion-timeout", type=float, default=180.0)
    parser.add_argument("--dlq-scan-timeout", type=float, default=15.0)
    parser.add_argument("--receiver-delay-ms", type=int, default=0)
    parser.add_argument("--skip-resilience", action="store_true")
    parser.add_argument("--skip-duplicate", action="store_true")
    parser.add_argument("--report-file", default="taskflow_e2e_report.json")
    args = parser.parse_args()

    ratios = {
        "healthy": args.healthy_ratio,
        "flaky": args.flaky_ratio,
        "broken": args.broken_ratio,
        "client_error": args.client_error_ratio,
    }
    if abs(sum(ratios.values()) - 1.0) > 1e-6:
        raise SystemExit("Resilience scenario ratios must sum to 1.0")

    state = EvalState(args.flaky_failures, args.receiver_delay_ms)
    app = build_receiver_app(state)
    server, server_task = await start_receiver(app, args.receiver_bind_host, args.receiver_port)
    redis_client = aioredis.from_url(args.redis_url, decode_responses=True)

    report = {
        "started_at_epoch": time.time(),
        "config": vars(args),
        "phases": [],
    }

    try:
        await preflight(args.api_url, args.receiver_url, args.kafka_bootstrap, args.topic)
        await redis_client.ping()
        print("  Redis:           OK")

        # Phase 1: high-volume happy path. This is the capacity test.
        volume_results, volume_elapsed = await run_ingestion_phase(
            name="volume",
            state=state,
            api_url=args.api_url,
            receiver_url=args.receiver_url,
            total=args.volume_requests,
            concurrency=args.volume_concurrency,
            merchants=args.merchants,
            ratios={"healthy": 1.0},
            request_timeout=args.request_timeout,
        )
        volume_ids = [r["job_id"] for r in volume_results if r["ok"]]
        print(f"\n[Volume] Waiting for {len(volume_ids):,} accepted jobs to be delivered end-to-end ...")
        volume_complete, volume_redis = await wait_for_phase_completion(
            state=state,
            redis_client=redis_client,
            job_ids=volume_ids,
            timeout_s=args.completion_timeout,
        )
        print(f"  Completion:      {'ALL TERMINAL' if volume_complete else 'TIMEOUT / PARTIAL'}")
        jobs, callbacks = await state.snapshot()
        volume_report = phase_report(
            "volume", volume_results, jobs, callbacks, volume_redis, volume_elapsed
        )
        volume_report["all_terminal_before_timeout"] = volume_complete
        report["phases"].append(volume_report)

        # Phase 2: smaller fault-injection test so retries/DLQ do not dominate capacity numbers.
        if not args.skip_resilience and args.resilience_requests > 0:
            resilience_results, resilience_elapsed = await run_ingestion_phase(
                name="resilience",
                state=state,
                api_url=args.api_url,
                receiver_url=args.receiver_url,
                total=args.resilience_requests,
                concurrency=args.resilience_concurrency,
                merchants=max(10, min(args.merchants, args.resilience_requests)),
                ratios=ratios,
                request_timeout=args.request_timeout,
            )
            resilience_ids = [r["job_id"] for r in resilience_results if r["ok"]]
            print(f"\n[Resilience] Waiting for {len(resilience_ids):,} jobs to reach success or DLQ ...")
            resilience_complete, resilience_redis = await wait_for_phase_completion(
                state=state,
                redis_client=redis_client,
                job_ids=resilience_ids,
                timeout_s=args.completion_timeout,
            )
            print(f"  Completion:      {'ALL TERMINAL' if resilience_complete else 'TIMEOUT / PARTIAL'}")
            jobs, callbacks = await state.snapshot()
            resilience_report = phase_report(
                "resilience",
                resilience_results,
                jobs,
                callbacks,
                resilience_redis,
                resilience_elapsed,
            )
            resilience_report["all_terminal_before_timeout"] = resilience_complete

            expected_dlq = set(resilience_report["expected_dlq_ids"])
            print(f"\n[DLQ] Scanning {args.dlq_topic} for {len(expected_dlq)} expected failed jobs ...")
            dlq_found = await collect_dlq_matches(
                args.kafka_bootstrap,
                args.dlq_topic,
                expected_dlq,
                args.dlq_scan_timeout,
            )
            print(f"  Found in DLQ:    {len(dlq_found)}/{len(expected_dlq)}")
            resilience_report["dlq_topic_found"] = len(dlq_found)
            resilience_report["dlq_topic_missing_ids"] = sorted(expected_dlq - dlq_found)[:100]
            report["phases"].append(resilience_report)

        # Phase 3: exact duplicate message injected directly into Kafka.
        if not args.skip_duplicate:
            duplicate_passed, duplicate_job_id = await run_duplicate_test(
                state=state,
                kafka_bootstrap=args.kafka_bootstrap,
                topic=args.topic,
                receiver_url=args.receiver_url,
                redis_client=redis_client,
                timeout_s=min(args.completion_timeout, 60.0),
            )
            report["idempotency"] = {
                "passed": duplicate_passed,
                "job_id": duplicate_job_id,
            }

        report["finished_at_epoch"] = time.time()
        with open(args.report_file, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)

        print(f"\nDetailed JSON report written to: {args.report_file}")

        # Final gate. These are intentionally strict.
        volume = report["phases"][0]
        checks = {
            "API acceptance >= 99.9%": volume["api_success_rate"] >= 0.999,
            "No missing healthy deliveries": volume["missing_successes"] == 0,
            "No duplicate successful effects": volume["duplicate_success_effects"] == 0,
            "Volume completed before timeout": volume["all_terminal_before_timeout"],
        }

        if len(report["phases"]) > 1:
            resil = report["phases"][1]
            checks.update({
                "Resilience completed before timeout": resil["all_terminal_before_timeout"],
                "All expected DLQ jobs in Redis": resil["redis_dlq"] == resil["expected_dlq"],
                "All expected DLQ jobs in Kafka": resil.get("dlq_topic_found", 0) == resil["expected_dlq"],
                "No duplicate effects in resilience": resil["duplicate_success_effects"] == 0,
            })

        if "idempotency" in report:
            checks["Duplicate Kafka job had one side effect"] = report["idempotency"]["passed"]

        print(f"\n{'=' * 72}")
        print("FINAL EVALUATION GATE")
        print(f"{'=' * 72}")
        for label, passed in checks.items():
            print(f"{'PASS' if passed else 'FAIL':4}  {label}")
        overall = all(checks.values())
        print(f"{'=' * 72}")
        print(f"OVERALL: {'PASS' if overall else 'FAIL'}")

        if not overall:
            raise SystemExit(2)

    finally:
        try:
            await redis_client.aclose()
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            print(f"  WARNING: Redis shutdown raised {type(exc).__name__}: {exc}")

        server.should_exit = True
        try:
            await server_task
        except asyncio.CancelledError:
            pass


if __name__ == "__main__":
    asyncio.run(main())
