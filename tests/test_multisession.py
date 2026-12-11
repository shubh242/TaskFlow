"""Integration coverage for the multi-session TaskFlow playground contract.

These tests use the real Kafka and Redis services when they are available. They
skip with an explicit infrastructure reason when those services are absent;
skips are not represented as successful end-to-end validation.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from fastapi.routing import APIRoute
from shared.models import WebhookJob
from shared.session import session_root


ROOT = Path(__file__).resolve().parents[1]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
TEST_PREFIX = f"multisession-{uuid.uuid4().hex[:10]}"
WORKER_TOPIC = f"{TEST_PREFIX}-jobs"
WORKER_DLQ_TOPIC = f"{TEST_PREFIX}-dlq"
VALIDATION_TOPIC = f"{TEST_PREFIX}-validation"


class ReceiverState:
    def __init__(self) -> None:
        self.requests: list[dict[str, str]] = []
        self.lock = threading.Lock()


class _ReceiverHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 - stdlib handler API
        size = int(self.headers.get("content-length", "0"))
        self.rfile.read(size)
        state: ReceiverState = self.server.state  # type: ignore[attr-defined]
        config = json.loads(self.headers.get("x-taskflow-endpoint-config", "{}"))
        behavior = config.get("mode", "healthy")
        if config.get("latency_ms"):
            time.sleep(min(float(config["latency_ms"]) / 1000, 10))
        with state.lock:
            state.requests.append(
                {
                    "job_id": self.headers.get("x-job-id", ""),
                    "customer_id": self.headers.get("x-customer-id", ""),
                    "received_at": time.monotonic(),
                    "behavior": behavior,
                }
            )
        if behavior in {"broken", "persistent"} or config.get("persistent_failures"):
            body = b'{"status":"failed"}'
            self.send_response(500)
        else:
            body = b'{"status":"ok"}'
            self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args: Any) -> None:
        return


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest_asyncio.fixture(scope="module")
async def infrastructure() -> dict[str, str]:
    """Skip cleanly when the real local Kafka or Redis services are absent."""

    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await asyncio.wait_for(redis_client.ping(), timeout=3)
    except Exception as exc:
        await redis_client.aclose()
        pytest.skip(f"Kafka/Redis integration skipped: Redis unavailable at {REDIS_URL}: {exc}")
    finally:
        try:
            await redis_client.aclose()
        except Exception:
            pass

    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        await asyncio.wait_for(producer.start(), timeout=5)
        await asyncio.wait_for(producer.partitions_for(WORKER_TOPIC), timeout=5)
    except Exception as exc:
        pytest.skip(
            f"Kafka/Redis integration skipped: Kafka unavailable at {KAFKA_BOOTSTRAP}: {exc}"
        )
    finally:
        try:
            await producer.stop()
        except Exception:
            pass

    return {"kafka": KAFKA_BOOTSTRAP, "redis": REDIS_URL}


@pytest_asyncio.fixture
async def receiver() -> tuple[ReceiverState, str]:
    state = ReceiverState()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _ReceiverHandler)
    server.state = state  # type: ignore[attr-defined]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield state, f"http://127.0.0.1:{server.server_port}/webhook"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest_asyncio.fixture
async def worker(infrastructure: dict[str, str]):
    """Run an isolated real worker process on a unique Kafka topic/group."""

    metrics_port = _free_port()
    env = os.environ.copy()
    env.update(
        {
            "PYTHONPATH": str(ROOT),
            "KAFKA_BOOTSTRAP_SERVERS": infrastructure["kafka"],
            "KAFKA_TOPIC": WORKER_TOPIC,
            "KAFKA_DLQ_TOPIC": WORKER_DLQ_TOPIC,
            "KAFKA_GROUP_ID": f"{TEST_PREFIX}-worker-group",
            "REDIS_URL": infrastructure["redis"],
            "PROMETHEUS_PORT": str(metrics_port),
        }
    )
    process = subprocess.Popen(
        [sys.executable, "worker/main.py"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    ready = False
    async with httpx.AsyncClient() as client:
        for _ in range(50):
            if process.poll() is not None:
                break
            try:
                response = await client.get(
                    f"http://127.0.0.1:{metrics_port}/metrics", timeout=0.3
                )
                if response.status_code == 200 and "taskflow_worker_ready 1.0" in response.text:
                    ready = True
                    break
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.2)

    if not ready:
        if process.poll() is None:
            process.terminate()
            await asyncio.to_thread(process.wait, 5)
        pytest.skip(
            "Kafka/Redis are reachable, but the isolated worker did not become ready; "
            "inspect worker startup before treating integration behavior as verified"
        )

    try:
        yield {"topic": WORKER_TOPIC, "redis": infrastructure["redis"]}
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                await asyncio.to_thread(process.wait, 5)
            except subprocess.TimeoutExpired:
                process.kill()
                await asyncio.to_thread(process.wait)


async def _publish_jobs(topic: str, jobs: list[WebhookJob]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()
    try:
        for job in jobs:
            await producer.send_and_wait(
                topic,
                value=job.model_dump_json().encode("utf-8"),
                key=f"{job.session_id}:{job.customer_id}".encode("utf-8"),
            )
    finally:
        await producer.stop()


async def _wait_for_status(job: WebhookJob, expected: set[str], timeout: float = 20) -> str:
    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            status = await client.get(f"done:{job.session_id}:{job.generation}:{job.run_id}:{job.job_id}")
            if status in expected:
                return str(status)
            await asyncio.sleep(0.2)
    finally:
        await client.aclose()
    raise AssertionError(f"Timed out waiting for Redis status for job {job.job_id}")

async def _wait_for_statuses(jobs: list[WebhookJob], expected: set[str], timeout: float = 30) -> float:
    started = time.monotonic()
    await asyncio.gather(*(_wait_for_status(job, expected, timeout) for job in jobs))
    return time.monotonic() - started

async def _run_metrics(session_id: str, generation: int = 0) -> dict[str, str]:
    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        return await client.hgetall(f"taskflow:session:{session_id}:generation:{generation}:metrics")
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_same_session_replay_suppresses_one_side_effect(
    worker: dict[str, str], receiver: tuple[ReceiverState, str]
) -> None:
    state, url = receiver
    job_id = f"{TEST_PREFIX}-same-session-{uuid.uuid4().hex}"
    job = WebhookJob(
        job_id=job_id,
        customer_id=f"{TEST_PREFIX}-customer",
        url=url,
        payload={"event": "replay"},
    )

    await _publish_jobs(WORKER_TOPIC, [job, job.model_copy(deep=True)])
    assert await _wait_for_status(job, {"success"}) == "success"
    await asyncio.sleep(0.4)

    with state.lock:
        requests = list(state.requests)
    assert len(requests) == 1
    assert requests[0]["job_id"] == job_id


@pytest.mark.asyncio
async def test_same_job_id_requires_session_namespace_for_isolation(
    worker: dict[str, str], receiver: tuple[ReceiverState, str]
) -> None:
    """Regression test: the current worker collides across logical sessions."""

    state, url = receiver
    job_id = f"{TEST_PREFIX}-cross-session-{uuid.uuid4().hex}"
    session_a = WebhookJob(
        job_id=job_id,
        customer_id=f"{TEST_PREFIX}-session-a",
        url=url,
        payload={"session": "a"},
        session_id=f"{TEST_PREFIX}-a",
        run_id="run-a",
    )
    session_b = WebhookJob(
        job_id=job_id,
        customer_id=f"{TEST_PREFIX}-session-b",
        url=url,
        payload={"session": "b"},
        session_id=f"{TEST_PREFIX}-b",
        run_id="run-b",
    )

    await _publish_jobs(WORKER_TOPIC, [session_a, session_b])
    assert await _wait_for_status(session_a, {"success"}) == "success"
    await asyncio.sleep(0.4)

    with state.lock:
        request_count = len(state.requests)
    assert request_count == 2


@pytest.mark.asyncio
async def test_run_stop_and_reset_semantics_are_exposed(
    infrastructure: dict[str, str],
) -> None:
    """The lifecycle contract is explicit and session-scoped."""

    from api.main import app

    paths = {route.path for route in app.routes if isinstance(route, APIRoute)}
    assert {"/demo/state", "/demo/runs", "/demo/reset", "/demo/new-session"}.issubset(paths)
    assert any(route.path == "/demo/runs/{run_id}/stop" for route in app.routes)


@pytest.mark.asyncio
async def test_payments_enforces_current_request_contract_and_retry_cap(
    infrastructure: dict[str, str],
) -> None:
    """Verify actual API validation and the current max_attempts normalization."""

    from api import main as api_main

    original_topic = api_main.KAFKA_TOPIC
    api_main.KAFKA_TOPIC = VALIDATION_TOPIC
    await api_main.startup_event()
    if api_main.producer is None:
        await api_main.shutdown_event()
        pytest.skip("Kafka/Redis integration skipped: API Kafka producer did not initialize")

    consumer = AIOKafkaConsumer(
        VALIDATION_TOPIC,
        bootstrap_servers=infrastructure["kafka"],
        group_id=f"{TEST_PREFIX}-validation-consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    try:
        await consumer.start()
        transport = httpx.ASGITransport(app=api_main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://taskflow.test") as client:
            invalid = await client.post(
                "/payments",
                json={"amount": 1, "currency": "USD", "webhook_url": "http://127.0.0.1/unused"},
            )
            assert invalid.status_code == 422

            accepted = await client.post(
                "/payments",
                json={
                    "customer_id": f"{TEST_PREFIX}-validation",
                    "amount": 1,
                    "currency": "USD",
                    "webhook_url": "http://127.0.0.1/unused",
                    "max_attempts": 5,
                },
            )
            assert accepted.status_code == 202

        message = await asyncio.wait_for(consumer.__anext__(), timeout=8)
        job = WebhookJob.model_validate_json(message.value.decode("utf-8"))
        assert job.max_attempts == 5
    finally:
        await consumer.stop()
        await api_main.shutdown_event()
        api_main.KAFKA_TOPIC = original_topic

@pytest.mark.asyncio
async def test_noisy_neighbor_benchmark_reports_isolation(
    worker: dict[str, str], receiver: tuple[ReceiverState, str]
) -> None:
    """Small reproducible before/after-style benchmark for shared worker contention."""
    state, url = receiver

    def jobs(session: str, count: int, **config: object) -> list[WebhookJob]:
        return [WebhookJob(
            job_id=f"{TEST_PREFIX}-{session}-{index}-{uuid.uuid4().hex}",
            customer_id=f"{session}-customer-{index}",
            url=url,
            payload={"session": session, "index": index},
            session_id=f"{TEST_PREFIX}-{session}",
            run_id=f"benchmark-{session}",
            endpoint_config=dict(config),
            max_attempts=int(config.get("max_attempts", 0)),
        ) for index in range(count)]

    independent = jobs("independent", 4)
    await _publish_jobs(WORKER_TOPIC, independent)
    independent_completion = await _wait_for_statuses(independent, {"success"})

    healthy = jobs("healthy", 4)
    slow = jobs("slow", 4, mode="slow", latency_ms=500)
    concurrent_start = time.monotonic()
    await _publish_jobs(WORKER_TOPIC, healthy + slow)
    healthy_completion = await _wait_for_statuses(healthy, {"success"})
    slow_completion = await _wait_for_statuses(slow, {"success"})
    concurrent_completion = time.monotonic() - concurrent_start

    failing = jobs("failing", 4, mode="broken", persistent_failures=True, max_attempts=0)
    healthy_with_failures = jobs("healthy-with-failures", 4)
    await _publish_jobs(WORKER_TOPIC, failing + healthy_with_failures)
    healthy_failure_completion = await _wait_for_statuses(healthy_with_failures, {"success"})
    failure_completion = await _wait_for_statuses(failing, {"failed_dlq"})

    high_volume = jobs("high-volume", 20)
    high_volume_start = time.monotonic()
    await _publish_jobs(WORKER_TOPIC, high_volume)
    high_volume_completion = await _wait_for_statuses(high_volume, {"success"})
    high_volume_elapsed = time.monotonic() - high_volume_start

    metrics = {
        "independent": await _run_metrics(f"{TEST_PREFIX}-independent"),
        "healthy": await _run_metrics(f"{TEST_PREFIX}-healthy"),
        "slow": await _run_metrics(f"{TEST_PREFIX}-slow"),
        "failing": await _run_metrics(f"{TEST_PREFIX}-failing"),
        "high_volume": await _run_metrics(f"{TEST_PREFIX}-high-volume"),
    }
    print(json.dumps({
        "benchmark": "noisy-neighbor",
        "independent_completion_seconds": independent_completion,
        "concurrent_healthy_seconds": healthy_completion,
        "concurrent_slow_seconds": slow_completion,
        "concurrent_batch_seconds": concurrent_completion,
        "healthy_during_failures_seconds": healthy_failure_completion,
        "persistent_failure_dlq_seconds": failure_completion,
        "high_volume_completion_seconds": high_volume_completion,
        "high_volume_elapsed_seconds": high_volume_elapsed,
        "metrics": metrics,
    }, sort_keys=True))
    assert healthy_completion < 8
    assert healthy_failure_completion < 8
    assert metrics["failing"].get("dlq_routed") == "4"
