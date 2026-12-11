import os
import json
import logging
import asyncio
import time
import uuid
from datetime import datetime, timezone
import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
import redis.asyncio as aioredis
from prometheus_client import start_http_server, Counter, Histogram, Gauge

from shared.models import WebhookJob
from shared.session import generation_root

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("taskflow-worker")

# Prometheus Metrics
JOBS_PROCESSED_TOTAL = Counter(
    "taskflow_worker_jobs_processed_total",
    "Total number of jobs processed by status",
    ["status"]
)
JOB_DURATION = Histogram(
    "taskflow_worker_job_duration_seconds",
    "Job processing duration in seconds"
)
RETRIES_TOTAL = Counter(
    "taskflow_worker_retries_total",
    "Total number of retried jobs"
)
DELIVERIES_TOTAL = Counter(
    "taskflow_worker_deliveries_total",
    "Webhook delivery outcomes by status",
    ["status"]
)
DUPLICATES_TOTAL = Counter(
    "taskflow_worker_duplicate_suppressed_total",
    "Duplicate jobs suppressed by Redis idempotency guard"
)
ACTIVE_RETRIES = Gauge(
    "taskflow_worker_active_retries",
    "Jobs currently waiting for a retry"
)
INFLIGHT_JOBS = Gauge(
    "taskflow_worker_inflight_jobs",
    "Jobs currently being delivered"
)
WORKER_READY = Gauge(
    "taskflow_worker_ready",
    "Whether the worker has connected to Redis and Kafka"
)
PROCESSING_LEASE_SECONDS = int(os.getenv("TASKFLOW_PROCESSING_LEASE_SECONDS", "300"))
async def session_incr(redis_client, job: WebhookJob, field: str, amount: int = 1):
    root = generation_root(job.session_id, job.generation)
    await redis_client.hincrby(f"{root}:metrics", field, amount)
    await redis_client.hincrby(f"{root}:run:{job.run_id}:metrics", field, amount)
    await redis_client.expire(f"{root}:metrics", 7 * 24 * 3600)
    await redis_client.expire(f"{root}:run:{job.run_id}:metrics", 7 * 24 * 3600)

async def record_event(redis_client, job: WebhookJob, state: str, **extra):
    event = {"time": datetime.now(timezone.utc).isoformat(), "job_id": job.job_id, "customer_id": job.customer_id, "session_id": job.session_id, "run_id": job.run_id, "generation": job.generation, "state": state, "attempt": job.attempt_count, **extra}
    key = f"{generation_root(job.session_id, job.generation)}:events"
    await redis_client.lpush(key, json.dumps(event))
    await redis_client.ltrim(key, 0, 199)
    await redis_client.expire(key, 7 * 24 * 3600)

async def mark_run_complete_if_ready(redis_client, job: WebhookJob):
    run_key = f"taskflow:session:{job.session_id}:run:{job.run_id}"
    if not await redis_client.exists(run_key):
        return
    run = await redis_client.hgetall(run_key)
    if run.get("status") not in {"processing", "stopped"} or not run.get("submission_completed_at"):
        return
    pending_key = f"{generation_root(job.session_id, job.generation)}:run:{job.run_id}:pending"
    if await redis_client.scard(pending_key):
        return
    completed_at = time.time()
    started_at = float(run.get("started_at", completed_at))
    submission_completed_at = float(run["submission_completed_at"])
    run_metrics = await redis_client.hgetall(f"{generation_root(job.session_id, job.generation)}:run:{job.run_id}:metrics")
    latency_key = f"{generation_root(job.session_id, job.generation)}:run:{job.run_id}:latencies"
    latencies = [float(value) for value in await redis_client.lrange(latency_key, 0, 999)]
    latencies.sort()
    def percentile(percent: float) -> float:
        if not latencies:
            return 0.0
        return latencies[min(len(latencies) - 1, int(round((len(latencies) - 1) * percent)))]
    accepted = int(run_metrics.get("unique_jobs_accepted", 0))
    attempts = int(run_metrics.get("delivery_attempts", 0))
    ingestion_window = max(submission_completed_at - started_at, 0.001)
    delivery_window = max(completed_at - submission_completed_at, 0.001)
    await redis_client.hset(run_key, mapping={
        "status": "completed",
        "completed_at": completed_at,
        "final_terminal_at": completed_at,
        "completion_duration_seconds": completed_at - started_at,
        "ingestion_throughput": accepted / ingestion_window,
        "delivery_throughput": attempts / delivery_window,
        "end_to_end_latency_seconds": completed_at - started_at,
        "latency_p50_seconds": percentile(0.50),
        "latency_p95_seconds": percentile(0.95),
    })
    await redis_client.srem("taskflow:active_runs", f"{job.session_id}:{job.run_id}")
    await redis_client.delete(f"taskflow:active_run:{job.session_id}:{job.run_id}")

async def remove_pending(redis_client, job: WebhookJob, terminal_delivery: bool = False):
    root = generation_root(job.session_id, job.generation)
    await redis_client.srem(f"{root}:pending", job.job_id)
    await redis_client.srem(f"{root}:run:{job.run_id}:pending", job.job_id)
    if terminal_delivery:
        latency_key = f"{root}:run:{job.run_id}:latencies"
        await redis_client.rpush(latency_key, max(0.0, time.time() - job.accepted_at))
        await redis_client.ltrim(latency_key, 0, 999)
        await redis_client.expire(latency_key, 7 * 24 * 3600)
    await mark_run_complete_if_ready(redis_client, job)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "webhooks")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "webhooks.dlq")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "taskflow-worker-group")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
HTTP_TIMEOUT = 10.0
MAX_ATTEMPTS = 5
MAX_CONCURRENT_DELIVERIES = int(os.getenv("TASKFLOW_WORKER_CONCURRENCY", "8"))
MAX_SCHEDULED_MESSAGES = max(MAX_CONCURRENT_DELIVERIES * 4, MAX_CONCURRENT_DELIVERIES)

async def worker_health_loop(redis_client):
    """Keep readiness truthful after startup dependency failures."""
    while True:
        try:
            await redis_client.ping()
            WORKER_READY.set(1)
        except Exception:
            WORKER_READY.set(0)
        await asyncio.sleep(2)

async def process_job(job: WebhookJob, http_client: httpx.AsyncClient) -> str:
    """
    Delivers the webhook payload to the registered URL.
    Returns:
      - "success" if HTTP 2xx
      - "dlq" if HTTP 4xx (non-retryable client error)
      - "retry" if HTTP 5xx or connection/timeout error
    """
    try:
        logger.info(f"Delivering webhook for job {job.job_id} to {job.url} (Attempt {job.attempt_count + 1})")

        logger.info(f"{job}")
        response = await http_client.post(
            job.url,
            json=job.payload,
            headers={
                "X-Job-Id": job.job_id,
                "X-Attempt-Count": str(job.attempt_count),
                "X-Customer-Id": job.customer_id,
                "X-TaskFlow-Session": job.session_id,
                "X-TaskFlow-Run": job.run_id,
                "X-TaskFlow-Generation": str(job.generation),
                "X-TaskFlow-Endpoint-Config": json.dumps(job.endpoint_config, separators=(",", ":"))
            },
            timeout=HTTP_TIMEOUT
        )
        
        if 200 <= response.status_code < 300:
            logger.info(f"Successfully delivered job {job.job_id} (Status {response.status_code})")
            return "success"
        elif 400 <= response.status_code < 500:
            logger.warning(f"Non-retryable client error for job {job.job_id} (Status {response.status_code})")
            return "dlq"
        else:
            logger.warning(f"Server error for job {job.job_id} (Status {response.status_code})")
            return "retry"
            
    except httpx.HTTPError as e:
        logger.warning(f"HTTP connection error during delivery for job {job.job_id}: {str(e)}")
        return "retry"

async def process_message(msg, redis_client, producer, http_client, delivery_slots) -> bool:
    """Process one Kafka record without committing its source offset.

    The caller commits only contiguous completed offsets per partition. A false
    result is recoverable: the caller seeks back to the oldest outstanding
    record, so no later record can be committed past it.
    """
    status_key = None
    processing_value = None
    claim_token = None
    try:
        msg_val = msg.value.decode("utf-8")
        logger.info("Consumed message from partition %s at offset %s", msg.partition, msg.offset)
        job = WebhookJob(**json.loads(msg_val))

        status_key = f"done:{job.session_id}:{job.generation}:{job.run_id}:{job.job_id}"
        claim_token = uuid.uuid4().hex
        processing_value = f"processing:{claim_token}"
        is_new = await redis_client.set(
            status_key, processing_value, nx=True, ex=PROCESSING_LEASE_SECONDS
        )

        if not is_new:
            current_status = await redis_client.get(status_key)
            if current_status in ("success", "failed_dlq") or (current_status or "").startswith(("processing:", "dlq_pending:")):
                JOBS_PROCESSED_TOTAL.labels(status="duplicate").inc()
                DUPLICATES_TOTAL.inc()
                await session_incr(redis_client, job, "duplicate_side_effects_suppressed")
                if current_status in ("success", "failed_dlq"):
                    await remove_pending(redis_client, job)
                await record_event(redis_client, job, "duplicate_suppressed")
                return True

        if job.attempt_count > 0:
            ACTIVE_RETRIES.dec()
            await session_incr(redis_client, job, "active_retries", -1)

        wait_time = job.process_after - time.time()
        if wait_time > 0:
            logger.info("Job %s is scheduled for later; waiting %.2fs", job.job_id, wait_time)
            await asyncio.sleep(wait_time)

        async with delivery_slots:
            start_time = time.perf_counter()
            await redis_client.hsetnx(
                f"taskflow:session:{job.session_id}:run:{job.run_id}",
                "first_delivery_at",
                time.time(),
            )
            await session_incr(redis_client, job, "delivery_attempts")
            await session_incr(redis_client, job, "in_flight_jobs")
            INFLIGHT_JOBS.inc()
            try:
                result = await process_job(job, http_client)
            finally:
                INFLIGHT_JOBS.dec()
                await session_incr(redis_client, job, "in_flight_jobs", -1)
            JOB_DURATION.observe(time.perf_counter() - start_time)

        if result == "success":
            await redis_client.set(status_key, "success", ex=86400)
            JOBS_PROCESSED_TOTAL.labels(status="success").inc()
            DELIVERIES_TOTAL.labels(status="success").inc()
            await session_incr(redis_client, job, "successful_deliveries")
            await remove_pending(redis_client, job, terminal_delivery=True)
            await record_event(redis_client, job, "delivered")
            return True

        if result == "dlq":
            await redis_client.set(status_key, f"dlq_pending:{claim_token}", ex=PROCESSING_LEASE_SECONDS)
            await producer.send_and_wait(
                KAFKA_DLQ_TOPIC,
                value=job.model_dump_json().encode("utf-8"),
                key=f"{job.session_id}:{job.customer_id}".encode("utf-8"),
            )
            await redis_client.set(status_key, "failed_dlq", ex=86400)
            JOBS_PROCESSED_TOTAL.labels(status="dlq").inc()
            DELIVERIES_TOTAL.labels(status="dlq").inc()
            await session_incr(redis_client, job, "dlq_routed")
            await remove_pending(redis_client, job, terminal_delivery=True)
            await record_event(redis_client, job, "dlq")
            return True

        await redis_client.delete(status_key)
        if job.attempt_count < job.max_attempts:
            job.attempt_count += 1
            backoff = 2.0 ** job.attempt_count
            job.process_after = time.time() + backoff
            await producer.send_and_wait(
                KAFKA_TOPIC,
                value=job.model_dump_json().encode("utf-8"),
                key=f"{job.session_id}:{job.customer_id}".encode("utf-8"),
            )
            JOBS_PROCESSED_TOTAL.labels(status="retry").inc()
            RETRIES_TOTAL.inc()
            ACTIVE_RETRIES.inc()
            await session_incr(redis_client, job, "scheduled_retries")
            await session_incr(redis_client, job, "active_retries")
            await record_event(redis_client, job, "retry_scheduled", backoff_seconds=backoff)
            return True

        await redis_client.set(status_key, f"dlq_pending:{claim_token}", ex=PROCESSING_LEASE_SECONDS)
        await producer.send_and_wait(
            KAFKA_DLQ_TOPIC,
            value=job.model_dump_json().encode("utf-8"),
            key=f"{job.session_id}:{job.customer_id}".encode("utf-8"),
        )
        await redis_client.set(status_key, "failed_dlq", ex=86400)
        JOBS_PROCESSED_TOTAL.labels(status="dlq").inc()
        DELIVERIES_TOTAL.labels(status="dlq").inc()
        await session_incr(redis_client, job, "dlq_routed")
        await remove_pending(redis_client, job, terminal_delivery=True)
        await record_event(redis_client, job, "dlq")
        return True
    except asyncio.CancelledError:
        if status_key and processing_value and claim_token:
            current_status = await redis_client.get(status_key)
            if current_status in (processing_value, f"dlq_pending:{claim_token}"):
                await redis_client.delete(status_key)
        raise
    except Exception as exc:
        logger.error("Error processing partition %s offset %s: %s", msg.partition, msg.offset, exc)
        JOBS_PROCESSED_TOTAL.labels(status="error").inc()
        if status_key and processing_value and claim_token:
            current_status = await redis_client.get(status_key)
            if current_status in (processing_value, f"dlq_pending:{claim_token}"):
                await redis_client.delete(status_key)
            return False
        # A malformed record has no recoverable job identity. It cannot be
        # retried safely, so allow the source offset to advance.
        return True

async def main():
    logger.info("Starting TaskFlow Worker...")
    
    # Start Prometheus HTTP server
    prom_port = int(os.getenv("PROMETHEUS_PORT", "8001"))
    start_http_server(prom_port)
    logger.info(f"Prometheus HTTP server started on port {prom_port}")
    
    # Initialize Redis Client
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    await redis_client.ping()
    logger.info(f"Redis Client connected to {REDIS_URL}")
    
    # Initialize Kafka Consumer & Producer
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )
    
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    
    await consumer.start()
    await producer.start()
    WORKER_READY.set(1)
    health_task = asyncio.create_task(worker_health_loop(redis_client))
    logger.info(f"Kafka Consumer & Producer started on {KAFKA_BOOTSTRAP_SERVERS}")
    
    async with httpx.AsyncClient() as http_client:
        delivery_slots = asyncio.Semaphore(MAX_CONCURRENT_DELIVERIES)
        key_locks = {}
        inflight = set()
        pending = {}
        next_offsets = {}

        async def run_guarded(msg):
            key = msg.key or f"{msg.topic}:{msg.partition}".encode()
            entry = key_locks.get(key)
            if entry is None:
                entry = {"lock": asyncio.Lock(), "refs": 0}
                key_locks[key] = entry
            entry["refs"] += 1
            try:
                async with entry["lock"]:
                    return msg, await process_message(msg, redis_client, producer, http_client, delivery_slots)
            finally:
                entry["refs"] -= 1
                if entry["refs"] == 0 and not entry["lock"].locked():
                    key_locks.pop(key, None)

        async def handle_completed(done):
            failed = False
            for task in done:
                msg, completed = task.result()
                tp = TopicPartition(msg.topic, msg.partition)
                pending.setdefault(tp, {})[msg.offset] = completed
                if not completed:
                    failed = True

            if failed:
                # Do not commit around a recoverable gap. Cancel later work,
                # seek each affected partition to its oldest outstanding record,
                # and let Redis idempotency suppress effects already completed.
                for task in list(inflight):
                    task.cancel()
                if inflight:
                    await asyncio.gather(*inflight, return_exceptions=True)
                for tp, offsets in pending.items():
                    if offsets:
                        try:
                            consumer.seek(tp, min(offsets))
                        except Exception:
                            logger.exception("Could not seek %s after recoverable processing failure", tp)
                inflight.clear()
                pending.clear()
                next_offsets.clear()
                return

            commits = {}
            for tp, offsets in pending.items():
                if tp not in next_offsets and offsets:
                    next_offsets[tp] = min(offsets)
                candidate = next_offsets.get(tp)
                while candidate is not None and offsets.get(candidate) is True:
                    candidate += 1
                if candidate is not None and candidate > next_offsets[tp]:
                    commits[tp] = candidate
            if commits:
                await consumer.commit(commits)
                for tp, committed_offset in commits.items():
                    offsets = pending[tp]
                    for offset in list(offsets):
                        if offset < committed_offset:
                            offsets.pop(offset, None)
                    next_offsets[tp] = committed_offset

        try:
            while True:
                capacity = MAX_SCHEDULED_MESSAGES - len(inflight)
                if capacity <= 0:
                    done, inflight = await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                    await handle_completed(done)
                    continue

                batches = await consumer.getmany(timeout_ms=500, max_records=capacity)
                messages = [msg for records in batches.values() for msg in records]
                if not messages:
                    if inflight:
                        done, inflight = await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                        await handle_completed(done)
                    continue
                for msg in messages[:capacity]:
                    tp = TopicPartition(msg.topic, msg.partition)
                    pending.setdefault(tp, {})[msg.offset] = False
                    if tp not in next_offsets:
                        next_offsets[tp] = msg.offset
                    inflight.add(asyncio.create_task(run_guarded(msg)))
        finally:
            for task in inflight:
                task.cancel()
            if inflight:
                await asyncio.gather(*inflight, return_exceptions=True)
            WORKER_READY.set(0)
            health_task.cancel()
            await asyncio.gather(health_task, return_exceptions=True)
            await consumer.stop()
            await producer.stop()
            await redis_client.aclose()

if __name__ == "__main__":
    asyncio.run(main())
