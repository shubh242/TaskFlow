import os
import logging
import asyncio
import time
import json
import uuid
import secrets
from contextlib import asynccontextmanager
from urllib.parse import urlparse
from pathlib import Path
import httpx
from fastapi import FastAPI, HTTPException, status, Response, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from aiokafka import AIOKafkaProducer
import redis.asyncio as aioredis
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST, Counter, Histogram

from shared.models import WebhookJob
from shared.session import SESSION_COOKIE, generation_root, new_session_id, session_cookie, session_root, verify_session_cookie

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pingpay-api")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "webhooks")
WORKER_METRICS_URL = os.getenv("WORKER_METRICS_URL", "http://127.0.0.1:8001/metrics")
MOCK_URL = os.getenv("MOCK_URL", "http://127.0.0.1:9100")
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://127.0.0.1:9090/-/ready")

@asynccontextmanager
async def lifespan(_app: FastAPI):
    await startup_event()
    try:
        yield
    finally:
        await shutdown_event()

app = FastAPI(title="PingPay API", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Prometheus Metrics
PAYMENTS_TOTAL = Counter(
    "pingpay_api_payments_total",
    "Total payment requests received",
    ["status"]
)
PAYMENT_LATENCY = Histogram(
    "pingpay_api_payment_latency_seconds",
    "Payment endpoint processing latency in seconds"
)
MAX_ACTIVE_RUNS = int(os.getenv("TASKFLOW_MAX_ACTIVE_RUNS", "8"))
MAX_DIRECT_REQUESTS_PER_GENERATION = int(os.getenv("TASKFLOW_MAX_DIRECT_REQUESTS", "100"))

producer = None
redis_client = None

class PaymentRequest(BaseModel):
    customer_id: str = Field(min_length=1, max_length=128)
    amount: float
    currency: str = Field(min_length=1, max_length=16)
    webhook_url: str
    job_id: str | None = None
    max_attempts: int = 5
    payload: dict | None = None
    run_id: str | None = None

class WorkloadConfig(BaseModel):
    total_requests: int = Field(default=1, ge=1, le=100)
    concurrency: int = Field(default=1, ge=1, le=20)
    customers: int = Field(default=1, ge=1, le=50)
    arrival_rate: float = Field(default=0, ge=0, le=50)
    latency_ms: int = Field(default=0, ge=0, le=10000)
    failure_probability: float = Field(default=0, ge=0, le=1)
    temporary_failure_duration: float = Field(default=0, ge=0, le=120)
    persistent_failures: bool = False
    max_attempts: int = Field(default=5, ge=0, le=5)
    replay: bool = False
    payload: dict = Field(default_factory=lambda: {"event": "payment.succeeded", "amount": 42, "currency": "USD"})
    customer_behaviors: dict = Field(default_factory=dict)
    mode: str = "healthy"

def request_session_id(request: Request) -> str:
    return request.state.session_id

def require_redis():
    if redis_client is None:
        raise HTTPException(status_code=503, detail="Redis is unavailable; session state cannot be loaded.")
    return redis_client

async def ensure_session(session_id: str):
    redis = require_redis()
    key = session_root(session_id)
    try:
        if not await redis.exists(key):
            await redis.hset(key, mapping={"generation": 0, "created_at": time.time(), "last_seen": time.time()})
        else:
            await redis.hset(key, "last_seen", time.time())
        await redis.expire(key, 7 * 24 * 3600)
        await redis.expire(f"{key}:config", 7 * 24 * 3600)
        await redis.expire(f"{key}:runs", 7 * 24 * 3600)
        return int(await redis.hget(key, "generation") or 0)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis session store unavailable: {exc}")

async def session_generation(session_id: str) -> int:
    redis = require_redis()
    return int(await redis.hget(session_root(session_id), "generation") or 0)

def session_metric_key(session_id: str, generation: int, run_id: str | None = None):
    root = generation_root(session_id, generation)
    return f"{root}:metrics" if not run_id else f"{root}:run:{run_id}:metrics"

def session_events_key(session_id: str, generation: int):
    return f"{generation_root(session_id, generation)}:events"

async def increment_session_metric(session_id: str, generation: int, field: str, amount: int = 1, run_id: str | None = None):
    redis = require_redis()
    # Keep the generation aggregate and the selected run aggregate in sync.
    # The dashboard uses the former while execution history uses the latter.
    await redis.hincrby(session_metric_key(session_id, generation), field, amount)
    await redis.expire(session_metric_key(session_id, generation), 7 * 24 * 3600)
    if run_id:
        run_key = session_metric_key(session_id, generation, run_id)
        await redis.hincrby(run_key, field, amount)
        await redis.expire(run_key, 7 * 24 * 3600)

async def mark_run_terminal_if_ready(redis, job: WebhookJob):
    """Close a run only after submission finished and all accepted jobs settled."""
    run_key = f"{session_root(job.session_id)}:run:{job.run_id}"
    if not await redis.exists(run_key):
        return
    run = await redis.hgetall(run_key)
    if run.get("status") not in {"submitted", "processing", "stopped"} or not run.get("submission_completed_at"):
        return
    if await redis.scard(f"{generation_root(job.session_id, job.generation)}:pending") != 0:
        return
    completed_at = time.time()
    await redis.hset(run_key, mapping={
        "status": "completed",
        "completed_at": completed_at,
        "final_terminal_at": completed_at,
        "completion_duration_seconds": completed_at - float(run.get("started_at", completed_at)),
    })
    await redis.srem("taskflow:active_runs", f"{job.session_id}:{job.run_id}")
    await redis.delete(f"taskflow:active_run:{job.session_id}:{job.run_id}")

def validate_internal_url(url: str):
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or parsed.hostname not in ("127.0.0.1", "localhost", "taskflow-mock") or parsed.port not in (None, 9100):
        raise HTTPException(status_code=400, detail="Only the controlled local mock customer endpoint is allowed.")

@app.middleware("http")
async def session_middleware(request: Request, call_next):
    session_id = verify_session_cookie(request.cookies.get(SESSION_COOKIE))
    is_new = session_id is None
    session_id = session_id or new_session_id()
    request.state.session_id = session_id
    response = await call_next(request)
    if is_new and "taskflow_session=" not in response.headers.get("set-cookie", ""):
        response.set_cookie(SESSION_COOKIE, session_cookie(session_id), httponly=True, samesite="lax", secure=os.getenv("TASKFLOW_COOKIE_SECURE", "0") == "1", max_age=7 * 24 * 3600)
    return response

async def startup_event():
    global producer, redis_client
    logger.info("Starting PingPay API...")
    
    # Initialize Kafka Producer
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    try:
        await producer.start()
        logger.info(f"Kafka Producer started on {KAFKA_BOOTSTRAP_SERVERS}")
    except Exception:
        logger.exception("Kafka is unavailable; API will stay up in degraded mode")
        await producer.stop()
        producer = None
    
    # Initialize Redis Client
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await redis_client.ping()
        logger.info(f"Connected to Redis at {REDIS_URL}")
    except Exception:
        logger.exception("Redis is unavailable; API will stay up in degraded mode")

async def shutdown_event():
    global producer, redis_client
    logger.info("Shutting down PingPay API...")
    if producer:
        await producer.stop()
    if redis_client:
        await redis_client.aclose()

@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/demo/events")
async def demo_events(request: Request, limit: int = 40, run_id: str | None = None):
    """Return bounded events for this session, including selected prior runs."""
    redis = require_redis()
    session_id = request_session_id(request)
    generation = await ensure_session(session_id)
    max_rows = max(1, min(limit, 100))
    generations = {generation}
    if run_id:
        run_data = await redis.hgetall(f"{session_root(session_id)}:run:{run_id}")
        if run_data:
            generations = {int(run_data.get("generation", generation))}
    else:
        for known_run_id in await redis.zrevrange(f"{session_root(session_id)}:runs", 0, 19):
            run_data = await redis.hgetall(f"{session_root(session_id)}:run:{known_run_id}")
            if run_data:
                generations.add(int(run_data.get("generation", generation)))
    events = []
    for event_generation in generations:
        rows = await redis.lrange(session_events_key(session_id, event_generation), 0, 99)
        events.extend(json.loads(row) for row in rows)
    if run_id:
        events = [event for event in events if event.get("run_id") == run_id]
    events.sort(key=lambda event: event.get("time", ""), reverse=True)
    return events[:max_rows]

@app.get("/demo/state")
async def demo_state(request: Request):
    redis = require_redis()
    session_id = request_session_id(request)
    generation = await ensure_session(session_id)
    run_ids = await redis.zrevrange(f"{session_root(session_id)}:runs", 0, 19)
    runs = []
    for run_id in run_ids:
        data = await redis.hgetall(f"{session_root(session_id)}:run:{run_id}")
        if data:
            if data.get("status") in {"running", "processing", "stopped"} and not await redis.exists(f"taskflow:active_run:{session_id}:{run_id}"):
                data["status"] = "stale"
                await redis.hset(f"{session_root(session_id)}:run:{run_id}", "status", "stale")
            elif int(data.get("generation", generation)) != generation and data.get("status") in {"running", "processing", "stopped"}:
                # Reset hides old-generation controls without changing the
                # accepted jobs' durable execution semantics.
                data["status"] = "background"
            data["config"] = json.loads(data.get("config", "{}"))
            data["metrics"] = await redis.hgetall(session_metric_key(session_id, int(data.get("generation", 0)), run_id))
            runs.append(data)
    config = await redis.hget(f"{session_root(session_id)}:config", "current")
    metrics = await redis.hgetall(session_metric_key(session_id, generation))
    metrics["pending_jobs"] = await redis.scard(f"{generation_root(session_id, generation)}:pending")
    active_run = next((run["run_id"] for run in runs if int(run.get("generation", -1)) == generation and run.get("status") in {"running", "processing", "stopped"}), None)
    return {"session_id": session_id, "generation": generation, "config": json.loads(config) if config else {}, "metrics": metrics, "runs": runs, "active_run_id": active_run, "last_refresh": time.time()}

@app.post("/demo/new-session")
async def new_session(response: Response):
    session_id = new_session_id()
    await ensure_session(session_id)
    response.set_cookie(SESSION_COOKIE, session_cookie(session_id), httponly=True, samesite="lax", secure=os.getenv("TASKFLOW_COOKIE_SECURE", "0") == "1", max_age=7 * 24 * 3600)
    return {"session_id": session_id, "generation": 0}

@app.post("/demo/reset")
async def reset_playground(request: Request):
    redis = require_redis()
    session_id = request_session_id(request)
    generation = await ensure_session(session_id) + 1
    await redis.hset(session_root(session_id), mapping={"generation": generation, "last_seen": time.time()})
    await redis.hset(f"{session_root(session_id)}:config", "current", json.dumps(WorkloadConfig().model_dump()))
    return {"session_id": session_id, "generation": generation, "semantics": "Visible state reset; already accepted jobs retain their original generation and are not cancelled."}

@app.post("/demo/runs")
async def create_run(request: Request, config: WorkloadConfig):
    redis = require_redis()
    session_id = request_session_id(request)
    generation = await ensure_session(session_id)
    if config.mode not in {"healthy", "flaky", "broken", "slow"}:
        raise HTTPException(status_code=422, detail="mode must be healthy, flaky, broken, or slow")
    if len(json.dumps(config.payload)) > 16_384:
        raise HTTPException(status_code=413, detail="Webhook payload exceeds the 16 KiB demo limit.")
    if len(json.dumps(config.model_dump())) > 32_768:
        raise HTTPException(status_code=413, detail="Workload configuration exceeds the 32 KiB demo limit.")
    for member in await redis.smembers("taskflow:active_runs"):
        active_session, active_run = member.split(":", 1)
        if not await redis.exists(f"taskflow:active_run:{active_session}:{active_run}") or await redis.hget(f"{session_root(active_session)}:run:{active_run}", "status") not in {"running", "processing", "stopped"}:
            await redis.srem("taskflow:active_runs", member)
    active = await redis.scard("taskflow:active_runs")
    if active >= MAX_ACTIVE_RUNS:
        raise HTTPException(status_code=429, detail=f"Playground capacity reached ({MAX_ACTIVE_RUNS} active workloads). Try again after a run completes.")
    run_id = secrets.token_urlsafe(12)
    config_data = config.model_dump()
    config_data["started_at"] = time.time()
    config_data["deadline"] = config_data["started_at"] + 300
    run_key = f"{session_root(session_id)}:run:{run_id}"
    await redis.hset(run_key, mapping={"session_id": session_id, "run_id": run_id, "generation": generation, "status": "running", "stop_requested": 0, "created_at": time.time(), "started_at": config_data["started_at"], "config": json.dumps(config_data)})
    await redis.expire(run_key, 7 * 24 * 3600)
    await redis.zadd(f"{session_root(session_id)}:runs", {run_id: time.time()})
    await redis.hset(f"{session_root(session_id)}:config", "current", json.dumps(config_data))
    await redis.sadd("taskflow:active_runs", f"{session_id}:{run_id}")
    await redis.set(f"taskflow:active_run:{session_id}:{run_id}", "1", ex=3600)
    asyncio.create_task(execute_run(session_id, run_id, generation, config_data))
    return {"run_id": run_id, "session_id": session_id, "generation": generation, "status": "running"}

@app.post("/demo/runs/{run_id}/stop")
async def stop_run(request: Request, run_id: str):
    redis = require_redis()
    session_id = request_session_id(request)
    run_key = f"{session_root(session_id)}:run:{run_id}"
    if not await redis.exists(run_key):
        raise HTTPException(status_code=404, detail="Run not found in this session.")
    await redis.hset(run_key, "stop_requested", 1)
    return {"run_id": run_id, "status": "stop_requested", "semantics": "Stops new submissions; accepted jobs and scheduled retries continue."}

@app.get("/demo/status")
async def demo_status():
    """Backward-compatible alias for the real readiness contract."""
    return await demo_health()

async def probe(url: str):
    try:
        async with httpx.AsyncClient(timeout=0.8) as client:
            response = await client.get(url)
            return {"status": "healthy" if response.is_success else "unhealthy", "detail": response.status_code}
    except Exception as exc:
        return {"status": "unavailable", "detail": str(exc).split(" for ")[0]}

async def probe_worker():
    try:
        async with httpx.AsyncClient(timeout=0.8) as client:
            response = await client.get(WORKER_METRICS_URL)
            connected = "taskflow_worker_ready 1.0" in response.text or "taskflow_worker_ready 1" in response.text
            return {"status": "healthy" if response.is_success and connected else "unavailable", "detail": "Kafka/Redis connected" if connected else "metrics endpoint is not ready"}
    except Exception as exc:
        return {"status": "unavailable", "detail": str(exc).split(" for ")[0]}

async def probe_kafka():
    """Check broker metadata, not merely whether a producer object exists."""
    if producer is None:
        return {"status": "unavailable", "detail": "producer not initialized"}
    try:
        await asyncio.wait_for(producer.client.fetch_all_metadata(), timeout=0.8)
        return {"status": "healthy", "detail": "broker metadata reachable"}
    except Exception as exc:
        return {"status": "unavailable", "detail": str(exc).split(" for ")[0]}

@app.get("/demo/health")
async def demo_health():
    """Readiness contract for the playground; scenario buttons use this gate."""
    redis_result = {"status": "unavailable", "detail": "not initialized"}
    try:
        if redis_client:
            redis_result = {"status": "healthy" if await redis_client.ping() else "unhealthy", "detail": "PING"}
    except Exception as exc:
        redis_result = {"status": "unavailable", "detail": str(exc)}
    components = {
        "api": {"status": "healthy", "detail": "reachable"},
        "redis": redis_result,
        "kafka": await probe_kafka(),
        "worker": await probe_worker(),
        "mock": await probe(f"{MOCK_URL}/status"),
        "prometheus": await probe(PROMETHEUS_URL),
    }
    required = ("redis", "kafka", "worker", "mock")
    return {"ready": all(components[name]["status"] == "healthy" for name in required), "components": components}

@app.get("/demo/worker-metrics")
async def demo_worker_metrics():
    try:
        async with httpx.AsyncClient(timeout=1.0) as client:
            response = await client.get(WORKER_METRICS_URL)
            return Response(content=response.text, status_code=response.status_code, media_type="text/plain")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Worker metrics unavailable: {exc}")

@app.get("/demo/mock/status")
async def demo_mock_status():
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            response = await client.get(f"{MOCK_URL}/status")
            return Response(content=response.content, status_code=response.status_code, media_type=response.headers.get("content-type", "application/json"))
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Mock customer endpoint unavailable: {exc}")

async def enqueue_job(*, session_id: str, run_id: str, generation: int, customer_id: str, payload: dict, max_attempts: int, endpoint_config: dict, job_id: str | None = None, unique: bool = True):
    if producer is None:
        raise HTTPException(status_code=503, detail="Kafka producer unavailable. Start Kafka and restart or wait for the demo launcher.")
    redis = require_redis()
    job = WebhookJob(job_id=job_id or str(uuid.uuid4()), customer_id=customer_id, url=f"{MOCK_URL}/webhook", payload=payload, max_attempts=max_attempts, session_id=session_id, run_id=run_id, generation=generation, endpoint_config=endpoint_config)
    await producer.send_and_wait(KAFKA_TOPIC, value=job.model_dump_json().encode(), key=f"{session_id}:{customer_id}".encode())
    root = generation_root(session_id, generation)
    await redis.sadd(f"{root}:pending", job.job_id)
    await redis.expire(f"{root}:pending", 7 * 24 * 3600)
    run_pending = f"{root}:run:{run_id}:pending"
    await redis.sadd(run_pending, job.job_id)
    await redis.expire(run_pending, 7 * 24 * 3600)
    await increment_session_metric(session_id, generation, "api_accepted", run_id=run_id)
    if unique:
        await increment_session_metric(session_id, generation, "unique_jobs_accepted", run_id=run_id)
    return job

async def execute_run(session_id: str, run_id: str, generation: int, config: dict):
    redis = redis_client
    run_key = f"{session_root(session_id)}:run:{run_id}"
    cursor = 0
    first_job = None
    lock = asyncio.Lock()
    async def submit_one():
        nonlocal cursor, first_job
        while True:
            async with lock:
                index = cursor
                cursor += 1
            if index >= config["total_requests"]:
                return
            if time.time() >= config.get("deadline", time.time() + 300):
                await redis.hset(run_key, "stop_requested", 1)
                return
            if await redis.hget(run_key, "stop_requested") == "1":
                return
            if config["arrival_rate"] and index:
                await asyncio.sleep(1 / config["arrival_rate"])
                if await redis.hget(run_key, "stop_requested") == "1" or time.time() >= config.get("deadline", time.time() + 300):
                    return
            customer_id = f"demo-customer-{index % config['customers']}"
            await increment_session_metric(session_id, generation, "requests_submitted", run_id=run_id)
            try:
                endpoint_config = dict(config)
                endpoint_config["started_at"] = config.get("started_at", time.time())
                job = await enqueue_job(session_id=session_id, run_id=run_id, generation=generation, customer_id=customer_id, payload=config["payload"], max_attempts=config["max_attempts"], endpoint_config=endpoint_config)
                if first_job is None:
                    first_job = job
            except Exception:
                await increment_session_metric(session_id, generation, "rejected_requests", run_id=run_id)
    try:
        concurrency = min(config["concurrency"], config["total_requests"])
        await asyncio.gather(*(submit_one() for _ in range(concurrency)))
        if config.get("replay") and first_job and await redis.hget(run_key, "stop_requested") != "1":
            await asyncio.sleep(0.7)
            await increment_session_metric(session_id, generation, "requests_submitted", run_id=run_id)
            await enqueue_job(session_id=session_id, run_id=run_id, generation=generation, customer_id=first_job.customer_id, payload=first_job.payload, max_attempts=first_job.max_attempts, endpoint_config=first_job.endpoint_config, job_id=first_job.job_id, unique=False)
            await increment_session_metric(session_id, generation, "duplicate_replay_requests", run_id=run_id)
        submission_completed_at = time.time()
        status_value = "stopped" if await redis.hget(run_key, "stop_requested") == "1" else "processing"
        await redis.hset(run_key, mapping={"status": status_value, "submission_completed_at": submission_completed_at, "finished_at": submission_completed_at})
        if await redis.scard(f"{generation_root(session_id, generation)}:run:{run_id}:pending") == 0:
            duration = submission_completed_at - config["started_at"]
            await redis.hset(run_key, mapping={"status": "completed", "completed_at": submission_completed_at, "final_terminal_at": submission_completed_at, "completion_duration_seconds": duration, "ingestion_throughput": 0, "delivery_throughput": 0, "end_to_end_latency_seconds": duration})
            await redis.srem("taskflow:active_runs", f"{session_id}:{run_id}")
            await redis.delete(f"taskflow:active_run:{session_id}:{run_id}")
    except Exception as exc:
        logger.exception("Run %s failed", run_id)
        await redis.hset(run_key, mapping={"status": "failed", "error": str(exc), "finished_at": time.time()})
    finally:
        # Accepted jobs remain active until the worker records terminal outcomes.
        # The active-run key has a TTL so a crashed API task cannot block capacity forever.
        pass

@app.post("/payments", status_code=status.HTTP_202_ACCEPTED)
async def process_payment(req: PaymentRequest, request: Request):
    start_time = time.perf_counter()
    admission_key = None
    admission_reserved = False
    try:
        validate_internal_url(req.webhook_url)
        session_id = request_session_id(request)
        generation = await ensure_session(session_id)
        if len(json.dumps(req.payload or {})) > 16_384:
            raise HTTPException(status_code=413, detail="Webhook payload exceeds the 16 KiB demo limit.")
        redis = require_redis()
        admission_key = f"{generation_root(session_id, generation)}:direct_admissions"
        admission_count = await redis.incr(admission_key)
        if admission_count == 1:
            await redis.expire(admission_key, 7 * 24 * 3600)
        if admission_count > MAX_DIRECT_REQUESTS_PER_GENERATION:
            await redis.decr(admission_key)
            raise HTTPException(status_code=429, detail=f"Direct admission limit reached ({MAX_DIRECT_REQUESTS_PER_GENERATION} requests per playground generation). Use a bounded demo run.")
        admission_reserved = True
        run_id = req.run_id or "manual"
        if req.run_id:
            run_data = await redis_client.hgetall(f"{session_root(session_id)}:run:{req.run_id}")
            if not run_data:
                raise HTTPException(status_code=404, detail="Run not found in this session.")
            generation = int(run_data.get("generation", generation))
        event_payload = req.payload or {
            "event": "payment.succeeded",
            "data": {
                "customer_id": req.customer_id,
                "amount": req.amount,
                "currency": req.currency,
                "transaction_id": f"trx_{os.urandom(8).hex()}"
            }
        }
        
        job = await enqueue_job(session_id=session_id, run_id=run_id, generation=generation, customer_id=req.customer_id, payload=event_payload, max_attempts=max(0, min(req.max_attempts, 5)), endpoint_config={"mode": "healthy"}, job_id=req.job_id)

        logger.info(f"Successfully enqueued WebhookJob {job.job_id} for customer {req.customer_id}")
        PAYMENTS_TOTAL.labels(status="accepted").inc()
        admission_reserved = False
        return {"status": "enqueued", "job_id": job.job_id}
        
    except HTTPException:
        if admission_reserved and admission_key:
            await redis_client.decr(admission_key)
        PAYMENTS_TOTAL.labels(status="error").inc()
        raise
    except Exception as e:
        if admission_reserved and admission_key:
            await redis_client.decr(admission_key)
        PAYMENTS_TOTAL.labels(status="error").inc()
        logger.exception("Failed to enqueue payment event")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to enqueue webhook job: {str(e)}"
        )
    finally:
        PAYMENT_LATENCY.observe(time.perf_counter() - start_time)

@app.get("/health")
async def health():
    try:
        await redis_client.ping()
        redis_status = "healthy"
    except Exception as e:
        redis_status = f"unhealthy: {str(e)}"
        
    return {
        "status": "healthy" if redis_status == "healthy" else "unhealthy",
        "redis": redis_status,
        "kafka": "connected"
    }

# Serve the playground from the API origin so browser requests do not depend on
# three separately configured localhost origins.
app.mount("/", StaticFiles(directory=Path(__file__).resolve().parent.parent / "dashboard", html=True), name="dashboard")
