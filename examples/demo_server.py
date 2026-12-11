"""Controlled customer endpoints for the TaskFlow local demonstration."""
import asyncio
import json
import random
import time
from collections import defaultdict, deque
from fastapi import FastAPI, Request, Response

app = FastAPI(title="TaskFlow Demo Customers")
flaky_attempts = defaultdict(int)
received = deque(maxlen=200)

@app.get("/status")
async def status():
    return {"mode": "per-job", "received": len(received)}

@app.post("/webhook")
async def webhook(request: Request, response: Response):
    job_id = request.headers.get("x-job-id", "unknown")
    attempt = int(request.headers.get("x-attempt-count", "0"))
    customer = request.headers.get("x-customer-id", "default")
    try:
        execution = json.loads(request.headers.get("x-taskflow-endpoint-config", "{}"))
    except json.JSONDecodeError:
        execution = {}
    effective = execution
    mode_for_job = effective.get("mode", "healthy")
    customer_config = effective.get("customer_behaviors", {}).get(customer, {})
    latency_ms = customer_config.get("latency_ms", effective.get("latency_ms", 0))
    if latency_ms:
        await asyncio.sleep(float(latency_ms) / 1000)
    if mode_for_job == "slow" and not latency_ms:
        await asyncio.sleep(3)
    persistent = customer_config.get("persistent_failures", effective.get("persistent_failures", False))
    failure_probability = float(customer_config.get("failure_probability", effective.get("failure_probability", 0)) or 0)
    temporary_duration = float(effective.get("temporary_failure_duration", 0) or 0)
    started_at = float(effective.get("started_at", 0) or 0)
    if persistent or mode_for_job == "broken" or (started_at and time.time() < started_at + temporary_duration) or random.random() < failure_probability:
        response.status_code = 503
        return {"status": "controlled failure", "attempt": attempt}
    if mode_for_job == "flaky":
        attempt_key = f"{request.headers.get('x-taskflow-session', 'legacy')}:{request.headers.get('x-taskflow-run', 'legacy')}:{job_id}"
        if len(flaky_attempts) >= 10000:
            flaky_attempts.pop(next(iter(flaky_attempts)))
        flaky_attempts[attempt_key] += 1
        if flaky_attempts[attempt_key] <= 2:
            response.status_code = 503
            return {"status": "temporary failure"}
    received.append({"job_id": job_id, "attempt": attempt, "mode": mode_for_job, "session_id": request.headers.get("x-taskflow-session", "legacy"), "run_id": request.headers.get("x-taskflow-run", "legacy")})
    return {"status": "ok"}

