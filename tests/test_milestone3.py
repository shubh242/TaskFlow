import pytest
import asyncio
import threading
import time
import json
import uuid
import httpx
from fastapi import FastAPI, Request, Response, status
from uvicorn import Config, Server
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from shared.models import WebhookJob
from worker.main import process_job

KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"
KAFKA_TOPIC = f"taskflow-m3-{uuid.uuid4().hex}"

app = FastAPI()
received_jobs = []
attempts_count = {}

@app.post("/webhook-flaky")
async def flaky_webhook(payload: dict, request: Request = None, response: Response = None):
    job_id = request.headers.get("x-job-id") or payload.get("job_id")
    attempts_count[job_id] = attempts_count.get(job_id, 0) + 1
    
    if attempts_count[job_id] <= 2:
        response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
        return {"error": "temporary error"}
        
    received_jobs.append(payload)
    return {"status": "ok"}

@pytest.fixture(scope="module")
def run_flaky_server():
    config = Config(app=app, host="127.0.0.1", port=9006, log_level="warning")
    server = Server(config=config)
    
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    
    time_spent = 0
    while not server.started and time_spent < 5:
        time.sleep(0.1)
        time_spent += 0.1
        
    yield
    
    server.should_exit = True
    thread.join(timeout=2)

@pytest.mark.asyncio
async def test_flaky_retry_flow(run_flaky_server):
    received_jobs.clear()
    attempts_count.clear()
    
    # 1. Produce job to Kafka
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await producer.start()
    
    job = WebhookJob(
        customer_id="cust-m3",
        url="http://127.0.0.1:9006/webhook-flaky",
        payload={"event": "payment.succeeded", "amount": 350.0}
    )
    
    try:
        await producer.send_and_wait(
            KAFKA_TOPIC,
            value=job.model_dump_json().encode('utf-8'),
            key=b"cust-m3"
        )
    finally:
        await producer.stop()
        
    # 2. Consume and process
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"taskflow-m3-consumer-{uuid.uuid4().hex}",
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )
    
    worker_producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    
    await consumer.start()
    await worker_producer.start()
    
    async with httpx.AsyncClient() as http_client:
        try:
            processed_count = 0
            async for msg in consumer:
                msg_val = msg.value.decode('utf-8')
                job_data = json.loads(msg_val)
                consumed_job = WebhookJob(**job_data)
                
                # Sleep a tiny amount for test efficiency (mocking wait_time)
                wait_time = consumed_job.process_after - time.time()
                if wait_time > 0:
                    await asyncio.sleep(min(0.2, wait_time))
                
                success = await process_job(consumed_job, http_client)
                
                if success == "success":
                    await consumer.commit()
                    processed_count += 1
                    break
                else:
                    # Re-enqueue with custom short delay for test performance
                    consumed_job.attempt_count += 1
                    consumed_job.process_after = time.time() + 0.1
                    
                    job_json = consumed_job.model_dump_json()
                    await worker_producer.send_and_wait(
                        KAFKA_TOPIC,
                        value=job_json.encode('utf-8'),
                        key=consumed_job.customer_id.encode('utf-8')
                    )
                    await consumer.commit()
                    processed_count += 1
                    
        finally:
            await consumer.stop()
            await worker_producer.stop()
            
    # 3. Assertions
    assert processed_count == 3
    assert attempts_count[job.job_id] == 3
    assert len(received_jobs) == 1
    assert received_jobs[0]["event"] == "payment.succeeded"
    assert received_jobs[0]["amount"] == 350.0
