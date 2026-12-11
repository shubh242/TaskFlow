import pytest
import asyncio
import threading
import time
import json
import uuid
import httpx
from fastapi import FastAPI, Response, status
from uvicorn import Config, Server
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
import redis.asyncio as aioredis
from shared.models import WebhookJob
from worker.main import process_job

KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"
KAFKA_TOPIC = f"taskflow-m5-{uuid.uuid4().hex}"
REDIS_URL = "redis://localhost:6379"

app = FastAPI()
received_payloads = []

@app.post("/webhook-idempotent")
async def idempotent_webhook(payload: dict):
    received_payloads.append(payload)
    return {"status": "ok"}

@pytest.fixture(scope="module")
def run_idempotent_server():
    config = Config(app=app, host="127.0.0.1", port=9008, log_level="warning")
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
async def test_idempotency_deduplication(run_idempotent_server):
    received_payloads.clear()
    
    # 1. Initialize Redis and delete key
    redis_client = aioredis.from_url(REDIS_URL)
    job_id = f"taskflow-idempotent-{uuid.uuid4().hex}"
    status_key = f"done:{job_id}"
    await redis_client.delete(status_key)
    
    # 2. Produce two duplicate WebhookJobs to Kafka
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await producer.start()
    
    job1 = WebhookJob(
        job_id=job_id,
        customer_id="cust-m5",
        url="http://127.0.0.1:9008/webhook-idempotent",
        payload={"event": "payment.succeeded", "amount": 500.0}
    )
    
    job2 = WebhookJob(
        job_id=job_id,
        customer_id="cust-m5",
        url="http://127.0.0.1:9008/webhook-idempotent",
        payload={"event": "payment.succeeded", "amount": 500.0}
    )
    
    try:
        # Send first
        await producer.send_and_wait(
            KAFKA_TOPIC,
            value=job1.model_dump_json().encode('utf-8'),
            key=b"cust-m5"
        )
        # Send second
        await producer.send_and_wait(
            KAFKA_TOPIC,
            value=job2.model_dump_json().encode('utf-8'),
            key=b"cust-m5"
        )
    finally:
        await producer.stop()
        
    # 3. Consume both messages and process them
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"taskflow-m5-consumer-{uuid.uuid4().hex}",
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )
    await consumer.start()
    
    async with httpx.AsyncClient() as http_client:
        try:
            processed_count = 0
            # Process exactly 2 messages
            async for msg in consumer:
                msg_val = msg.value.decode('utf-8')
                job_data = json.loads(msg_val)
                consumed_job = WebhookJob(**job_data)
                
                # Check/acquire lock
                is_new = await redis_client.set(status_key, "processing", nx=True, ex=86400)
                if not is_new:
                    current_status = await redis_client.get(status_key)
                    if current_status in (b"success", b"failed_dlq", b"processing"):
                        # Skip
                        await consumer.commit()
                        processed_count += 1
                        if processed_count == 2:
                            break
                        continue
                
                # Deliver
                result = await process_job(consumed_job, http_client)
                assert result == "success"
                
                await redis_client.set(status_key, "success", ex=86400)
                await consumer.commit()
                processed_count += 1
                
                if processed_count == 2:
                    break
        finally:
            await consumer.stop()
            await redis_client.aclose()
            
    # 4. Assertions
    assert len(received_payloads) == 1  # only received once!
    assert received_payloads[0]["event"] == "payment.succeeded"
    assert received_payloads[0]["amount"] == 500.0
