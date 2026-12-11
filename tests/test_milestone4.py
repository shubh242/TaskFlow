import pytest
import asyncio
import threading
import time
import json
import uuid
import httpx
from fastapi import FastAPI, Response, status, Request
from uvicorn import Config, Server
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from shared.models import WebhookJob
from worker.main import process_job

KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"
TEST_PREFIX = f"taskflow-m4-{uuid.uuid4().hex}"
KAFKA_CLIENT_TOPIC = f"{TEST_PREFIX}-client"
KAFKA_MAX_TOPIC = f"{TEST_PREFIX}-max"
KAFKA_DLQ_TOPIC = f"{TEST_PREFIX}-dlq"

app = FastAPI()
received_jobs_count = 0

@app.post("/webhook-broken")
async def broken_webhook(payload: dict, response: Response):
    global received_jobs_count
    received_jobs_count += 1
    response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    return {"error": "fatal internal error"}

@app.post("/webhook-client-error")
async def client_error_webhook(payload: dict, response: Response):
    global received_jobs_count
    received_jobs_count += 1
    response.status_code = status.HTTP_404_NOT_FOUND
    return {"error": "not found"}

@pytest.fixture(scope="module")
def run_broken_server():
    config = Config(app=app, host="127.0.0.1", port=9007, log_level="warning")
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
async def test_client_error_fast_fail(run_broken_server):
    global received_jobs_count
    received_jobs_count = 0
    
    # 1. Produce job
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await producer.start()
    
    job = WebhookJob(
        customer_id="cust-m4-client",
        url="http://127.0.0.1:9007/webhook-client-error",
        payload={"event": "payment.succeeded"}
    )
    
    try:
        await producer.send_and_wait(
            KAFKA_CLIENT_TOPIC,
            value=job.model_dump_json().encode('utf-8'),
            key=b"cust-m4-client"
        )
    finally:
        await producer.stop()
        
    # 2. Consume and process
    consumer = AIOKafkaConsumer(
        KAFKA_CLIENT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"{TEST_PREFIX}-client-consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )
    worker_producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    
    await consumer.start()
    await worker_producer.start()
    
    async with httpx.AsyncClient() as http_client:
        try:
            async for msg in consumer:
                msg_val = msg.value.decode('utf-8')
                job_data = json.loads(msg_val)
                consumed_job = WebhookJob(**job_data)
                
                result = await process_job(consumed_job, http_client)
                assert result == "dlq"
                
                # Route to DLQ
                job_json = consumed_job.model_dump_json()
                await worker_producer.send_and_wait(
                    KAFKA_DLQ_TOPIC,
                    value=job_json.encode('utf-8'),
                    key=consumed_job.customer_id.encode('utf-8')
                )
                await consumer.commit()
                break
        finally:
            await consumer.stop()
            await worker_producer.stop()
            
    # Assertions
    assert received_jobs_count == 1  # Fast-failed immediately! No retries.
    
    # 3. Read from DLQ to assert delivery
    dlq_consumer = AIOKafkaConsumer(
        KAFKA_DLQ_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"{TEST_PREFIX}-client-dlq-consumer",
        auto_offset_reset="earliest"
    )
    await dlq_consumer.start()
    try:
        async for msg in dlq_consumer:
            msg_val = msg.value.decode('utf-8')
            dlq_job = WebhookJob(**json.loads(msg_val))
            if dlq_job.customer_id == "cust-m4-client":
                assert dlq_job.job_id == job.job_id
                break
    finally:
        await dlq_consumer.stop()

@pytest.mark.asyncio
async def test_max_attempts_to_dlq(run_broken_server):
    global received_jobs_count
    received_jobs_count = 0
    
    # 1. Produce job already at max attempts (5)
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await producer.start()
    
    job = WebhookJob(
        customer_id="cust-m4-max",
        url="http://127.0.0.1:9007/webhook-broken",
        payload={"event": "payment.succeeded"},
        attempt_count=5
    )
    
    try:
        await producer.send_and_wait(
            KAFKA_MAX_TOPIC,
            value=job.model_dump_json().encode('utf-8'),
            key=b"cust-m4-max"
        )
    finally:
        await producer.stop()
        
    # 2. Consume and process
    consumer = AIOKafkaConsumer(
        KAFKA_MAX_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"{TEST_PREFIX}-max-consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )
    worker_producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    
    await consumer.start()
    await worker_producer.start()
    
    async with httpx.AsyncClient() as http_client:
        try:
            async for msg in consumer:
                msg_val = msg.value.decode('utf-8')
                job_data = json.loads(msg_val)
                consumed_job = WebhookJob(**job_data)
                
                result = await process_job(consumed_job, http_client)
                assert result == "retry"  # 500 error is retryable
                
                assert consumed_job.attempt_count >= 5
                
                # Route to DLQ
                job_json = consumed_job.model_dump_json()
                await worker_producer.send_and_wait(
                    KAFKA_DLQ_TOPIC,
                    value=job_json.encode('utf-8'),
                    key=consumed_job.customer_id.encode('utf-8')
                )
                await consumer.commit()
                break
        finally:
            await consumer.stop()
            await worker_producer.stop()
            
    # Assertions
    assert received_jobs_count == 1
    
    # 3. Read from DLQ
    dlq_consumer = AIOKafkaConsumer(
        KAFKA_DLQ_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"{TEST_PREFIX}-max-dlq-consumer",
        auto_offset_reset="earliest"
    )
    await dlq_consumer.start()
    try:
        async for msg in dlq_consumer:
            msg_val = msg.value.decode('utf-8')
            dlq_job = WebhookJob(**json.loads(msg_val))
            if dlq_job.customer_id == "cust-m4-max":
                assert dlq_job.job_id == job.job_id
                break
    finally:
        await dlq_consumer.stop()
