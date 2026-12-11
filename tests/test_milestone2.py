import pytest
import asyncio
import threading
import time
import json
import uuid
import httpx
from fastapi import FastAPI
from uvicorn import Config, Server
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from shared.models import WebhookJob
from worker.main import process_job

KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"
KAFKA_TOPIC = f"taskflow-m2-{uuid.uuid4().hex}"

app = FastAPI()
received_payloads = []

@app.post("/webhook-test")
async def handle_webhook(payload: dict):
    received_payloads.append(payload)
    return {"status": "ok"}

@pytest.fixture(scope="module")
def run_mock_server():
    config = Config(app=app, host="127.0.0.1", port=9005, log_level="warning")
    server = Server(config=config)
    
    # Run in a background thread
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    
    # Wait for server to start
    time_spent = 0
    while not server.started and time_spent < 5:
        time.sleep(0.1)
        time_spent += 0.1
        
    yield
    
    # Shutdown server
    server.should_exit = True
    thread.join(timeout=2)

@pytest.mark.asyncio
async def test_happy_path_delivery(run_mock_server):
    # Reset list
    received_payloads.clear()
    
    # 1. Send WebhookJob to Kafka
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await producer.start()
    
    job = WebhookJob(
        customer_id="cust-m2",
        url="http://127.0.0.1:9005/webhook-test",
        payload={"event": "payment.succeeded", "amount": 250.0}
    )
    
    try:
        await producer.send_and_wait(
            KAFKA_TOPIC,
            value=job.model_dump_json().encode('utf-8'),
            key=b"cust-m2"
        )
    finally:
        await producer.stop()
        
    # 2. Consume and deliver
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"taskflow-m2-consumer-{uuid.uuid4().hex}",
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )
    await consumer.start()
    
    async with httpx.AsyncClient() as http_client:
        try:
            # Consume 1 message
            async for msg in consumer:
                msg_val = msg.value.decode('utf-8')
                job_data = json.loads(msg_val)
                consumed_job = WebhookJob(**job_data)
                
                # Execute process_job
                success = await process_job(consumed_job, http_client)
                assert success == "success"
                
                # Commit offset
                await consumer.commit()
                break
        finally:
            await consumer.stop()
            
    # 3. Assert mock server received it
    assert len(received_payloads) == 1
    assert received_payloads[0]["event"] == "payment.succeeded"
    assert received_payloads[0]["amount"] == 250.0
