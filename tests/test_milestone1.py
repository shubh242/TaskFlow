import pytest
import asyncio
import json
import uuid
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from shared.models import WebhookJob

KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"
KAFKA_TOPIC = f"taskflow-smoke-{uuid.uuid4().hex}"

@pytest.mark.asyncio
async def test_kafka_produce_consume():
    # 1. Produce a message to Kafka
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    try:
        await asyncio.wait_for(producer.start(), timeout=10)
        job = WebhookJob(
            customer_id="test-customer",
            url="http://localhost:9001/webhook",
            payload={"event": "payment.succeeded", "amount": 100}
        )
        
        # Send
        await producer.send_and_wait(
            KAFKA_TOPIC,
            value=job.model_dump_json().encode('utf-8'),
            key=b"test-customer"
        )
    finally:
        await producer.stop()
        
    # 2. Consume from Kafka
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"taskflow-smoke-consumer-{uuid.uuid4().hex}",
        auto_offset_reset="earliest"
    )
    try:
        await asyncio.wait_for(consumer.start(), timeout=10)
        # The topic and group are unique for this execution. The timeout keeps
        # a broker or assignment problem from hanging the suite indefinitely.
        msg = await asyncio.wait_for(consumer.getone(), timeout=10)
        msg_val = msg.value.decode('utf-8')
        job_data = json.loads(msg_val)
        consumed_job = WebhookJob(**job_data)

        assert consumed_job.job_id == job.job_id
        assert consumed_job.customer_id == "test-customer"
        assert consumed_job.url == "http://localhost:9001/webhook"
    finally:
        await consumer.stop()
