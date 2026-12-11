import asyncio
import json

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer


KAFKA_BOOTSTRAP = "localhost:9092"

SOURCE_TOPIC = "webhooks"
DESTINATION_TOPIC = "webhooks"


async def replay():
    consumer = AIOKafkaConsumer(
        SOURCE_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,

        # Start from historical records
        auto_offset_reset="earliest",

        # Use a new consumer group so previous offsets
        # don't cause historical messages to be skipped
        group_id="taskflow-replay-v1-to-v2",

        enable_auto_commit=False,
    )

    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP
    )

    await consumer.start()
    await producer.start()

    replayed = 0

    try:
        async for message in consumer:

            event = json.loads(
                message.value.decode("utf-8")
            )

            customer_id = event["customer_id"]

            await producer.send_and_wait(
                DESTINATION_TOPIC,

                # Same payload
                value=message.value,

                # IMPORTANT:
                # repartition using customer_id
                key=customer_id.encode("utf-8"),
            )

            replayed += 1

            if replayed % 1000 == 0:
                print(f"Replayed {replayed} events")

    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(replay())