import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaProducer

from database import get_unpublished_events, mark_event_published

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

BOOKING_EVENTS_TOPIC = os.getenv(
    "BOOKING_EVENTS_TOPIC",
    "booking.status.changed",
)


async def dispatch_events() -> None:
    while True:
        producer = None

        try:
            producer = AIOKafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                acks="all",
                enable_idempotence=True,
            )
            await producer.start()

            while True:
                events = await asyncio.to_thread(get_unpublished_events)

                for event in events:
                    envelope = json.loads(event["payload"])

                    await producer.send_and_wait(
                        topic=BOOKING_EVENTS_TOPIC,
                        key=envelope["transaction_id"].encode("utf-8"),
                        value=event["payload"].encode("utf-8"),
                    )

                    await asyncio.to_thread(
                        mark_event_published,
                        event["id"],
                    )

                if not events:
                    await asyncio.sleep(1)

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Kafka event dispatcher failed")
        finally:
            if producer is not None:
                await producer.stop()

        await asyncio.sleep(3)