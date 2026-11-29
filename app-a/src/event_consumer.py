import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaConsumer, TopicPartition

from database import apply_booking_status

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

BOOKING_EVENTS_TOPIC = os.getenv(
    "BOOKING_EVENTS_TOPIC",
    "booking.status.changed",
)

BOOKING_EVENTS_GROUP = os.getenv(
    "BOOKING_EVENTS_GROUP",
    "app-a-booking-status",
)


async def consume_booking_events() -> None:
    while True:
        consumer = None
        consumer_started = False

        try:
            consumer = AIOKafkaConsumer(
                BOOKING_EVENTS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=BOOKING_EVENTS_GROUP,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            await consumer.start()
            consumer_started = True

            async for message in consumer:
                event = json.loads(message.value)
                processed = await asyncio.to_thread(
                    apply_booking_status,
                    event,
                )

                await consumer.commit(
                    offsets={
                        TopicPartition(
                            message.topic,
                            message.partition,
                        ): message.offset + 1
                    }
                )

                logger.info(
                    "Booking status event handled: event_id=%s applied=%s",
                    event["event_id"],
                    processed,
                )

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Kafka booking event consumer failed")
        finally:
            if consumer is not None and consumer_started:
                await consumer.stop()

        await asyncio.sleep(3)
