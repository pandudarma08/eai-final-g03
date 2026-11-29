import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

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

BOOKING_EVENTS_DLQ_TOPIC = os.getenv(
    "BOOKING_EVENTS_DLQ_TOPIC",
    f"{BOOKING_EVENTS_TOPIC}.dlq",
)

MAX_EVENT_RETRIES = 3
RETRY_DELAY_SECONDS = 1.0


async def commit_message_offset(consumer, message) -> None:
    await consumer.commit(
        offsets={
            TopicPartition(
                message.topic,
                message.partition,
            ): message.offset + 1
        }
    )


async def send_to_dead_letter(message, reason, retry_count) -> None:
    headers = list(message.headers or [])
    headers.extend(
        [
            ("x-dlq-reason", reason.encode("utf-8")),
            ("x-retry-count", str(retry_count).encode("utf-8")),
            ("x-source-topic", message.topic.encode("utf-8")),
        ]
    )

    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        enable_idempotence=True,
    )

    await producer.start()

    try:
        await producer.send_and_wait(
            topic=BOOKING_EVENTS_DLQ_TOPIC,
            key=message.key,
            value=message.value,
            headers=headers,
        )
    finally:
        await producer.stop()


async def process_message(consumer, message) -> None:
    last_error = None

    for retry_count in range(1, MAX_EVENT_RETRIES + 1):
        try:
            event = json.loads(message.value)
            processed = await asyncio.to_thread(apply_booking_status, event)

            await commit_message_offset(consumer, message)

            logger.info(
                "Booking status event handled: event_id=%s applied=%s",
                event["event_id"],
                processed,
            )
            return

        except (json.JSONDecodeError, ValueError, KeyError, TypeError) as error:
            last_error = error

            await send_to_dead_letter(
                message,
                "invalid_event",
                retry_count,
            )
            await commit_message_offset(consumer, message)

            logger.error(
                "Invalid booking event sent to Kafka DLQ: %s",
                error,
            )
            return

        except Exception as error:
            last_error = error
            logger.warning(
                "Booking event retry %s/%s failed: %s",
                retry_count,
                MAX_EVENT_RETRIES,
                error,
            )

            if retry_count < MAX_EVENT_RETRIES:
                await asyncio.sleep(RETRY_DELAY_SECONDS)

    await send_to_dead_letter(
        message,
        "processing_failed",
        MAX_EVENT_RETRIES,
    )
    await commit_message_offset(consumer, message)

    logger.error(
        "Booking event retry limit reached, sent to Kafka DLQ: %s",
        last_error,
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
                await process_message(consumer, message)

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Kafka booking event consumer failed")
        finally:
            if consumer is not None and consumer_started:
                await consumer.stop()

        await asyncio.sleep(3)
