import asyncio
import json
import logging
import os

import aio_pika

from database import process_command

logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://eai:demo_local_kelompok3@rabbitmq:5672/",
)

COMMAND_QUEUE = os.getenv(
    "COMMAND_QUEUE",
    "eai.commands.process-booking",
)

RETRY_QUEUE = f"{COMMAND_QUEUE}.retry"
DEAD_LETTER_QUEUE = f"{COMMAND_QUEUE}.dlq"
MAX_RETRIES = 3
RETRY_DELAY_MS = 5000

worker_running = asyncio.Event()
worker_running.set()


def pause_worker() -> None:
    worker_running.clear()


def resume_worker() -> None:
    worker_running.set()


def worker_is_running() -> bool:
    return worker_running.is_set()


async def republish(message, target_queue, extra_headers, channel) -> None:
    headers = dict(message.headers or {})
    headers.update(extra_headers)

    outgoing_message = aio_pika.Message(
        body=message.body,
        headers=headers,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        content_type=message.content_type,
        content_encoding=message.content_encoding,
        message_id=message.message_id,
        correlation_id=message.correlation_id,
    )

    await channel.default_exchange.publish(
        outgoing_message,
        routing_key=target_queue.name,
    )


async def handle_message(
    message,
    retry_queue,
    dead_letter_queue,
    channel,
) -> None:
    try:
        await worker_running.wait()

        command = json.loads(message.body)
        processed = await asyncio.to_thread(process_command, command)

        await message.ack()

        if not processed:
            logger.info("Duplicate command ignored: %s", command["message_id"])

    except (json.JSONDecodeError, ValueError, KeyError, TypeError):
        logger.exception("Invalid command sent to DLQ")

        await republish(
            message,
            dead_letter_queue,
            {"x-dead-letter-reason": "invalid_command"},
            channel,
        )
        await message.ack()

    except Exception:
        logger.exception("Command processing failed")

        headers = dict(message.headers or {})

        try:
            retry_count = int(headers.get("x-retry-count", 0))
        except (TypeError, ValueError):
            retry_count = 0

        if retry_count < MAX_RETRIES:
            await republish(
                message,
                retry_queue,
                {"x-retry-count": retry_count + 1},
                channel,
            )
            await message.ack()

            logger.warning(
                "Command scheduled for retry %s/%s",
                retry_count + 1,
                MAX_RETRIES,
            )
        else:
            logger.error("Command retry limit reached, sent to DLQ")

            await republish(
                message,
                dead_letter_queue,
                {
                    "x-retry-count": retry_count,
                    "x-dead-letter-reason": "retry_exhausted",
                },
                channel,
            )
            await message.ack()


async def consume_commands() -> None:
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)

            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=1)

                queue = await channel.declare_queue(
                    COMMAND_QUEUE,
                    durable=True,
                )

                retry_queue = await channel.declare_queue(
                    RETRY_QUEUE,
                    durable=True,
                    arguments={
                        "x-message-ttl": RETRY_DELAY_MS,
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": COMMAND_QUEUE,
                    },
                )

                dead_letter_queue = await channel.declare_queue(
                    DEAD_LETTER_QUEUE,
                    durable=True,
                )

                async def callback(message):
                    await handle_message(
                        message,
                        retry_queue,
                        dead_letter_queue,
                        channel,
                    )

                await queue.consume(callback)
                await asyncio.Future()

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("RabbitMQ consumer failed")
            await asyncio.sleep(3)