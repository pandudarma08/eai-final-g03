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

worker_running = asyncio.Event()
worker_running.set()


def pause_worker() -> None:
    worker_running.clear()


def resume_worker() -> None:
    worker_running.set()


def worker_is_running() -> bool:
    return worker_running.is_set()


async def handle_message(message) -> None:
    try:
        await worker_running.wait()

        command = json.loads(message.body)
        processed = await asyncio.to_thread(process_command, command)

        await message.ack()

        if not processed:
            logger.info("Duplicate command ignored: %s", command["message_id"])

    except (json.JSONDecodeError, ValueError, KeyError, TypeError):
        logger.exception("Invalid command rejected")
        await message.reject(requeue=False)

    except Exception:
        logger.exception("Command processing failed")
        await message.nack(requeue=True)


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

                await queue.consume(handle_message)
                await asyncio.Future()

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("RabbitMQ consumer failed")
            await asyncio.sleep(3)