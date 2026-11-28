import asyncio
import logging
import os

import aio_pika

from database import get_unpublished_commands, mark_published

logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://eai:demo_local_kelompok3@rabbitmq:5672/",
)

COMMAND_QUEUE = os.getenv(
    "COMMAND_QUEUE",
    "eai.commands.process-booking",
)


async def dispatch_outbox() -> None:
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)

            async with connection:
                channel = await connection.channel(
                    publisher_confirms=True,
                )

                queue = await channel.declare_queue(
                    COMMAND_QUEUE,
                    durable=True,
                )

                while True:
                    commands = await asyncio.to_thread(
                        get_unpublished_commands,
                    )

                    if not commands:
                        await asyncio.sleep(1)
                        continue

                    for command in commands:
                        message = aio_pika.Message(
                            body=command["payload"].encode(),
                            content_type="application/json",
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                            message_id=command["message_id"],
                        )

                        await channel.default_exchange.publish(
                            message,
                            routing_key=COMMAND_QUEUE,
                        )

                        await asyncio.to_thread(
                            mark_published,
                            command["id"],
                        )

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Outbox dispatcher failed")
            await asyncio.sleep(3)