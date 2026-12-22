"""О5.2. Отримання сповіщень кожним WebSocket-шлюзом."""

import asyncio
import json
import os
import threading

from confluent_kafka import Consumer

from .jsonlog import INSTANCE, log
from .ws_connections import dispatch_notification


def consume_notifications(
    stop: threading.Event,
    loop: asyncio.AbstractEventLoop,
) -> None:

    topic = os.getenv(
        "NOTIFICATIONS_TOPIC",
        "notifications",
    )

    group_id = f"laundry-notifications-{INSTANCE}"

    while not stop.is_set():
        consumer = Consumer({
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP",
                "kafka:9092",
            ),
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

        def on_assign(consumer, partitions):
            log(
                "ws_consumer.assigned",
                topic=topic,
                group_id=group_id,
                partitions=len(partitions),
            )

        try:
            consumer.subscribe(
                [topic],
                on_assign=on_assign,
            )

            while not stop.is_set():
                message = consumer.poll(0.5)

                if message is None:
                    continue

                if message.error():
                    log(
                        "ws_consumer.error",
                        error=str(message.error()),
                    )
                    continue

                notification = json.loads(message.value())

                future = asyncio.run_coroutine_threadsafe(
                    dispatch_notification(notification),
                    loop,
                )

                delivered = future.result(timeout=5)

                consumer.commit(
                    message=message,
                    asynchronous=False,
                )

                log(
                    "notification.dispatched",
                    notification_id=notification["id"],
                    user_id=notification["user_id"],
                    connections=delivered,
                )

        except Exception as exc:
            log(
                "ws_consumer.failed",
                error=str(exc),
            )

        finally:
            consumer.close()

        stop.wait(1)