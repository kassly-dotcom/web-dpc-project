"""О5.2. Публікація сповіщень користувачів у Kafka."""

import json
import os

from confluent_kafka import Producer

from . import db
from .drain import stop_on_signal
from .jsonlog import log


def publish_batch(producer, topic, batch_size=20, timeout=10.0):
    with db.engine.begin() as conn:
        rows = conn.exec_driver_sql(
            """
            SELECT id, user_id, operation_id, event_id, event_type, payload, created_at, position
            FROM notification
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT %s
            FOR UPDATE SKIP LOCKED
            """,
            (batch_size,),
        ).mappings().all()

        if not rows:
            return 0

        deliveries = []

        def on_delivery(error, message):
            deliveries.append(error)

        for row in rows:
            payload = row["payload"]

            if isinstance(payload, str):
                payload = json.loads(payload)

            notification = {
                "type": "notification",
                "id": str(row["id"]),
                "position": row["position"],
                "user_id": str(row["user_id"]),
                "event_id": str(row["event_id"]),
                "event_type": row["event_type"],
                "operation_id": (
                    str(row["operation_id"])
                    if row["operation_id"] is not None
                    else None
                ),
                "payload": payload,
                "created_at": row["created_at"].isoformat(),
            }

            producer.produce(
                topic,
                key=str(row["user_id"]),
                value=json.dumps(
                    notification,
                    ensure_ascii=False,
                ).encode("utf-8"),
                on_delivery=on_delivery,
            )

        pending = producer.flush(timeout)

        if pending:
            raise TimeoutError("Notification delivery timeout")

        if len(deliveries) != len(rows):
            raise RuntimeError("Delivery was not confirmed")

        if any(error is not None for error in deliveries):
            raise RuntimeError("Notification delivery failed")

        for row in rows:
            conn.exec_driver_sql(
                """
                UPDATE notification
                SET published_at = now()
                WHERE id = %s
                """,
                (row["id"],),
            )

    return len(rows)


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

    topic = os.getenv(
        "NOTIFICATIONS_TOPIC",
        "notifications",
    )

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 10000,
    })

    log("notification_publisher.ready", topic=topic)

    # О6.3. Розпочата порція завершується, нова після сигналу не береться.
    stop = stop_on_signal()

    while not stop.is_set():
        try:
            count = publish_batch(producer, topic)

            if count:
                log(
                    "notifications.published",
                    count=count,
                    topic=topic,
                )
            else:
                stop.wait(1)

        except Exception as exc:
            log(
                "notification_publisher.error",
                error=str(exc),
            )
            stop.wait(2)

    log("shutdown.done")


if __name__ == "__main__":
    main()