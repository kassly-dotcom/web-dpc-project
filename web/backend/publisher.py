"""О4.2: публікація подій із transactional outbox у Kafka."""

import json
import logging
import os
from datetime import datetime, timezone

from confluent_kafka import Producer

from .db import engine
from .drain import stop_on_signal
from .event_format import to_cloudevent
from .jsonlog import log as trace_log
from .faults import fault

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("outbox-publisher")


SELECT_EVENTS = """
    SELECT id, event_type, entity_id, entity_version, payload, occurred_at
    FROM outbox_event
    WHERE published_at IS NULL
    ORDER BY occurred_at, id
    LIMIT %s
    FOR UPDATE SKIP LOCKED
"""


def publish_batch(producer, topic, batch_size=20, timeout=10.0):
    """Публікує порцію подій і позначає їх після підтвердження Kafka."""

    published = 0
    delivered_events = []

    # Блокування рядків утримується до підтвердження Kafka та COMMIT.
    with engine.begin() as conn:
        rows = conn.exec_driver_sql(
            SELECT_EVENTS, (batch_size,)
        ).mappings().all()

        for row in rows:
            payload = row["payload"]

            if isinstance(payload, str):
                payload = json.loads(payload)

            occurred = row["occurred_at"]
            if isinstance(occurred, datetime):
                occurred = (
                    occurred.astimezone(timezone.utc)
                    .isoformat()
                    .replace("+00:00", "Z")
                )

            event = to_cloudevent(row, payload, occurred)

            delivery = []

            def on_delivery(error, message):
                delivery.append(error)

            fault("publisher_before_send")
            producer.produce(
                topic,
                key=str(row["entity_id"]),
                value=json.dumps(
                    event,
                    ensure_ascii=False,
                    default=str,
                ).encode("utf-8"),
                on_delivery=on_delivery,
                headers={"content-type": "application/cloudevents+json"},
            )

            pending = producer.flush(timeout)

            if pending:
                raise TimeoutError(
                    f"Kafka delivery timeout: {pending} messages pending"
                )

            if not delivery:
                raise RuntimeError("Kafka delivery was not confirmed")

            if delivery[0] is not None:
                raise RuntimeError(
                    f"Kafka delivery failed: {delivery[0]}"
                )

            # Позначаємо подію лише після підтвердження брокера.
            result = conn.exec_driver_sql(
                """
                UPDATE outbox_event
                SET published_at = now()
                WHERE id = %s AND published_at IS NULL
                """,
                (str(row["id"]),),
            )

            if result.rowcount != 1:
                raise RuntimeError(
                    f"Could not mark event {row['id']} as published"
                )

            published += 1
            delivered_events.append(event)

    for event in delivered_events:
        trace_log(
            "outbox.published",
            event_id=event["id"],
            event_type=event["type"],
            entity_id=event["subject"],
            request_id=event.get("requestid"),
            operation_id=event["data"].get("operation_id"),
            topic=topic,
        )

    return published


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.getenv("DOMAIN_EVENTS_TOPIC", "domain-events")
    batch_size = int(os.getenv("PUBLISHER_BATCH_SIZE", "20"))
    poll_interval = float(os.getenv("PUBLISHER_POLL_INTERVAL_S", "1"))
    timeout = float(os.getenv("KAFKA_DELIVERY_TIMEOUT_S", "10"))

    if batch_size < 1 or poll_interval <= 0 or timeout <= 0:
        raise ValueError("Invalid publisher configuration")

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": int(timeout * 1000),
    })

    log.info("Publisher started: topic=%s broker=%s", topic, bootstrap)

    # О6.3. Розпочата порція завершується, нова після сигналу не береться.
    stop = stop_on_signal()

    while not stop.is_set():
        try:
            count = publish_batch(
                producer,
                topic,
                batch_size,
                timeout,
            )

            if count:
                log.info("Published %s events", count)
            else:
                stop.wait(poll_interval)

        except Exception:
            log.exception("Publisher iteration failed; events remain retryable")
            stop.wait(poll_interval)

    trace_log("shutdown.done")


if __name__ == "__main__":
    main()
