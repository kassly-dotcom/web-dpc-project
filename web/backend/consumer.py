"""О4.3: обробник подій асинхронного запуску циклів."""

import json
import os

from confluent_kafka import Consumer, TopicPartition

from . import db
from .completion import finish_due_cycles
from .drain import stop_on_signal
from .faults import fault
from .jsonlog import log
from .outbox import add_event
from .simulator import start_external


HANDLER = "cycle-start-handler"
TOPIC = os.getenv("DOMAIN_EVENTS_TOPIC", "domain-events")


def _processed(conn, event_id):
    return conn.exec_driver_sql(
        """
        SELECT 1
        FROM processed_message
        WHERE handler = %s AND event_id = %s
        """,
        (HANDLER, event_id),
    ).first() is not None


def _operation(conn, operation_id):
    row = conn.exec_driver_sql(
        """
        SELECT *
        FROM operation
        WHERE id = %s
        FOR UPDATE
        """,
        (operation_id,),
    ).first()

    if row is None:
        raise RuntimeError("Operation not found")

    return row


def process_event(event, external=None):
    """Обробляє повідомлення зі збереженням ідемпотентності."""
    from .event_format import normalize_event
    event = normalize_event(event)

    if event.get("type") != "cycle.start_requested":
        return "ignored"

    if external is None:
        external = start_external

    event_id = event["id"]
    payload = event["payload"]
    operation_id = payload["operation_id"]

    # 1. Коротка транзакція: перевірка та стан running.
    with db.engine.begin() as conn:
        operation = _operation(conn, operation_id)

        if _processed(conn, event_id):
            return "duplicate"

        if str(operation.cycle_id) != payload["cycle_id"]:
            raise RuntimeError("Cycle identifier mismatch")

        if operation.state in {"succeeded", "failed"}:
            return "duplicate"

        if operation.state == "pending":
            conn.exec_driver_sql(
                """
                UPDATE operation
                SET state = 'running',
                    version = version + 1,
                    updated_at = now()
                WHERE id = %s
                """,
                (operation_id,),
            )

    log(
        "operation.running",
        operation_id=operation_id,
        event_id=event_id,
        request_id=payload.get("request_id"),
    )

    # 2. Повільний виклик ПОЗА транзакцією PostgreSQL.
    result = external(payload)

    outcome = result.get("outcome")

    if outcome not in {"succeeded", "declined"}:
        raise RuntimeError("Unknown external outcome")

    # О4.4: керована відмова після зовнішнього ефекту.
    fault("after_external_before_commit")

    # 3. Одна транзакція для всіх локальних ефектів.
    with db.engine.begin() as conn:
        operation = _operation(conn, operation_id)

        if _processed(conn, event_id):
            return "duplicate"

        if operation.state in {"succeeded", "failed"}:
            return "duplicate"

        cycle = conn.exec_driver_sql(
            """
            SELECT c.id, c.user_id, c.machine_id,
                   c.status, c.start_pending,
                   m.floor_id,
                   coalesce(c.program_power_w, m.power_w) AS power_w
            FROM cycle c
            JOIN machine m ON m.id = c.machine_id
            WHERE c.id = %s
            FOR UPDATE OF c
            """,
            (operation.cycle_id,),
        ).first()

        if cycle is None:
            raise RuntimeError("Cycle not found")

        if cycle.status != "held" or not cycle.start_pending:
            raise RuntimeError("Cycle is not awaiting start")

        if outcome == "succeeded":
            state = "succeeded"
            notification_type = "cycle.started"

            version = conn.exec_driver_sql(
                """
                UPDATE cycle
                SET status = 'running',
                    start_pending = FALSE,
                    started_at = now(),
                    version = version + 1
                WHERE id = %s
                RETURNING version
                """,
                (cycle.id,),
            ).scalar_one()

            conn.exec_driver_sql(
                """
                UPDATE machine
                SET status = 'running'
                WHERE id = %s
                """,
                (cycle.machine_id,),
            )

            # Потужність зарезервовано під час створення операції.
            # Повторно її не додаємо.
            add_event(
                conn,
                "cycle.started",
                str(cycle.id),
                version,
                {
                    "cycle_id": str(cycle.id),
                    "operation_id": operation_id,
                    **result,
                },
            )

        else:
            state = "failed"
            notification_type = "cycle.start_failed"

            # Відхилена оплата: скасування бронювання.
            conn.exec_driver_sql(
                """
                UPDATE cycle
                SET status = 'cancelled',
                    start_pending = FALSE,
                    version = version + 1
                WHERE id = %s
                """,
                (cycle.id,),
            )

            conn.exec_driver_sql(
                """
                UPDATE machine
                SET status = 'available'
                WHERE id = %s
                  AND status = 'reserved'
                """,
                (cycle.machine_id,),
            )

            # Звільнення раніше зарезервованої потужності.
            released = conn.exec_driver_sql(
                """
                UPDATE floor
                SET used_w = used_w - %s
                WHERE id = %s
                  AND used_w >= %s
                """,
                (cycle.power_w, cycle.floor_id, cycle.power_w),
            )

            if released.rowcount != 1:
                raise RuntimeError(
                    "Floor power accounting mismatch"
                )

        conn.exec_driver_sql(
            """
            UPDATE operation
            SET state = %s,
                version = version + 1,
                result = %s::jsonb,
                updated_at = now()
            WHERE id = %s
            """,
            (state, json.dumps(result), operation_id),
        )

        conn.exec_driver_sql(
            """
            INSERT INTO processed_message (handler, event_id)
            VALUES (%s, %s)
            """,
            (HANDLER, event_id),
        )

        conn.exec_driver_sql(
            """
            INSERT INTO notification
                (user_id, operation_id, event_id,
                 event_type, payload)
            VALUES (%s, %s, %s, %s, %s::jsonb)
            """,
            (
                cycle.user_id,
                operation_id,
                event_id,
                notification_type,
                json.dumps({
                    **result,
                    "cycle_id": str(cycle.id),
                    "machine_id": str(cycle.machine_id),
                }),
            ),
        )

    log(
        "operation.completed",
        operation_id=operation_id,
        event_id=event_id,
        state=state,
        request_id=payload.get("request_id"),
    )

    return state


class Stopping(Exception):
    """О6.3. Завершення між спробами: повідомлення лишається непідтвердженим."""


def main():
    stop = stop_on_signal()

    def pause(seconds):
        if stop.wait(seconds):
            raise Stopping

    consumer = Consumer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP", "kafka:9092"
        ),
        "group.id": "laundry-cycle-start-handler",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })

    consumer.subscribe([TOPIC])

    log("consumer.ready", topic=TOPIC)

    try:
        # О6.3. Після сигналу нових повідомлень не беремо, поточне доводимо до кінця.
        while not stop.is_set():
            try:
                completed = finish_due_cycles()
                if completed:
                    log("cycles.finished", count=completed)
            except Exception as exc:
                log("completion.error", error=str(exc))

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                log("consumer.error", error=str(message.error()))
                continue

            try:
                from .quarantine import handle_message
                handle_message(message, process_event, sleep=pause)

                # ACK після фіксації ефекту або збереження в карантині.
                offsets = consumer.commit(
                    message=message,
                    asynchronous=False,
                )

                if offsets and any(p.error for p in offsets):
                    raise RuntimeError("Kafka offset commit failed")

            except Stopping:
                log("consumer.left_unacknowledged", offset=message.offset())
                break

            except Exception as exc:
                log(
                    "consumer.retry",
                    error=str(exc),
                    offset=message.offset(),
                )

                # Повідомлення не підтверджено.
                # Повторюємо його після паузи.
                stop.wait(2)

                consumer.seek(
                    TopicPartition(
                        message.topic(),
                        message.partition(),
                        message.offset(),
                    )
                )

    finally:
        consumer.close()
        log("shutdown.done")


if __name__ == "__main__":
    main()
