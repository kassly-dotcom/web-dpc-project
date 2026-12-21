"""Д4.4: обмежені повторні спроби та карантин."""

import argparse
import json
import time
from datetime import datetime, timezone

from . import db
from .jsonlog import log

HANDLER = "laundry-cycle-start-handler"
MAX_ATTEMPTS = 3
RETRY_DELAY_S = 2.0


def read_record(key):
    with db.engine.connect() as conn:
        return conn.exec_driver_sql(
            """
            SELECT *
            FROM message_quarantine
            WHERE handler = %s AND message_key = %s
            """,
            (HANDLER, key),
        ).mappings().first()


def decode(raw):
    event = json.loads(raw)

    if not isinstance(event, dict):
        raise ValueError("Invalid event")

    if not isinstance(event.get("id"), str) or not event["id"]:
        raise ValueError("Missing event id")

    return event


def record_failure(message, key, event_id, raw, error):
    reason = f"{type(error).__name__}: {error}"[:1000]

    with db.engine.begin() as conn:
        row = conn.exec_driver_sql(
            """
            INSERT INTO message_quarantine
                (handler, message_key, event_id, topic,
                 partition_id, message_offset, raw_message,
                 attempts, reason, state, next_attempt_at)
            VALUES
                (%(handler)s, %(key)s, %(event_id)s, %(topic)s,
                 %(partition)s, %(offset)s, %(raw)s,
                 1, %(reason)s, 'retrying',
                 now() + %(delay)s * interval '1 second')
            ON CONFLICT (handler, message_key)
            DO UPDATE SET
                attempts = message_quarantine.attempts + 1,
                reason = EXCLUDED.reason,
                state = CASE
                    WHEN message_quarantine.attempts + 1 >= %(max)s
                    THEN 'quarantined'
                    ELSE 'retrying'
                END,
                next_attempt_at = CASE
                    WHEN message_quarantine.attempts + 1 >= %(max)s
                    THEN NULL
                    ELSE now() + %(delay)s * interval '1 second'
                END,
                quarantined_at = CASE
                    WHEN message_quarantine.attempts + 1 >= %(max)s
                    THEN now()
                    ELSE NULL
                END
            WHERE message_quarantine.state = 'retrying'
            RETURNING attempts, state
            """,
            {
                "handler": HANDLER,
                "key": key,
                "event_id": event_id,
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
                "raw": raw,
                "reason": reason,
                "delay": RETRY_DELAY_S,
                "max": MAX_ATTEMPTS,
            },
        ).mappings().first()

    if row is None:
        row = read_record(key)

    log(
        "message." + row["state"],
        event_id=event_id,
        message_key=key,
        attempts=row["attempts"],
        reason=reason,
    )

    return row["state"]


def handle_message(message, process, sleep=time.sleep):
    raw = message.value() or b""

    try:
        event_id = decode(raw)["id"]
    except Exception:
        event_id = None

    if event_id and len(event_id) <= 256:
        key = "event:" + event_id
    else:
        key = (
            f"transport:{message.topic()}:"
            f"{message.partition()}:{message.offset()}"
        )

    while True:
        row = read_record(key)

        if row:
            if row["state"] in {"quarantined", "resolved"}:
                return row["state"]

            due = row["next_attempt_at"]

            if due:
                delay = (
                    due - datetime.now(timezone.utc)
                ).total_seconds()

                if delay > 0:
                    sleep(delay)

        try:
            result = process(decode(raw))

        except Exception as exc:
            state = record_failure(
                message, key, event_id, raw, exc
            )

            if state == "quarantined":
                return state

        else:
            with db.engine.begin() as conn:
                conn.exec_driver_sql(
                    """
                    DELETE FROM message_quarantine
                    WHERE handler = %s
                      AND message_key = %s
                      AND state = 'retrying'
                    """,
                    (HANDLER, key),
                )

            return result


def replay(key, process=None):
    if not key.startswith(("event:", "transport:")):
        key = "event:" + key

    row = read_record(key)

    if row is None:
        raise ValueError("Message not found")

    if row["state"] == "resolved":
        return "resolved"

    if row["state"] != "quarantined":
        raise ValueError("Message is not quarantined")

    if process is None:
        from .consumer import process_event
        process = process_event

    # Повтор використовує початкове повідомлення та його ID.
    try:
        result = process(decode(bytes(row["raw_message"])))

    except Exception as exc:
        with db.engine.begin() as conn:
            conn.exec_driver_sql(
                """
                UPDATE message_quarantine
                SET reason = %s
                WHERE handler = %s AND message_key = %s
                """,
                (str(exc)[:1000], HANDLER, key),
            )

        raise

    with db.engine.begin() as conn:
        conn.exec_driver_sql(
            """
            UPDATE message_quarantine
            SET state = 'resolved', resolved_at = now()
            WHERE handler = %s AND message_key = %s
            """,
            (HANDLER, key),
        )

    log(
        "quarantine.replayed",
        event_id=row["event_id"],
        message_key=key,
        result=result,
    )

    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["list", "replay"])
    parser.add_argument("key", nargs="?")

    args = parser.parse_args()

    if args.command == "replay":
        if not args.key:
            parser.error("Specify message key or event ID")

        print(replay(args.key))
        return

    with db.engine.connect() as conn:
        rows = conn.exec_driver_sql(
            """
            SELECT message_key, event_id, attempts,
                   reason, state, quarantined_at
            FROM message_quarantine
            WHERE state = 'quarantined'
            ORDER BY quarantined_at
            """
        ).mappings().all()

    print(json.dumps(
        [dict(row) for row in rows],
        ensure_ascii=False,
        indent=2,
        default=str,
    ))


if __name__ == "__main__":
    main()
