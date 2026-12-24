"""Завершення циклів і звільнення потужності поверху."""

import json

from . import db
from .outbox import add_event


def finish_due_cycles(batch_size=20):
    completed = 0

    with db.engine.begin() as conn:
        rows = conn.exec_driver_sql(
            """
            SELECT c.id, c.user_id, c.machine_id,
                   m.floor_id,
                   coalesce(c.program_power_w, m.power_w) AS power_w,
                   o.id AS operation_id
            FROM cycle c
            JOIN machine m ON m.id = c.machine_id
            LEFT JOIN operation o ON o.cycle_id = c.id
            WHERE c.status = 'running'
              AND c.started_at
                  + c.duration_min * interval '1 minute' <= now()
            ORDER BY c.started_at, c.id
            LIMIT %s
            FOR UPDATE OF c SKIP LOCKED
            """,
            (batch_size,),
        ).all()

        for row in rows:
            version = conn.exec_driver_sql(
                """
                UPDATE cycle
                SET status = 'done',
                    finished_at = now(),
                    version = version + 1
                WHERE id = %s
                RETURNING version
                """,
                (row.id,),
            ).scalar_one()

            released = conn.exec_driver_sql(
                """
                UPDATE floor
                SET used_w = used_w - %s
                WHERE id = %s
                  AND used_w >= %s
                """,
                (row.power_w, row.floor_id, row.power_w),
            )

            if released.rowcount != 1:
                raise RuntimeError("Floor power accounting mismatch")

            conn.exec_driver_sql(
                """
                UPDATE machine
                SET status = 'available'
                WHERE id = %s AND status = 'running'
                """,
                (row.machine_id,),
            )

            payload = {
                "cycle_id": str(row.id),
                "machine_id": str(row.machine_id),
                "status": "done",
            }

            event_id = add_event(
                conn,
                "cycle.finished",
                str(row.id),
                version,
                payload,
            )

            conn.exec_driver_sql(
                """
                INSERT INTO notification
                    (user_id, operation_id, event_id,
                     event_type, payload)
                VALUES (%s, %s, %s, %s, %s::jsonb)
                """,
                (
                    row.user_id,
                    row.operation_id,
                    event_id,
                    "cycle.finished",
                    json.dumps(payload),
                ),
            )

            completed += 1

    return completed
