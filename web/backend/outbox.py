"""О4.2: транзакційний запис вихідних подій."""

import json
from uuid import uuid4

from .event_format import SCHEMA_VERSION


def add_event(
    conn,
    event_type: str,
    entity_id: str,
    entity_version: int,
    payload: dict,
) -> str:
    event_id = str(uuid4())

    conn.exec_driver_sql(
        """
        INSERT INTO outbox_event
            (id, event_type, entity_id, entity_version, payload)
        VALUES (%s, %s, %s, %s, %s::jsonb)
        """,
        (
            event_id,
            event_type,
            str(entity_id),
            entity_version,
            json.dumps({"schema_version": SCHEMA_VERSION, **payload}),
        ),
    )

    return event_id