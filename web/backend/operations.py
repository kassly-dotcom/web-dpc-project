"""О4.1. Асинхронні операції запуску циклів."""

import json
from datetime import datetime, time, timedelta, timezone
from typing import Annotated
from uuid import uuid4
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, Header, Path, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict
from sqlalchemy import Connection

from .auth import current_user_id
from .db import get_connection
from .event_format import SCHEMA_VERSION
from .idempotency import require_key
from .problems import ProblemError
from .ratelimit import limit_writes


router = APIRouter(prefix="/v1", tags=["operations"])


class StartIn(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _operation_json(row):
    return {
        "id": str(row.id),
        "cycle_id": str(row.cycle_id),
        "state": row.state,
        "version": row.version,
        "result": row.result,
        "created_at": row.created_at.isoformat(),
        "updated_at": row.updated_at.isoformat(),
    }


def _accepted(row, replayed=False):
    headers = {
        "Location": f"/v1/operations/{row.id}",
        "Retry-After": "1",
        "Cache-Control": "no-store",
    }

    if replayed:
        headers["Idempotent-Replayed"] = "true"

    return JSONResponse(
        _operation_json(row),
        status_code=202,
        headers=headers,
    )


def _find_by_key(conn, user_id, key):
    return conn.exec_driver_sql(
        """
        SELECT *
        FROM operation
        WHERE user_id = %(user_id)s
          AND idempotency_key = %(key)s
        """,
        {"user_id": int(user_id), "key": key},
    ).first()


def _replay(conn, row, cycle_id):
    conn.rollback()

    if str(row.cycle_id) != cycle_id:
        raise ProblemError(
            422,
            "idempotency_key_reused",
            "Idempotency-Key reused",
            "This key belongs to another cycle",
        )

    return _accepted(row, replayed=True)


def _within_quiet_hours(now, duration_min, zone_name):
    zone = ZoneInfo(zone_name)
    local_now = now.astimezone(zone)

    deadline = datetime.combine(
        local_now.date(),
        time(23, 0),
        tzinfo=zone,
    )

    finish = now + timedelta(minutes=duration_min)

    return finish <= deadline.astimezone(timezone.utc)


@router.post(
    "/cycles/{cycle_id}/starts",
    status_code=202,
    dependencies=[Depends(limit_writes)],
)
def start_cycle(
    cycle_id: Annotated[str, Path(min_length=1, max_length=64)],
    request: Request,
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key")
    ] = None,
    body: StartIn | None = None,
):
    key = require_key(idempotency_key)

    # Повторний запит повертає ту саму операцію.
    existing = _find_by_key(conn, user_id, key)

    if existing is not None:
        return _replay(conn, existing, cycle_id)

    # Перевірка власника та блокування циклу.
    cycle = conn.exec_driver_sql(
        """
        SELECT c.*, m.floor_id,
               coalesce(c.program_power_w, m.power_w) AS power_w,
               m.status AS machine_status,
               f.timezone
        FROM cycle c
        JOIN machine m ON m.id = c.machine_id
        JOIN floor f ON f.id = m.floor_id
        WHERE c.id::text = %(cycle_id)s
          AND c.user_id = %(user_id)s
        FOR UPDATE OF c
        """,
        {
            "cycle_id": cycle_id,
            "user_id": int(user_id),
        },
    ).first()

    if cycle is None:
        raise ProblemError(
            404, "cycle_not_found", "Cycle not found"
        )

    # Повторна перевірка після отримання блокування.
    existing = _find_by_key(conn, user_id, key)

    if existing is not None:
        return _replay(conn, existing, cycle_id)

    now = datetime.now(timezone.utc)

    if cycle.status != "held" or cycle.start_pending:
        raise ProblemError(
            409,
            "cycle_not_startable",
            "Cycle cannot be started",
        )

    if cycle.expires_at <= now:
        raise ProblemError(
            409,
            "booking_expired",
            "Booking has expired",
        )

    if cycle.machine_status == "out_of_service":
        raise ProblemError(
            409,
            "machine_out_of_service",
            "Machine is out of service",
        )

    if not _within_quiet_hours(
        now, cycle.duration_min, cycle.timezone
    ):
        raise ProblemError(
            409,
            "quiet_hours",
            "Cycle would finish after 23:00",
        )
    # Атомарне резервування потужності поверху.
    reserved = conn.exec_driver_sql(
        """
        UPDATE floor
        SET used_w = used_w + %(power_w)s
        WHERE id = %(floor_id)s
          AND used_w + %(power_w)s <= limit_w
        RETURNING used_w
        """,
        {
            "power_w": cycle.power_w,
            "floor_id": cycle.floor_id,
        },
    ).first()

    if reserved is None:
        raise ProblemError(
            409,
            "floor_power_limit",
            "Floor power limit exceeded",
            "Not enough available power on this floor",
        )

    operation_id = str(uuid4())

    row = conn.exec_driver_sql(
        """
        INSERT INTO operation
            (id, cycle_id, user_id, idempotency_key)
        VALUES
            (%(id)s, %(cycle_id)s, %(user_id)s, %(key)s)
        ON CONFLICT DO NOTHING
        RETURNING *
        """,
        {
            "id": operation_id,
            "cycle_id": cycle.id,
            "user_id": int(user_id),
            "key": key,
        },
    ).first()

    if row is None:
        existing = _find_by_key(conn, user_id, key)

        if existing is not None:
            return _replay(conn, existing, cycle_id)

        raise ProblemError(
            409,
            "start_already_requested",
            "Start operation already exists",
        )

    # Бронювання захищене, поки виконується запуск.
    version = conn.exec_driver_sql(
        """
        UPDATE cycle
        SET start_pending = TRUE,
            version = version + 1
        WHERE id = %(cycle_id)s
        RETURNING version
        """,
        {"cycle_id": cycle.id},
    ).scalar_one()

    payload = {
        "schema_version": SCHEMA_VERSION,
        "operation_id": operation_id,
        "cycle_id": str(cycle.id),
        "user_id": user_id,
        "machine_id": str(cycle.machine_id),
        "floor_id": str(cycle.floor_id),
        "power_w": cycle.power_w,
        "program": cycle.program,
        "duration_min": cycle.duration_min,
        "price_kopecks": cycle.price_kopecks,
        "request_id": getattr(request.state, "request_id", None),
    }

    # Операція та подія фіксуються однією транзакцією.
    conn.exec_driver_sql(
        """
        INSERT INTO outbox_event
            (id, event_type, entity_id, entity_version, payload)
        VALUES
            (%(id)s, 'cycle.start_requested',
             %(cycle_id)s, %(version)s, %(payload)s::jsonb)
        """,
        {
            "id": str(uuid4()),
            "cycle_id": str(cycle.id),
            "version": version,
            "payload": json.dumps(payload),
        },
    )

    conn.commit()

    return _accepted(row)


@router.get("/operations/{op}")
def get_operation(
    op: Annotated[str, Path(min_length=1, max_length=64)],
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
):
    row = conn.exec_driver_sql(
        """
        SELECT *
        FROM operation
        WHERE id::text = %(id)s
          AND user_id = %(user_id)s
        """,
        {
            "id": op,
            "user_id": int(user_id),
        },
    ).first()

    if row is None:
        raise ProblemError(
            404,
            "operation_not_found",
            "Operation not found",
        )

    headers = {"Cache-Control": "no-store"}

    if row.state in {"pending", "running"}:
        headers["Retry-After"] = "1"

    return JSONResponse(
        _operation_json(row),
        headers=headers,
    )