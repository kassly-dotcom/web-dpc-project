"""Цикли: О1.4 POST /v1/cycles (бронювання), О1.5 GET /v1/cycles (список із курсором)
і GET /v1/cycles/{cycle_id} (стан одного циклу для клієнта О1.7).

О1.5. Порядок повний: created_at DESC, id DESC. Наступна сторінка — рядки строго ПІСЛЯ
пари (created_at, id) з курсора (порівняння пар у SQL). Вибираємо limit + 1 рядків:
зайвий лише показує, що є наступна сторінка; курсор будуємо за ОСТАННІМ ПОВЕРНЕНИМ.
Індекс під цей запит: (user_id, created_at DESC, id DESC) — міграція 003_cycle_list_index.sql.

О1.4. Бронювання — одна транзакція: машина блокується SELECT ... FOR UPDATE, перевіряються
стан машини, тип і активні цикли, створюється цикл held на 10 хв, машина стає reserved.
Відповідь надсилається лише після COMMIT.
"""

from datetime import datetime, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Path, Query, Response
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import Connection
from sqlalchemy.exc import DataError, IntegrityError

from .auth import current_user_id
from .cursor import InvalidCursor, decode_cursor, encode_cursor
from .db import get_connection
from .problems import ProblemError

router = APIRouter(prefix="/v1/cycles", tags=["cycles"])

MAX_LIMIT = 50
DEFAULT_LIMIT = 20

_COLUMNS = """id, machine_id, program, duration_min, status, version, price_kopecks,
              created_at, expires_at, started_at, finished_at"""

FIRST_PAGE_SQL = f"""
    SELECT {_COLUMNS}
    FROM cycle
    WHERE user_id = %(user_id)s
    ORDER BY created_at DESC, id DESC
    LIMIT %(fetch)s
"""

NEXT_PAGE_SQL = f"""
    SELECT {_COLUMNS}
    FROM cycle
    WHERE user_id = %(user_id)s
      AND (created_at, id) < (%(after_t)s, %(after_id)s)
    ORDER BY created_at DESC, id DESC
    LIMIT %(fetch)s
"""


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    # Контракт О1.3: час у UTC незалежно від часового поясу сесії бази.
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _cycle_json(row) -> dict:
    return {
        "id": str(row.id),
        "machine_id": str(row.machine_id),
        "program": row.program,
        "duration_min": row.duration_min,
        "status": row.status,
        "version": row.version,
        "price_kopecks": row.price_kopecks,
        "currency": "UAH",
        "created_at": _iso(row.created_at),
        "expires_at": _iso(row.expires_at),
        "started_at": _iso(row.started_at),
        "finished_at": _iso(row.finished_at),
    }


def _bad_cursor(reason: str) -> ProblemError:
    return ProblemError(400, "invalid_cursor", "Invalid cursor",
                        f"Cursor is malformed ({reason}); start again without cursor")


@router.get("")
def list_cycles(
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
    limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = DEFAULT_LIMIT,
    cursor: Annotated[str | None, Query(min_length=1, max_length=512)] = None,
):
    params = {"user_id": user_id, "fetch": limit + 1}
    if cursor is None:
        sql = FIRST_PAGE_SQL
    else:
        try:
            after_t, after_id = decode_cursor(cursor)
        except InvalidCursor as exc:
            raise _bad_cursor(str(exc)) from exc
        sql = NEXT_PAGE_SQL
        params |= {"after_t": after_t, "after_id": after_id}

    try:
        rows = conn.exec_driver_sql(sql, params).all()
    except DataError as exc:  # напр., id у курсорі не відповідає типу стовпця
        conn.rollback()
        raise _bad_cursor("id has wrong format") from exc

    page = rows[:limit]
    has_more = len(rows) > limit
    next_cursor = encode_cursor(page[-1].created_at, page[-1].id) if has_more else None
    return {"items": [_cycle_json(r) for r in page], "next_cursor": next_cursor}


# О1.4. Навчальні параметри програм (модель О1.1, розд. 9.3).
PROGRAMS = {
    "standard_wash": {"kind": "washer", "duration_min": 60, "price_kopecks": 5000},
    "standard_dry": {"kind": "dryer", "duration_min": 45, "price_kopecks": 4000},
}


class CycleCreate(BaseModel):
    """Тіло POST /v1/cycles за контрактом: зайві поля заборонено (422)."""

    model_config = ConfigDict(extra="forbid")

    machine_id: str = Field(min_length=1, max_length=64)
    program: Literal["standard_wash", "standard_dry"]


def _busy(machine_id: str) -> ProblemError:
    return ProblemError(409, "machine_busy", "Machine is busy",
                        f"Machine {machine_id} already has an active cycle")


@router.post("", status_code=201)
def create_cycle(
    body: CycleCreate,
    response: Response,
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
):
    program = PROGRAMS[body.program]

    try:
        # Блокуємо рядок машини: другий запит на ту саму машину чекатиме тут до кінця транзакції.
        machine = conn.exec_driver_sql(
            """
            SELECT id, status, kind
            FROM machine
            WHERE id::text = %(machine_id)s
            FOR UPDATE
            """,
            {"machine_id": body.machine_id},
        ).first()

        if machine is None:
            raise ProblemError(404, "machine_not_found", "Machine not found",
                               f"Machine {body.machine_id} does not exist")

        if machine.status == "out_of_service":
            raise ProblemError(409, "machine_out_of_service", "Machine is out of service",
                               f"Machine {body.machine_id} is out of service")

        if machine.kind != program["kind"]:
            raise ProblemError(409, "program_machine_mismatch", "Program does not match machine",
                               f"Program {body.program} cannot be used with {machine.kind}")

        # Прострочені бронювання цієї машини переводимо в expired.
        conn.exec_driver_sql(
            """
            UPDATE cycle
            SET status = 'expired', version = version + 1
            WHERE machine_id = %(machine_id)s
              AND status = 'held'
              AND expires_at <= now()
            """,
            {"machine_id": machine.id},
        )

        # Якщо активних циклів більше немає, машина знову доступна.
        conn.exec_driver_sql(
            """
            UPDATE machine
            SET status = 'available'
            WHERE id = %(machine_id)s
              AND status = 'reserved'
              AND NOT EXISTS (
                  SELECT 1 FROM cycle
                  WHERE machine_id = %(machine_id)s AND status IN ('held', 'running')
              )
            """,
            {"machine_id": machine.id},
        )

        # Інваріант: не більше одного активного циклу (held або running) на машину.
        active = conn.exec_driver_sql(
            """
            SELECT id FROM cycle
            WHERE machine_id = %(machine_id)s AND status IN ('held', 'running')
            LIMIT 1
            """,
            {"machine_id": machine.id},
        ).first()
        if active is not None:
            raise _busy(body.machine_id)

        # Бронювання на 10 хвилин.
        row = conn.exec_driver_sql(
            """
            INSERT INTO cycle (user_id, machine_id, program, duration_min, status, version,
                               price_kopecks, created_at, expires_at)
            VALUES (%(user_id)s::bigint, %(machine_id)s, %(program)s, %(duration_min)s, 'held', 1,
                    %(price_kopecks)s, now(), now() + interval '10 minutes')
            RETURNING id, machine_id, program, duration_min, status, version, price_kopecks,
                      created_at, expires_at, started_at, finished_at
            """,
            {
                "user_id": user_id,
                "machine_id": machine.id,
                "program": body.program,
                "duration_min": program["duration_min"],
                "price_kopecks": program["price_kopecks"],
            },
        ).first()

        # Стан машини змінюється в тій самій транзакції.
        conn.exec_driver_sql(
            "UPDATE machine SET status = 'reserved' WHERE id = %(machine_id)s",
            {"machine_id": machine.id},
        )

        conn.commit()  # фіксуємо до відповіді клієнту

    except IntegrityError as exc:
        # Запасний захист: унікальний індекс uq_machine_active_cycle (О1.2).
        conn.rollback()
        raise _busy(body.machine_id) from exc

    except Exception:
        if conn.in_transaction():
            conn.rollback()
        raise

    response.headers["Location"] = f"/v1/cycles/{row.id}"
    return _cycle_json(row)


@router.get("/{cycle_id}")
def get_cycle(
    cycle_id: Annotated[str, Path(min_length=1, max_length=64)],
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
):
    """Стан одного циклу. Чужий цикл — такий самий 404, як неіснуючий (контракт О1.3).

    Власника перевіряємо в самому запиті до бази (user_id у WHERE), а не окремим кроком.
    """
    row = conn.exec_driver_sql(
        f"""
        SELECT {_COLUMNS}
        FROM cycle
        WHERE id::text = %(cycle_id)s AND user_id = %(user_id)s::bigint
        """,
        {"cycle_id": cycle_id, "user_id": user_id},
    ).first()
    if row is None:
        raise ProblemError(404, "cycle_not_found", "Cycle not found")
    return _cycle_json(row)
