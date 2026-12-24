"""Цикли: О1.4 POST /v1/cycles (бронювання), О1.5 GET /v1/cycles (список із курсором)
і GET /v1/cycles/{cycle_id} (стан одного циклу для клієнта О1.7).

О1.5. Порядок повний: created_at DESC, id DESC. Наступна сторінка — рядки строго ПІСЛЯ
пари (created_at, id) з курсора (порівняння пар у SQL). Вибираємо limit + 1 рядків:
зайвий лише показує, що є наступна сторінка; курсор будуємо за ОСТАННІМ ПОВЕРНЕНИМ.
Індекс під цей запит: (user_id, created_at DESC, id DESC) — міграція 003_cycle_list_index.sql.

О1.4. Бронювання — одна транзакція: машина блокується SELECT ... FOR UPDATE, перевіряються
стан машини, тип і активні цикли, створюється цикл held на 10 хв, машина стає reserved.
Відповідь надсилається лише після COMMIT.

ЛР2: О2.2 ключ ідемпотентності в тій самій транзакції (idempotency.py), О2.3 керована відмова
after_commit_before_response, Д2.2 другий спосіб (умовна вставка), Д2.4 PATCH з If-Match,
Д2.5 скасування й повторне скасування, Д2.1 ліміт частоти (ratelimit.py).

ЛР6: програми з власною потужністю (programs.py) і колонка program_power_w. Рядки попередньої
версії мають у ній NULL, для них діє потужність машини.
"""

import os
from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from psycopg.errors import UniqueViolation
from sqlalchemy import Connection
from sqlalchemy.exc import DataError, IntegrityError

from . import idempotency
from .auth import current_user_id
from .cursor import InvalidCursor, decode_cursor, encode_cursor
from .db import get_connection
from .faults import fault
from .idempotency import Stored
from .problems import PROBLEM_MEDIA_TYPE, ProblemError, problem_body
from .ratelimit import limit_writes
from .outbox import add_event
from .programs import DEFAULT_PROGRAM, PROGRAMS, Program, cycle_power, require_available

router = APIRouter(prefix="/v1/cycles", tags=["cycles"])

MAX_LIMIT = 50
DEFAULT_LIMIT = 20


def _columns(table: str = "cycle") -> str:
    """Стовпці циклу. power_w: за програмою, а для рядка попередньої версії (NULL) - машини."""
    names = ("id", "machine_id", "program", "duration_min", "status", "version", "price_kopecks",
             "created_at", "expires_at", "started_at", "finished_at", "start_pending")
    power = (f"coalesce({table}.program_power_w, "
             f"(SELECT nominal.power_w FROM machine AS nominal WHERE nominal.id = {table}.machine_id)) AS power_w")
    return ", ".join([f"{table}.{name}" for name in names] + [power])


_COLUMNS = _columns()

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
        "power_w": row.power_w,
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
        # Оновлення прострочених бронювань перед отриманням списку циклів.
        conn.exec_driver_sql(
            """UPDATE cycle
            SET status = 'expired', version = version + 1
            WHERE user_id = %(user_id)s::bigint
              AND status = 'held'
              AND expires_at <= now() AND NOT start_pending""",
            {"user_id": user_id},
        )
        conn.commit()
        rows = conn.exec_driver_sql(sql, params).all()
    except DataError as exc:  # напр., id у курсорі не відповідає типу стовпця
        conn.rollback()
        raise _bad_cursor("id has wrong format") from exc

    page = rows[:limit]
    has_more = len(rows) > limit
    next_cursor = encode_cursor(page[-1].created_at, page[-1].id) if has_more else None
    return {"items": [_cycle_json(r) for r in page], "next_cursor": next_cursor}


# Д2.2. Два способи зберегти інваріант «машина в одному циклі» (порівняння - README, розд. 7):
#   lock        - блокування рядка машини SELECT ... FOR UPDATE (типовий, з ЛР1);
#   conditional - атомарний умовний запис: INSERT ... ON CONFLICT DO NOTHING на унікальному
#                 частковому індексі uq_machine_active_cycle, без блокування машини.
BOOKING_MODE = os.getenv("BOOKING_MODE", "lock")
CREATE_OPERATION = "create_cycle"


class CycleCreate(BaseModel):
    """Тіло POST /v1/cycles за контрактом: зайві поля заборонено (422). Без program - попередні
    параметри циклу для цього типу машини (О6.1, сумісність із клієнтом без вибору програми)."""

    model_config = ConfigDict(extra="forbid")

    machine_id: str = Field(min_length=1, max_length=64)
    program: Program | None = None


class CyclePatch(BaseModel):
    """Д2.4. Тіло PATCH /v1/cycles/{id}: змінити можна лише програму."""

    model_config = ConfigDict(extra="forbid")

    program: Program


def _problem(status: int, code: str, title: str, detail: str, request_id: str | None) -> Stored:
    return Stored(status, problem_body(status, code, title, detail, request_id), None)


def _created(row) -> Stored:
    return Stored(201, _cycle_json(row), f"/v1/cycles/{row.id}")


def _busy(machine_id: str, request_id: str | None) -> Stored:
    return _problem(409, "machine_busy", "Machine is busy",
                    f"Machine {machine_id} already has an active cycle", request_id)


def _machine_refusal(machine, body: CycleCreate, request_id: str | None) -> Stored | None:
    """Предметні відмови до бронювання: немає машини, не працює, не той тип."""
    if machine is None:
        return _problem(404, "machine_not_found", "Machine not found",
                        f"Machine {body.machine_id} does not exist", request_id)
    if machine.status == "out_of_service":
        return _problem(409, "machine_out_of_service", "Machine is out of service",
                        f"Machine {body.machine_id} is out of service", request_id)
    if body.program is not None and machine.kind != PROGRAMS[body.program]["kind"]:
        return _problem(409, "program_machine_mismatch", "Program does not match machine",
                        f"Program {body.program} cannot be used with {machine.kind}", request_id)
    return None


INSERT_CYCLE = f"""
    INSERT INTO cycle (user_id, machine_id, program, duration_min, status, version,
                       price_kopecks, program_power_w, created_at, expires_at)
    VALUES (%(user_id)s::bigint, %(machine_id)s, %(program)s, %(duration_min)s, 'held', 1,
            %(price_kopecks)s, %(power_w)s, now(), now() + interval '10 minutes')
    {{conflict}}
    RETURNING {_COLUMNS}
"""

EXPIRE_HELD = """
    UPDATE cycle SET status = 'expired', version = version + 1
    WHERE machine_id = %(machine_id)s AND status = 'held' AND expires_at <= now() AND NOT start_pending
"""


def _insert_params(user_id: str, machine, body: CycleCreate) -> dict:
    name = body.program or DEFAULT_PROGRAM[machine.kind]
    program = PROGRAMS[name]
    return {"user_id": user_id, "machine_id": machine.id, "program": name,
            "duration_min": program["duration_min"], "price_kopecks": program["price_kopecks"],
            "power_w": cycle_power(name, machine.power_w)}


def _book_with_lock(conn: Connection, user_id: str, body: CycleCreate, request_id: str | None) -> Stored:
    """Спосіб 1 (О1.4/О2.1): блокування рядка машини. Другий запит на ту саму машину чекає
    на FOR UPDATE до кінця першої транзакції і вже бачить її цикл."""
    machine = conn.exec_driver_sql(
        "SELECT id, status, kind, power_w FROM machine WHERE id::text = %(machine_id)s FOR UPDATE",
        {"machine_id": body.machine_id},
    ).first()
    refusal = _machine_refusal(machine, body, request_id)
    if refusal:
        return refusal

    conn.exec_driver_sql(EXPIRE_HELD, {"machine_id": machine.id})  # прострочені бронювання
    active = conn.exec_driver_sql(
        "SELECT 1 FROM cycle WHERE machine_id = %(machine_id)s AND status IN ('held', 'running')",
        {"machine_id": machine.id},
    ).first()
    if active is not None:
        return _busy(body.machine_id, request_id)

    row = conn.exec_driver_sql(INSERT_CYCLE.format(conflict=""),
                               _insert_params(user_id, machine, body)).first()
    conn.exec_driver_sql("UPDATE machine SET status = 'reserved' WHERE id = %(id)s", {"id": machine.id})
    return _created(row)


def _book_conditional(conn: Connection, user_id: str, body: CycleCreate, request_id: str | None) -> Stored:
    """Спосіб 2 (Д2.2): атомарний умовний запис без блокування машини. Перевірка «немає
    активного циклу» і вставка - одна інструкція: арбітр - унікальний частковий індекс."""
    machine = conn.exec_driver_sql(
        "SELECT id, status, kind, power_w FROM machine WHERE id::text = %(machine_id)s",
        {"machine_id": body.machine_id},
    ).first()
    refusal = _machine_refusal(machine, body, request_id)
    if refusal:
        return refusal

    conn.exec_driver_sql(EXPIRE_HELD, {"machine_id": machine.id})
    row = conn.exec_driver_sql(
        INSERT_CYCLE.format(conflict="ON CONFLICT (machine_id) WHERE status IN ('held', 'running') DO NOTHING"),
        _insert_params(user_id, machine, body),
    ).first()
    if row is None:
        return _busy(body.machine_id, request_id)
    conn.exec_driver_sql("UPDATE machine SET status = 'reserved' WHERE id = %(id)s", {"id": machine.id})
    return _created(row)


def _reply(result: Stored, replayed: bool = False) -> JSONResponse:
    headers = {}
    if result.location:
        headers["Location"] = result.location
    if result.status < 300:
        headers["ETag"] = _etag(result.body["version"])
    if replayed:
        headers["Idempotent-Replayed"] = "true"
    media = "application/json" if result.status < 400 else PROBLEM_MEDIA_TYPE
    return JSONResponse(result.body, status_code=result.status, headers=headers, media_type=media)


@router.post("", status_code=201, dependencies=[Depends(limit_writes)])
def create_cycle(
    body: CycleCreate,
    request: Request,
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
):
    """О1.4 + О2.1 + О2.2. Бронювання з обов'язковим ключем ідемпотентності."""
    key = idempotency.require_key(idempotency_key)
    request_hash = idempotency.fingerprint(body.model_dump())
    request_id = getattr(request.state, "request_id", None)

    try:
        stored = idempotency.claim(conn, user_id, CREATE_OPERATION, key, request_hash)
        if stored is not None:
            return _reply(stored, replayed=True)  # повтор: та сама відповідь, без другого ефекту

        # Після ключа: повтор уже виконаного бронювання не залежить від прапорця.
        require_available(body.program)

        book = _book_conditional if BOOKING_MODE == "conditional" else _book_with_lock
        try:
            result = book(conn, user_id, body, request_id)
        except IntegrityError as exc:
            # ЛР6: лише порушення унікальності означає «машину зайнято». Інше обмеження (наприклад,
            # NOT NULL після міграції 018) - помилка сервера, і ховати її за 409 не можна.
            if not isinstance(exc.orig, UniqueViolation):
                raise
            # Запасний захист: унікальний індекс uq_machine_active_cycle (О1.2). Транзакцію
            # перервано, тож відмову фіксуємо разом із ключем у новій транзакції.
            conn.rollback()
            stored = idempotency.claim(conn, user_id, CREATE_OPERATION, key, request_hash)
            if stored is not None:
                return _reply(stored, replayed=True)
            result = _busy(body.machine_id, request_id)

        # О4.2: подія бронювання в тій самій транзакції.
        if result.status == 201:
            add_event(
                conn,
                "cycle.held",
                result.body["id"],
                result.body["version"],
                {
                    "cycle_id": result.body["id"],
                    "user_id": str(user_id),
                    "machine_id": result.body["machine_id"],
                    "program": result.body["program"],
                    "duration_min": result.body["duration_min"],
                    "power_w": result.body["power_w"],
                },
            )

        idempotency.save(conn, user_id, CREATE_OPERATION, key, result)
        conn.commit()  # ключ, цикл, стан машини й відповідь фіксуються разом
    except Exception:
        if conn.in_transaction():
            conn.rollback()
        raise

    # О2.3. Керована відмова: зміну вже зафіксовано, відповідь ще не надіслано.
    fault("after_commit_before_response")
    return _reply(result)


@router.get("/{cycle_id}")
def get_cycle(
    cycle_id: Annotated[str, Path(min_length=1, max_length=64)],
    response: Response,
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
    response.headers["ETag"] = _etag(row.version)
    return _cycle_json(row)


# ---------- Д2.4. Умовна зміна програми: PATCH з If-Match ----------

def _etag(version: int) -> str:
    """ETag циклу - його версія (стовпець version), сильний валідатор у лапках."""
    return f'"{version}"'


def _parse_if_match(value: str | None) -> int:
    if value is None:
        raise ProblemError(428, "precondition_required", "Precondition required",
                           "Send If-Match with the current ETag of the cycle")
    tag = value.strip()
    if len(tag) >= 3 and tag[0] == tag[-1] == '"' and tag[1:-1].isdigit():
        return int(tag[1:-1])
    # Слабкий (W/"...") чи довільний тег не може збігтися з поточною версією.
    raise ProblemError(412, "precondition_failed", "Precondition failed",
                       "If-Match does not match the current ETag")


def _owned_cycle(conn: Connection, cycle_id: str, user_id: str):
    return conn.exec_driver_sql(
        f"""SELECT {_COLUMNS} FROM cycle
            WHERE id::text = %(cycle_id)s AND user_id = %(user_id)s::bigint""",
        {"cycle_id": cycle_id, "user_id": user_id},
    ).first()


@router.patch("/{cycle_id}", dependencies=[Depends(limit_writes)])
def change_program(
    cycle_id: Annotated[str, Path(min_length=1, max_length=64)],
    body: CyclePatch,
    response: Response,
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
    if_match: Annotated[str | None, Header(alias="If-Match")] = None,
):
    """Перевірка версії й запис - ОДНА інструкція UPDATE ... WHERE version = <If-Match>.
    Порівняння в коді («прочитати версію, порівняти, записати») повернуло б гонку."""
    require_available(body.program)
    version = _parse_if_match(if_match)
    program = PROGRAMS[body.program]

    row = conn.exec_driver_sql(
        f"""UPDATE cycle AS c
            SET program = %(program)s, duration_min = %(duration_min)s,
                price_kopecks = %(price_kopecks)s, version = c.version + 1,
                program_power_w = LEAST(%(power_w)s::int, m.power_w)  -- NULL ігнорується
            FROM machine AS m
            WHERE c.id::text = %(cycle_id)s AND c.user_id = %(user_id)s::bigint
              AND c.version = %(version)s AND c.status = 'held' AND c.expires_at > now() AND NOT c.start_pending
              AND m.id = c.machine_id AND m.kind = %(kind)s
            RETURNING {_columns("c")}""",
        {"cycle_id": cycle_id, "user_id": user_id, "version": version, "program": body.program,
         "kind": program["kind"], "duration_min": program["duration_min"],
         "price_kopecks": program["price_kopecks"], "power_w": program["power_w"]},
    ).first()

    if row is not None:
        conn.commit()
        response.headers["ETag"] = _etag(row.version)
        return _cycle_json(row)

    # 0 рядків - не успіх. Причину з'ясовуємо читанням лише СВОГО циклу.
    current = _owned_cycle(conn, cycle_id, user_id)
    conn.rollback()
    if current is None:
        raise ProblemError(404, "cycle_not_found", "Cycle not found")
    if current.version != version:
        raise ProblemError(412, "precondition_failed", "Precondition failed",
                           f"Cycle changed: current ETag is {_etag(current.version)}",
                           headers={"ETag": _etag(current.version)})
    if current.start_pending or current.status != "held" or current.expires_at <= datetime.now(timezone.utc):
        raise ProblemError(409, "cycle_not_modifiable", "Cycle cannot be changed",
                           f"Only a held cycle can change its program (status: {current.status})")
    raise ProblemError(409, "program_machine_mismatch", "Program does not match machine",
                       f"Program {body.program} does not fit this machine")


# ---------- Д2.5. Скасування, повторне скасування ----------

@router.post("/{cycle_id}/cancel", dependencies=[Depends(limit_writes)])
def cancel_cycle(
    cycle_id: Annotated[str, Path(min_length=1, max_length=64)],
    response: Response,
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
):
    """held -> cancelled і звільнення машини - в одній транзакції. Машина звільняється лише
    тоді, коли ЦЕЙ запит справді змінив стан (умовний UPDATE повернув рядок). Повторне
    скасування бачить cancelled і повертає зафіксований стан, нічого не звільняючи вдруге."""
    try:
        cancelled = conn.exec_driver_sql(
            f"""UPDATE cycle SET status = 'cancelled', version = version + 1
                WHERE id::text = %(cycle_id)s AND user_id = %(user_id)s::bigint AND status = 'held' AND NOT start_pending
                RETURNING {_COLUMNS}""",
            {"cycle_id": cycle_id, "user_id": user_id},
        ).first()
        if cancelled is not None:
            conn.exec_driver_sql(
                """UPDATE machine SET status = 'available'
                   WHERE id = %(id)s AND status = 'reserved'
                     AND NOT EXISTS (SELECT 1 FROM cycle
                                     WHERE machine_id = %(id)s AND status IN ('held', 'running'))""",
                {"id": cancelled.machine_id},
            )
            conn.commit()
            row = cancelled
        else:
            row = _owned_cycle(conn, cycle_id, user_id)
            conn.rollback()
    except Exception:
        if conn.in_transaction():
            conn.rollback()
        raise

    if row is None:
        raise ProblemError(404, "cycle_not_found", "Cycle not found")
    if row.status != "cancelled":
        raise ProblemError(409, "cycle_not_cancellable", "Cycle cannot be cancelled",
                           f"Only a held cycle can be cancelled (status: {row.status})")
    response.headers["ETag"] = _etag(row.version)
    return _cycle_json(row)
