"""О1.1. Приймання запитів на запуск циклу та керування їхніми станами.

Обмежена черга й відмова 429 (О1.2) - у модулі admission.py; маршрут лише бронює місце
до запису в базу й кладе запит на це місце після запису. Інтерфейс для пулу О1.3:
`queue` (asyncio.Queue із Job) і `STORE` (запис станів у таблицю cycle_start).

Переходи станів: queued -> processing -> done | rejected | failed.

Маршрути картки C27:
  POST /v1/cycle-starts        прийняти запит у чергу -> 202, повна черга -> 429 + Retry-After
  GET  /v1/cycle-starts/{id}   стан запиту (перша видача кінцевого стану - позначка О1.5)
  GET  /v1/floor-power/{id}    стан ресурсу - потужність поверху
"""

import asyncio
from datetime import UTC
from typing import Annotated
from contextlib import nullcontext

import psycopg
from fastapi import APIRouter, Depends, Header, Path
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from . import auth, db, resource, timing
from .admission import Admission, QueueFull
from .problems import Problem
from .workers import Job

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)], tags=["cycle-starts"])

# О1.2: обмежена черга місткості QUEUE_CAPACITY і відмова 429 (див. admission.py).
ADMISSION: Admission[Job] = Admission()
queue: asyncio.Queue[Job] = ADMISSION.queue

FINAL = {"done", "rejected", "failed"}
Id = Annotated[str, Path(pattern=r"^[1-9][0-9]{0,17}$")]
CycleKey = Annotated[str, Path(pattern=r"^[A-Za-z0-9-]{1,64}$")]

class CycleStartIn(BaseModel):
    """Запит від Web: цикл уже заброньовано й оплата ініційована, потрібен дозвіл на потужність."""

    model_config = ConfigDict(extra="forbid")

    # Ключ ідемпотентності: id циклу з Web ("42") або будь-який інший рядок, наприклад UUID.
    cycle_id: str = Field(pattern=r"^[A-Za-z0-9-]{1,64}$")
    machine_id: str = Field(pattern=r"^[1-9][0-9]{0,17}$")
    floor_id: str = Field(pattern=r"^[1-9][0-9]{0,17}$")
    power_w: int = Field(gt=0, le=100_000)


class DbStore:
    """Запис станів у таблицю cycle_start для пулу обробників (О1.3)."""

    async def mark_processing(self, job_id: str) -> None:
        async with db.connection() as conn:
            await conn.execute(
                "UPDATE cycle_start SET state = 'processing', started_at = now() WHERE id = %s AND state = 'queued'",
                (int(job_id),),
            )

    async def finish(self, job_id: str, state: str, reason: str | None, stages: dict,
    ) -> None:
        if state not in FINAL:
            raise ValueError(f"Invalid final state: {state}")

        async with db.connection() as conn:
            await conn.execute(
                " UPDATE cycle_start SET state = %s, reason = %s, finished_at = now(), queue_wait_ms = %s, processing_ms = %s WHERE id = %s AND state = 'processing'",
                (state, reason, stages.get("queue_wait_ms"), stages.get("processing_ms"), int(job_id),),
            )


STORE = DbStore()


def _state(row: dict) -> dict:
    return {
        "id": str(row["id"]),
        "cycle_id": str(row["cycle_id"]),
        "machine_id": str(row["machine_id"]),
        "floor_id": str(row["floor_id"]),
        "power_w": row["power_w"],
        "state": row["state"],
        "reason": row["reason"],
        "received_at": _iso(row["received_at"]),
        "finished_at": _iso(row["finished_at"]),
        "timing": {
            "queue_wait_ms": _num(row["queue_wait_ms"]),
            "processing_ms": _num(row["processing_ms"]),
            "delivery_wait_ms": _num(row["delivery_wait_ms"]),
        },
    }


def _iso(value) -> str | None:
    """Час у JSON - RFC 3339 в UTC із «Z», як у контракті Web."""
    return None if value is None else value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _num(value) -> float | None:
    return None if value is None else float(value)


@router.post("/cycle-starts", status_code=202)
async def create_cycle_start(
        body: CycleStartIn,
        idempotency_key: Annotated[
            str | None, Header(alias="Idempotency-Key")
        ] = None,
) -> JSONResponse:
    if idempotency_key is not None:
        return await _create_with_key(body, idempotency_key)

    arrived = timing.now()  # О1.5: момент надходження - до бази й черги
    # О1.2: перевірка місця й бронювання - одна дія; немає місця - 429 без звернення до бази.
    try:
        ADMISSION.reserve()
    except QueueFull:
        raise ADMISSION.too_many() from None

    try:
        row = await _insert(body)
    except BaseException:
        ADMISSION.release()  # запис не відбувся (помилка бази, 404): місце повертаємо
        raise
    if row is None:  # повторний запит того самого циклу: нового запиту в черзі не буде
        ADMISSION.release()
        async with db.connection() as conn:
            row = await (await conn.execute("SELECT * FROM cycle_start WHERE cycle_id = %s",
                                            (body.cycle_id,))).fetchone()
        return JSONResponse(jsonable_encoder(_state(row)), status_code=200, headers={"Location": f"/v1/cycle-starts/{row['id']}"})

    job = Job(str(row["id"]), body.cycle_id, body.machine_id, body.floor_id, body.power_w)
    timing.received(job.id, at=arrived)
    ADMISSION.commit(job)  # місце заброньоване вище, тому запит гарантовано вміщується

    return JSONResponse(jsonable_encoder(_state(row)), status_code=202, headers={"Location": f"/v1/cycle-starts/{job.id}"})


async def _insert(
    body: CycleStartIn, *, connection=None
) -> dict | None:
    """Рядок запиту в cycle_start; None - такий cycle_id уже приймали раніше."""
    async with (
            db.connection() if connection is None
            else nullcontext(connection)
    ) as conn:
        try:
            row = await (await conn.execute(
                """INSERT INTO cycle_start (cycle_id, machine_id, floor_id, power_w)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (cycle_id) DO NOTHING
                   RETURNING *""",
                (body.cycle_id, int(body.machine_id), int(body.floor_id), body.power_w),
            )).fetchone()
        except psycopg.errors.ForeignKeyViolation:
            raise Problem(404, "floor-not-found", "Floor not found", f"Floor {body.floor_id} is unknown") from None
    return row

def _check_same_body(row: dict, body: CycleStartIn) -> None:
    """Перевірка відповідності повторного запиту."""

    if (
        str(row["cycle_id"]) != body.cycle_id
        or str(row["machine_id"]) != body.machine_id
        or str(row["floor_id"]) != body.floor_id
        or row["power_w"] != body.power_w
    ):
        raise Problem(
            409,
            "idempotency-conflict",
            "Idempotency conflict",
            "The key was already used with a different request body",
        )


async def _create_with_key(
    body: CycleStartIn,
    key: str,
) -> JSONResponse:
    """Д3.3. Ідемпотентне приймання HTTP-запитів."""

    if not key.strip() or len(key) > 255:
        raise Problem(
            400,
            "invalid-idempotency-key",
            "Invalid Idempotency-Key",
        )

    arrived = timing.now()
    reserved = False
    created = False

    try:
        async with db.connection() as conn:
            async with conn.transaction():

                # Серіалізація запитів з однаковим ключем.
                await conn.execute(
                    """
                    SELECT pg_advisory_xact_lock(
                        hashtextextended(%s, 0)
                    )
                    """,
                    (f"dpc:http:{key}",),
                )

                # Перевіряємо, чи ключ уже використовувався.
                row = await (
                    await conn.execute(
                        """
                        SELECT cs.*
                        FROM cycle_start_idempotency AS ik
                        JOIN cycle_start AS cs
                            ON cs.id = ik.job_id
                        WHERE ik.idempotency_key = %s
                        """,
                        (key,),
                    )
                ).fetchone()

                if row is not None:
                    _check_same_body(row, body)

                else:
                    # Перевіряємо наявний запит за cycle_id.
                    row = await (
                        await conn.execute(
                            """
                            SELECT * FROM cycle_start
                            WHERE cycle_id = %s
                            """,
                            (body.cycle_id,),
                        )
                    ).fetchone()

                    if row is None:
                        # Місце потрібне лише новому запиту.
                        try:
                            ADMISSION.reserve()
                        except QueueFull:
                            raise ADMISSION.too_many() from None

                        reserved = True

                        row = await _insert(
                            body, connection=conn
                        )

                        created = row is not None

                        if row is None:
                            row = await (
                                await conn.execute(
                                    """
                                    SELECT * FROM cycle_start
                                    WHERE cycle_id = %s
                                    """,
                                    (body.cycle_id,),
                                )
                            ).fetchone()

                    _check_same_body(row, body)

                    # Зберігаємо ключ у тій самій транзакції.
                    await conn.execute(
                        """
                        INSERT INTO cycle_start_idempotency
                            (idempotency_key, job_id)
                        VALUES (%s, %s)
                        """,
                        (key, row["id"]),
                    )

        # Додаємо до черги після фіксації транзакції.
        if created:
            job = Job(
                str(row["id"]),
                body.cycle_id,
                body.machine_id,
                body.floor_id,
                body.power_w,
            )

            timing.received(job.id, at=arrived)
            ADMISSION.commit(job)
            reserved = False

        return JSONResponse(
            jsonable_encoder(_state(row)),
            status_code=202 if created else 200,
            headers={
                "Location": f"/v1/cycle-starts/{row['id']}"
            },
        )

    finally:
        if reserved:
            ADMISSION.release()


@router.get("/cycle-starts/{start_id}")
async def get_cycle_start(start_id: Id) -> dict:
    async with db.connection() as conn:
        row = await (await conn.execute("SELECT * FROM cycle_start WHERE id = %s", (int(start_id),))).fetchone()
        if row is None:
            raise Problem(404, "cycle-start-not-found", "Cycle start not found")
        # О1.5: перша видача кінцевого результату. Позначку ставить лише GET, що повертає
        # кінцевий стан; повторні GET її не змінюють (delivered_at IS NULL).
        # Якщо позначок у пам'яті немає (api перезапускали), ставимо лише календарний час.
        if row["state"] in FINAL and row["delivered_at"] is None:
            known = timing.known(start_id)
            first = timing.delivered(start_id)
            if first or not known:
                wait = timing.stages(start_id)["delivery_wait_ms"] if first else None
                row = await (await conn.execute(
                    """UPDATE cycle_start SET delivered_at = now(), delivery_wait_ms = %s
                       WHERE id = %s AND delivered_at IS NULL
                       RETURNING *""",
                    (wait, int(start_id)),
                )).fetchone() or row
    return _state(row)


@router.get("/floor-power/{floor_id}")
async def get_floor_power(floor_id: Id) -> dict:
    async with db.connection() as conn:
        row = await (await conn.execute("SELECT * FROM floor_power WHERE floor_id = %s", (int(floor_id),))).fetchone()
    if row is None:
        raise Problem(404, "floor-not-found", "Floor not found")
    return {
        "floor_id": str(row["floor_id"]),
        "limit_w": row["limit_w"],
        "used_w": row["used_w"],
        "free_w": row["limit_w"] - row["used_w"],
        "invariant_ok": row["used_w"] <= row["limit_w"],
    }
@router.post("/cycle-starts/{cycle_id}/release")
async def release_cycle_power(cycle_id: CycleKey) -> dict:

    released = await resource.release_cycle(cycle_id)

    if released is None:
        raise Problem(
            404,
            "allocation-not-found",
            "Allocation not found",
            f"Cycle {cycle_id} not found",
        )

    return {
        "cycle_id": cycle_id,
        "released": released,
    }