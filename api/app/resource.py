
"""O1.4: синхронізований доступ до потужності поверху та зайнятості машин."""

import asyncio

from contextlib import nullcontext
from .jsonlog import log

from . import config, db
from .workers import Job


# Лише для відтворення race condition у режимі unprotected.
_UNPROTECTED_RACE_WINDOW_S = 0.05


async def start_cycle(job: Job, *, connection=None) -> str | None:
    """
    None — ресурс успішно виділено.
    Рядок — причина відхилення запиту.

    У режимі locked перевірка та зміна ресурсу виконуються
    в одній транзакції з блокуванням машини та поверху.
    """

    mode = config.RESOURCE_MODE

    if mode not in {"locked", "unprotected"}:
        raise ValueError(f"Unknown RESOURCE_MODE: {mode}")

    async with (db.connection() if connection is None else nullcontext(connection)) as conn:
        async with conn.transaction():

            if mode == "locked":
                # Блокування конкретної машини.
                # Не дозволяє двом запитам одночасно запустити одну машину.
                await conn.execute(
                    """
                    SELECT pg_advisory_xact_lock(
                        hashtextextended(%s, 0)
                    )
                    """,
                    (f"dpc:machine:{job.machine_id}",),
                )

            # У захищеному режимі блокуємо рядок поверху.
            # Це серіалізує виділення потужності на одному поверсі.
            floor_lock = " FOR UPDATE" if mode == "locked" else ""

            floor = await (
                await conn.execute(
                    f"""
                    SELECT limit_w, used_w
                    FROM floor_power
                    WHERE floor_id = %s
                    {floor_lock}
                    """,
                    (int(job.floor_id),),
                )
            ).fetchone()

            if floor is None:
                return f"floor {job.floor_id} not found"

            # Перевіряємо, чи машина вже має активний цикл.
            active = await (
                await conn.execute(
                    """
                    SELECT cycle_id
                    FROM machine_allocation
                    WHERE machine_id = %s
                      AND released_at IS NULL
                    LIMIT 1
                    """,
                    (int(job.machine_id),),
                )
            ).fetchone()

            if active is not None:
                return f"machine {job.machine_id} is already active"

            # Перевіряємо доступну потужність.
            if floor["used_w"] + job.power_w > floor["limit_w"]:
                return f"floor {job.floor_id} power limit exceeded"

            if mode == "unprotected":
                # Даємо паралельним запитам час прочитати однакові дані.
                # Це дозволяє відтворити порушення інваріантів.
                await asyncio.sleep(_UNPROTECTED_RACE_WINDOW_S)

            # Виділяємо потужність.
            await conn.execute(
                """
                UPDATE floor_power
                SET used_w = used_w + %s
                WHERE floor_id = %s
                """,
                (job.power_w, int(job.floor_id)),
            )

            # Фіксуємо активне використання машини.
            await conn.execute(
                """
                INSERT INTO machine_allocation
                    (machine_id, cycle_id, floor_id, power_w)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    int(job.machine_id),
                    job.cycle_id,
                    int(job.floor_id),
                    job.power_w,
                ),
            )

    return None

async def accept_effect(job: Job) -> str | None:
    """О3.3. Атомарне приймання ефекту за ключем cycle_id."""

    async with db.connection() as conn:
        async with conn.transaction():

            # Блокування запиту захищає від одночасного повтору ефекту.
            request = await (
                await conn.execute(
                    """
                    SELECT state FROM cycle_start
                    WHERE id = %s AND cycle_id = %s
                      AND machine_id = %s AND floor_id = %s
                      AND power_w = %s
                    FOR UPDATE
                    """,
                    (
                        int(job.id),
                        job.cycle_id,
                        int(job.machine_id),
                        int(job.floor_id),
                        job.power_w,
                    ),
                )
            ).fetchone()

            if request is None:
                raise RuntimeError("Unknown or mismatched cycle start")

            # Перевіряємо, чи ефект уже був прийнятий.
            saved = await (
                await conn.execute(
                    """
                    SELECT job_id, decision, reason
                    FROM cycle_start_effect
                    WHERE cycle_id = %s
                    """,
                    (job.cycle_id,),
                )
            ).fetchone()

            if saved is not None:
                if saved["job_id"] != int(job.id):
                    raise RuntimeError("Effect belongs to another request")

                log(
                    "effect.replayed",
                    cycle_id=job.cycle_id,
                    decision=saved["decision"],
                )

                return saved["reason"]

            if request["state"] != "processing":
                raise RuntimeError("Cycle start is not processing")

            # Виділення потужності в поточній транзакції.
            reason = await start_cycle(job, connection=conn)
            decision = "done" if reason is None else "rejected"

            # Збереження рішення в тій самій транзакції.
            await conn.execute(
                """
                INSERT INTO cycle_start_effect
                    (cycle_id, job_id, decision, reason)
                VALUES (%s, %s, %s, %s)
                """,
                (job.cycle_id, int(job.id), decision, reason),
            )

            return reason

async def release_cycle(cycle_id: str) -> bool | None:
    """
    True — потужність звільнено.
    False — потужність уже була звільнена.
    None — цикл не знайдено.
    """

    mode = config.RESOURCE_MODE

    if mode not in {"locked", "unprotected"}:
        raise ValueError(f"Unknown RESOURCE_MODE: {mode}")

    async with db.connection() as conn:
        async with conn.transaction():

            allocation = await (
                await conn.execute(
                    """
                    SELECT machine_id, floor_id, power_w, released_at
                    FROM machine_allocation
                    WHERE cycle_id = %s
                    """,
                    (cycle_id,),
                )
            ).fetchone()

            if allocation is None:
                return None

            if allocation["released_at"] is not None:
                return False

            if mode == "locked":
                await conn.execute(
                    """
                    SELECT pg_advisory_xact_lock(
                        hashtextextended(%s, 0)
                    )
                    """,
                    (f"dpc:machine:{allocation['machine_id']}",),
                )

            allocation = await (
                await conn.execute(
                    """
                    SELECT floor_id, power_w, released_at
                    FROM machine_allocation
                    WHERE cycle_id = %s
                    FOR UPDATE
                    """,
                    (cycle_id,),
                )
            ).fetchone()

            if allocation["released_at"] is not None:
                return False

            cur = await conn.execute(
                """
                UPDATE machine_allocation
                SET released_at = now()
                WHERE cycle_id = %s
                  AND released_at IS NULL
                """,
                (cycle_id,),
            )

            if cur.rowcount == 0:
                return False

            cur = await conn.execute(
                """
                UPDATE floor_power
                SET used_w = used_w - %s
                WHERE floor_id = %s
                  AND used_w >= %s
                """,
                (
                    allocation["power_w"],
                    allocation["floor_id"],
                    allocation["power_w"],
                ),
            )

            if cur.rowcount != 1:
                raise RuntimeError("Floor power accounting mismatch")

    return True