"""О3.3. Перевірка повторного приймання ефекту."""

import asyncio
import sys

from app import db, resource
from app.workers import Job


async def snapshot(cycle_id, floor_id):
    async with db.connection() as conn:
        return await (
            await conn.execute(
                """
                SELECT used_w, limit_w,
                    (SELECT count(*) FROM cycle_start_effect
                     WHERE cycle_id = %s) AS effects,
                    (SELECT count(*) FROM machine_allocation
                     WHERE cycle_id = %s) AS allocations
                FROM floor_power
                WHERE floor_id = %s
                """,
                (cycle_id, cycle_id, int(floor_id)),
            )
        ).fetchone()


async def main(cycle_id):
    await db.open_pool()

    try:
        async with db.connection() as conn:
            row = await (
                await conn.execute(
                    """
                    SELECT id, cycle_id, machine_id, floor_id,
                           power_w, state, reason
                    FROM cycle_start
                    WHERE cycle_id = %s
                    """,
                    (cycle_id,),
                )
            ).fetchone()

        assert row is not None
        assert row["state"] in {"done", "rejected"}

        job = Job(
            id=str(row["id"]),
            cycle_id=row["cycle_id"],
            machine_id=str(row["machine_id"]),
            floor_id=str(row["floor_id"]),
            power_w=row["power_w"],
        )

        before = await snapshot(cycle_id, job.floor_id)

        # Одночасна повторна доставка того самого ефекту.
        results = await asyncio.gather(
            resource.accept_effect(job),
            resource.accept_effect(job),
        )

        after = await snapshot(cycle_id, job.floor_id)

        assert results == [row["reason"], row["reason"]]
        assert before == after
        assert after["effects"] == 1
        assert after["allocations"] == (1 if row["state"] == "done" else 0)
        assert after["used_w"] <= after["limit_w"]

        print("Before:", before)
        print("After: ", after)
        print("O3.3: PASSED")

    finally:
        await db.close_pool()


asyncio.run(main(sys.argv[1]))