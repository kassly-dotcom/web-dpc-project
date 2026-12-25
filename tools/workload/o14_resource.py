"""О1.4. Дослід: конкурентний доступ до машини й потужності поверху без синхронізації і з нею.

Виконується всередині контейнера api (там код app і DATABASE_URL), результат - JSON у stdout:

    mkdir -p results/o14-resource
    docker compose exec -T api python - < tools/workload/o14_resource.py > results/o14-resource/summary.json

Для кожного режиму (`unprotected`, `locked`) і кожного сценарію виконується ROUNDS раундів,
у раунді N запитів одночасно викликають `start_cycle()`:

- machine: N запитів на одну машину (потужності вдосталь) - інваріант «не більше одного
  активного циклу на машину»;
- floor: N запитів на різні машини по POWER_W на поверх із лімітом LIMIT_W - інваріант
  `used_w <= limit_w`.

Використовується окремий тестовий поверх TEST_FLOOR, який перед кожним раундом очищується,
а після досліду видаляється; робочі дані не змінюються.
"""

import asyncio
import json
import statistics
import time

from app import config, db
from app.resource import start_cycle
from app.workers import Job

TEST_FLOOR = 90
ROUNDS = 20
N = 10
POWER_W = 1000
LIMIT_W = 4000  # вміщує 4 запити з 10
MACHINE_BASE = 9_000_000_000


async def reset(limit_w):
    async with db.connection() as conn:
        await conn.execute("DELETE FROM machine_allocation WHERE floor_id = %s", (TEST_FLOOR,))
        await conn.execute(
            "INSERT INTO floor_power (floor_id, limit_w, used_w) VALUES (%s, %s, 0) "
            "ON CONFLICT (floor_id) DO UPDATE SET limit_w = EXCLUDED.limit_w, used_w = 0",
            (TEST_FLOOR, limit_w))


async def state(machine_id=None):
    async with db.connection() as conn:
        floor = await (await conn.execute(
            "SELECT used_w, limit_w FROM floor_power WHERE floor_id = %s", (TEST_FLOOR,))).fetchone()
        active = await (await conn.execute(
            "SELECT count(*) AS n FROM machine_allocation WHERE floor_id = %s AND released_at IS NULL"
            + (" AND machine_id = %s" if machine_id else ""),
            (TEST_FLOOR, machine_id) if machine_id else (TEST_FLOOR,))).fetchone()
    return floor["used_w"], floor["limit_w"], active["n"]


async def one_round(mode, scenario, number):
    config.RESOURCE_MODE = mode
    same_machine = MACHINE_BASE + number * 100
    await reset(10**9 if scenario == "machine" else LIMIT_W)
    jobs = [Job(id=str(i), cycle_id=f"o14-{mode}-{scenario}-{number}-{i}",
                machine_id=str(same_machine if scenario == "machine" else same_machine + i),
                floor_id=str(TEST_FLOOR), power_w=POWER_W) for i in range(N)]
    started = time.perf_counter()
    reasons = await asyncio.gather(*(start_cycle(job) for job in jobs))
    elapsed_ms = (time.perf_counter() - started) * 1000
    used_w, limit_w, active = await state(same_machine if scenario == "machine" else None)
    granted = sum(reason is None for reason in reasons)
    violated = active > 1 if scenario == "machine" else used_w > limit_w
    return {"granted": granted, "used_w": used_w, "limit_w": limit_w, "active": active,
            "violated": violated, "ms": round(elapsed_ms, 1)}


def aggregate(rounds, scenario):
    times = sorted(r["ms"] for r in rounds)
    out = {
        "rounds": len(rounds),
        "rounds_violated": sum(r["violated"] for r in rounds),
        "granted_min": min(r["granted"] for r in rounds),
        "granted_max": max(r["granted"] for r in rounds),
        "time_ms_median": round(statistics.median(times), 1),
        "time_ms_max": times[-1],
    }
    if scenario == "machine":
        out["active_per_machine_max"] = max(r["active"] for r in rounds)
    else:
        out["used_w_max"] = max(r["used_w"] for r in rounds)
        out["limit_w"] = LIMIT_W
    return out


async def main():
    await db.open_pool(size=N + 4)
    try:
        result = {"conditions": {"rounds": ROUNDS, "concurrent_requests": N, "power_w": POWER_W,
                                 "floor_limit_w": LIMIT_W, "test_floor": TEST_FLOOR}}
        for mode in ("unprotected", "locked"):
            result[mode] = {}
            for scenario in ("machine", "floor"):
                rounds = [await one_round(mode, scenario, number) for number in range(ROUNDS)]
                result[mode][scenario] = aggregate(rounds, scenario)
        checks = {
            "unprotected_machine_violated": result["unprotected"]["machine"]["rounds_violated"] > 0,
            "unprotected_floor_violated": result["unprotected"]["floor"]["rounds_violated"] > 0,
            "locked_machine_kept": result["locked"]["machine"]["rounds_violated"] == 0
            and result["locked"]["machine"]["granted_max"] == 1,
            "locked_floor_kept": result["locked"]["floor"]["rounds_violated"] == 0
            and result["locked"]["floor"]["granted_max"] == LIMIT_W // POWER_W,
        }
        result["checks"] = checks
        result["ok"] = all(checks.values())
        print(json.dumps(result, ensure_ascii=False, indent=2))
    finally:
        async with db.connection() as conn:
            await conn.execute("DELETE FROM machine_allocation WHERE floor_id = %s", (TEST_FLOOR,))
            await conn.execute("DELETE FROM floor_power WHERE floor_id = %s", (TEST_FLOOR,))
        await db.close_pool()


asyncio.run(main())
