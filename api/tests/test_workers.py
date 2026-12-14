"""О1.3. Пул обробників без бази: черга, сховище й предметна зміна - замінники в пам'яті.

Запуск із кореня проєкту:  python -m pytest api/tests -q   (потрібні лише Python 3.14 і pytest)
"""

import asyncio
import time

import pytest

from app import timing
from app.workers import Job, WorkerPool


class MemoryStore:
    def __init__(self):
        self.states = {}
        self.stages = {}

    async def mark_processing(self, job_id):
        self.states[job_id] = "processing"

    async def finish(self, job_id, state, reason, stages):
        self.states[job_id] = (state, reason)
        self.stages[job_id] = stages


def job(n: int, power_w: int = 2000) -> Job:
    return Job(id=str(n), cycle_id=str(100 + n), machine_id=str(n), floor_id="1", power_w=power_w)


async def slow_payment(_job):
    await asyncio.sleep(0.2)  # нижня межа повільного виклику картки


async def allow(_job):
    return None


@pytest.fixture(autouse=True)
def clean_timing():
    timing.reset()
    yield
    timing.reset()


async def run_jobs(jobs, *, workers, pay=slow_payment, effect=allow, store=None):
    queue = asyncio.Queue(maxsize=50)
    store = store or MemoryStore()
    pool = WorkerPool(queue, store, effect, size=workers, pay=pay)
    pool.start()
    for j in jobs:
        timing.received(j.id)
        queue.put_nowait(j)
    started = time.perf_counter()
    await asyncio.wait_for(queue.join(), timeout=10)
    elapsed = time.perf_counter() - started
    await pool.stop()
    return store, pool, elapsed


def test_exactly_workers_process_in_parallel():
    busy_max = 0
    pool_ref = {}

    async def pay(_job):
        nonlocal busy_max
        busy_max = max(busy_max, pool_ref["pool"].busy)
        await asyncio.sleep(0.2)

    async def main():
        queue = asyncio.Queue(maxsize=50)
        pool = WorkerPool(queue, MemoryStore(), allow, size=4, pay=pay)
        pool_ref["pool"] = pool
        pool.start()
        assert pool.running == 4
        for n in range(8):
            timing.received(str(n))
            queue.put_nowait(job(n))
        started = time.perf_counter()
        await queue.join()
        elapsed = time.perf_counter() - started
        await pool.stop()
        return elapsed

    elapsed = asyncio.run(main())
    assert busy_max == 4  # одночасно не більше WORKERS
    assert 0.35 < elapsed < 0.7  # 8 запитів по 0,2 с на 4 обробниках - дві «хвилі», а не 1,6 с


def test_every_job_gets_final_state():
    async def effect(j):
        return "floor 1 power limit exceeded" if j.power_w > 2000 else None

    async def pay(j):
        await asyncio.sleep(0.01)
        if j.machine_id == "3":
            raise RuntimeError("payment service is down")

    jobs = [job(1), job(2, power_w=3000), job(3)]
    store, pool, _ = asyncio.run(run_jobs(jobs, workers=2, pay=pay, effect=effect))
    assert store.states["1"] == ("done", None)
    assert store.states["2"] == ("rejected", "floor 1 power limit exceeded")
    assert store.states["3"][0] == "failed" and "payment service is down" in store.states["3"][1]
    assert pool.finished == {"done": 1, "rejected": 1, "failed": 1}
    assert pool.busy == 0


def test_slow_payment_does_not_block_event_loop():
    """Поки обробники «оплачують», цикл подій вільний: імітуємо приймання запитів - тік кожні 10 мс."""

    async def main():
        queue = asyncio.Queue(maxsize=50)
        pool = WorkerPool(queue, MemoryStore(), allow, size=4, pay=slow_payment)
        pool.start()
        for n in range(4):
            timing.received(str(n))
            queue.put_nowait(job(n))
        lags = []
        for _ in range(15):  # 150 мс - усі 4 обробники в цей час чекають на оплату
            before = time.perf_counter()
            await asyncio.sleep(0.01)
            lags.append(time.perf_counter() - before - 0.01)
        await queue.join()
        await pool.stop()
        return max(lags)

    assert asyncio.run(main()) < 0.05


def test_stages_are_recorded_and_ordered():
    store, _, _ = asyncio.run(run_jobs([job(n) for n in range(6)], workers=2))
    for n in range(6):
        s = store.stages[str(n)]
        assert s["processing_ms"] >= 190  # оплата щонайменше 200 мс
        assert s["queue_wait_ms"] >= 0
        assert s["service_ms"] == pytest.approx(s["queue_wait_ms"] + s["processing_ms"], abs=0.3)
        assert s["delivery_wait_ms"] is None  # результат ще ніхто не читав
    # 6 запитів на 2 обробниках: останні чекали в черзі дві «хвилі» по ~200 мс
    assert max(store.stages[str(n)]["queue_wait_ms"] for n in range(6)) >= 350
    assert timing.order_errors == 0
