
"""DPC O1.4: конкурентний доступ до спільного ресурсу."""

import asyncio
import os

import psycopg
import pytest
from contextlib import asynccontextmanager
from psycopg import sql
from psycopg.rows import dict_row

from app import config, db, timing
from app.resource import start_cycle, release_cycle
from app.workers import Job, WorkerPool


TEST_DB = os.getenv("TEST_DATABASE_URL")


@pytest.fixture
def resource_db(monkeypatch):
    if not TEST_DB:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL tests")

    import os

    schema = f"resource_test_{os.getpid()}"

    with psycopg.connect(TEST_DB, autocommit=True) as conn:
        conn.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(
                sql.Identifier(schema)
            )
        )
        conn.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
        )
        conn.execute(
            sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
        )

        conn.execute("""
            CREATE TABLE floor_power (
                floor_id bigint PRIMARY KEY,
                limit_w integer NOT NULL,
                used_w integer NOT NULL DEFAULT 0
            )
        """)

        conn.execute("""
            CREATE TABLE machine_allocation (
                allocation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                machine_id bigint NOT NULL,
                cycle_id text NOT NULL UNIQUE,
                floor_id bigint NOT NULL REFERENCES floor_power(floor_id),
                power_w integer NOT NULL,
                allocated_at timestamptz NOT NULL DEFAULT now(),
                released_at timestamptz
            )
        """)

        conn.execute("""
            INSERT INTO floor_power (floor_id, limit_w)
            VALUES (1, 10000), (2, 4000)
        """)

    @asynccontextmanager
    async def test_connection():
        conn = await psycopg.AsyncConnection.connect(
            TEST_DB,
            options=f"-csearch_path={schema}",
            row_factory=dict_row,
        )
        try:
            yield conn
        finally:
            await conn.close()

    monkeypatch.setattr(db, "connection", test_connection)

    yield schema

    with psycopg.connect(TEST_DB, autocommit=True) as conn:
        conn.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(
                sql.Identifier(schema)
            )
        )


def reset_data(schema):
    with psycopg.connect(
        TEST_DB,
        options=f"-csearch_path={schema}",
        autocommit=True,
    ) as conn:
        conn.execute("TRUNCATE machine_allocation RESTART IDENTITY")
        conn.execute("UPDATE floor_power SET used_w = 0")


def snapshot(schema, floor_id, machine_id=None):
    with psycopg.connect(
        TEST_DB,
        options=f"-csearch_path={schema}",
        row_factory=dict_row,
    ) as conn:
        floor = conn.execute(
            "SELECT used_w, limit_w FROM floor_power WHERE floor_id = %s",
            (floor_id,),
        ).fetchone()

        query = """
            SELECT count(*) AS total
            FROM machine_allocation
            WHERE floor_id = %s AND released_at IS NULL
        """
        params = (floor_id,)

        if machine_id is not None:
            query += " AND machine_id = %s"
            params += (machine_id,)

        allocations = conn.execute(query, params).fetchone()

        return floor, allocations["total"]


def make_job(n, machine_id, floor_id, power_w):
    return Job(
        id=str(n),
        cycle_id=f"cycle-{n}",
        machine_id=str(machine_id),
        floor_id=str(floor_id),
        power_w=power_w,
    )


def run_jobs(jobs):
    async def main():
        return await asyncio.gather(
            *(start_cycle(job) for job in jobs)
        )

    return asyncio.run(main())


def test_unprotected_allows_double_booking(resource_db, monkeypatch):
    """Без блокування одна машина може отримати два активні цикли."""
    reset_data(resource_db)
    monkeypatch.setattr(config, "RESOURCE_MODE", "unprotected")

    results = run_jobs([
        make_job(1, 1, 1, 2000),
        make_job(2, 1, 1, 2000),
    ])

    assert results == [None, None]

    floor, count = snapshot(resource_db, 1, machine_id=1)

    assert count == 2
    assert floor["used_w"] == 4000


def test_unprotected_exceeds_floor_power(resource_db, monkeypatch):
    """Без блокування два запити можуть перевищити ліміт поверху."""
    reset_data(resource_db)
    monkeypatch.setattr(config, "RESOURCE_MODE", "unprotected")

    results = run_jobs([
        make_job(3, 3, 2, 3000),
        make_job(4, 4, 2, 3000),
    ])

    assert results == [None, None]

    floor, count = snapshot(resource_db, 2)

    assert count == 2
    assert floor["used_w"] == 6000
    assert floor["used_w"] > floor["limit_w"]


def test_locked_prevents_double_booking(resource_db, monkeypatch):
    """З блокуванням одна машина отримує лише один активний цикл."""
    reset_data(resource_db)
    monkeypatch.setattr(config, "RESOURCE_MODE", "locked")

    results = run_jobs([
        make_job(5, 1, 1, 2000),
        make_job(6, 1, 1, 2000),
    ])

    assert sum(result is None for result in results) == 1
    assert sum(result is not None for result in results) == 1

    floor, count = snapshot(resource_db, 1, machine_id=1)

    assert count == 1
    assert floor["used_w"] == 2000


def test_locked_preserves_floor_power_limit(resource_db, monkeypatch):
    """З блокуванням сумарна потужність не перевищує ліміт."""
    reset_data(resource_db)
    monkeypatch.setattr(config, "RESOURCE_MODE", "locked")

    results = run_jobs([
        make_job(7, 3, 2, 3000),
        make_job(8, 4, 2, 3000),
    ])

    assert sum(result is None for result in results) == 1
    assert sum(result is not None for result in results) == 1

    floor, count = snapshot(resource_db, 2)

    assert count == 1
    assert floor["used_w"] == 3000
    assert floor["used_w"] <= floor["limit_w"]


def test_slow_payment_finishes_before_resource_effect():
    """Повільна оплата завершується до входу в предметну операцію."""

    events = []

    class Store:
        async def mark_processing(self, job_id):
            events.append("processing")

        async def finish(self, job_id, state, reason, stages):
            events.append("finished")

    async def payment(job):
        events.append("payment_started")
        await asyncio.sleep(0.02)
        events.append("payment_finished")

    async def effect(job):
        events.append("resource_critical_section")
        return None

    async def main():
        timing.reset()

        job = make_job(9, 9, 1, 2000)
        timing.received(job.id)

        pool = WorkerPool(
            asyncio.Queue(),
            Store(),
            effect,
            size=1,
            pay=payment,
        )

        await pool._handle(1, job)

    asyncio.run(main())

    assert events.index("payment_finished") < events.index(
        "resource_critical_section"
    )

def test_release_frees_power_and_is_idempotent(resource_db, monkeypatch):
    """Потужність звільняється лише один раз."""
    reset_data(resource_db)
    monkeypatch.setattr(config, "RESOURCE_MODE", "locked")

    results = run_jobs([
        make_job(10, 10, 1, 2000),
    ])
    assert results == [None]

    floor, count = snapshot(resource_db, 1, machine_id=10)
    assert floor["used_w"] == 2000
    assert count == 1

    first = asyncio.run(release_cycle("cycle-10"))
    assert first is True

    floor, count = snapshot(resource_db, 1, machine_id=10)
    assert floor["used_w"] == 0
    assert count == 0

    second = asyncio.run(release_cycle("cycle-10"))
    assert second is False

    floor, count = snapshot(resource_db, 1, machine_id=10)
    assert floor["used_w"] == 0
    assert count == 0


def test_release_unknown_cycle(resource_db, monkeypatch):
    """Невідомий цикл не змінює потужність."""
    reset_data(resource_db)
    monkeypatch.setattr(config, "RESOURCE_MODE", "locked")

    result = asyncio.run(release_cycle("unknown-cycle"))

    assert result is None

    floor, count = snapshot(resource_db, 1)
    assert floor["used_w"] == 0
    assert count == 0
