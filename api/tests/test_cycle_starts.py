"""DPC О1.1: API, стани запитів та переходи між станами."""

import asyncio
from contextlib import asynccontextmanager

import pytest
from fastapi.testclient import TestClient

from app import config, cycle_starts, db, timing
from app.workers import Job, WorkerPool
from app.admission import Admission
from app.main import app


@pytest.fixture(autouse=True)
def reset_timing():
    timing.reset()
    yield
    timing.reset()


@pytest.fixture
def api(monkeypatch):
    """Для кожного тесту використовується нова черга без запуску фонових обробників."""
    admission = Admission(capacity=10, retry_after_s=1)
    monkeypatch.setattr(cycle_starts, "ADMISSION", admission)
    client = TestClient(app)
    client.headers["Authorization"] = f"Bearer {config.API_TOKEN}"
    return client, admission


def start_row():
    return {
        "id": 1,
        "cycle_id": 1001,
        "machine_id": 1,
        "floor_id": 3,
        "power_w": 2000,
        "state": "queued",
        "reason": None,
        "received_at": None,
        "finished_at": None,
        "delivered_at": None,
        "queue_wait_ms": None,
        "processing_ms": None,
        "delivery_wait_ms": None,
    }


def fake_database(monkeypatch, row):
    """Імітація результатів SELECT для тестів GET без підключення до PostgreSQL."""
    class Result:
        async def fetchone(self):
            return row

    class Connection:
        async def execute(self, sql, params):
            assert "SELECT * FROM cycle_start" in sql or "SELECT * FROM floor_power" in sql
            assert params == (1,) or params == (3,)
            return Result()

    @asynccontextmanager
    async def connection():
        yield Connection()

    monkeypatch.setattr(db, "connection", connection)


def test_post_accepts_request_and_returns_location(api, monkeypatch):
    client, admission = api

    async def fake_insert(body):
        assert body.cycle_id == "1001"
        return start_row()

    monkeypatch.setattr(cycle_starts, "_insert", fake_insert)
    response = client.post("/v1/cycle-starts", json={
        "cycle_id": "1001", "machine_id": "1", "floor_id": "3", "power_w": 2000,
    })

    assert response.status_code == 202
    assert response.headers["Location"] == "/v1/cycle-starts/1"
    assert response.json()["id"] == "1"
    assert response.json()["state"] == "queued"
    assert admission.queue.qsize() == 1


def test_get_returns_request_state(api, monkeypatch):
    client, _ = api
    fake_database(monkeypatch, start_row())

    response = client.get("/v1/cycle-starts/1")

    assert response.status_code == 200
    assert response.json()["id"] == "1"
    assert response.json()["state"] == "queued"
    assert response.json()["cycle_id"] == "1001"


def test_get_unknown_request_returns_404(api, monkeypatch):
    client, _ = api
    fake_database(monkeypatch, None)

    response = client.get("/v1/cycle-starts/1")

    assert response.status_code == 404
    assert response.headers["content-type"].startswith("application/problem+json")


def test_get_resource_returns_power(api, monkeypatch):
    client, _ = api
    fake_database(monkeypatch, {
        "floor_id": 3, "limit_w": 10000, "used_w": 2000,
    })

    response = client.get("/v1/floor-power/3")

    assert response.status_code == 200
    assert response.json()["free_w"] == 8000
    assert response.json()["invariant_ok"] is True


def test_get_unknown_resource_returns_404(api, monkeypatch):
    client, _ = api
    fake_database(monkeypatch, None)

    response = client.get("/v1/floor-power/3")

    assert response.status_code == 404


def test_post_rejects_invalid_power(api):
    client, _ = api

    response = client.post("/v1/cycle-starts", json={
        "cycle_id": "1001", "machine_id": "1", "floor_id": "3", "power_w": -1,
    })

    assert response.status_code == 400
    assert response.headers["content-type"].startswith("application/problem+json")


def test_post_requires_token():
    client = TestClient(app)

    response = client.post("/v1/cycle-starts", json={
        "cycle_id": "1001", "machine_id": "1", "floor_id": "3", "power_w": 2000,
    })

    assert response.status_code == 401


def test_mark_processing_only_from_queued(monkeypatch):
    """Перехід зі стану queued не повинен змінювати вже завершений запит."""
    queries = []

    class Connection:
        async def execute(self, sql, params):
            queries.append((" ".join(sql.split()).lower(), params))

    @asynccontextmanager
    async def connection():
        yield Connection()

    monkeypatch.setattr(db, "connection", connection)
    asyncio.run(cycle_starts.STORE.mark_processing("1"))

    assert len(queries) == 1
    sql, params = queries[0]
    assert "where id = %s and state = 'queued'" in sql
    assert params == (1,)


@pytest.mark.parametrize("final_state", ["done", "rejected", "failed"])
def test_finish_requires_processing_state(monkeypatch, final_state):
    """Завершувати можна лише запит у стані processing."""
    queries = []

    class Connection:
        async def execute(self, sql, params):
            queries.append((" ".join(sql.split()).lower(), params))

    @asynccontextmanager
    async def connection():
        yield Connection()

    monkeypatch.setattr(db, "connection", connection)
    asyncio.run(cycle_starts.STORE.finish("1", final_state, None, {}))

    assert len(queries) == 1
    sql, params = queries[0]
    assert "where id = %s and state = 'processing'" in sql
    assert params[0] == final_state


def test_finish_rejects_non_final_state():
    with pytest.raises(ValueError):
        asyncio.run(cycle_starts.STORE.finish("1", "queued", None, {}))


@pytest.mark.parametrize("failure_point", ["payment", "effect"])
def test_worker_sets_failed_on_error(failure_point):
    class FakeStore:
        def __init__(self):
            self.events = []

        async def mark_processing(self, job_id):
            self.events.append(("processing", job_id))

        async def finish(self, job_id, state, reason, stages):
            self.events.append(("finished", job_id, state, reason))

    async def pay(job):
        if failure_point == "payment":
            raise RuntimeError("payment failure")

    async def effect(job):
        if failure_point == "effect":
            raise RuntimeError("effect failure")
        raise AssertionError("Effect must not run")

    async def run():
        store = FakeStore()
        pool = WorkerPool(asyncio.Queue(), store, effect, size=1, pay=pay)
        job = Job("3", "1003", "1", "1", 2000)
        timing.received(job.id, at=timing.now())

        await pool._handle(1, job)

        assert store.events == [
            ("processing", "3"),
            ("finished", "3", "failed", f"RuntimeError: {failure_point} failure"),
        ]
        assert pool.finished["failed"] == 1

    asyncio.run(run())


def test_post_returns_429_when_queue_is_full(api):
    client, admission = api

    for _ in range(10):
        admission.reserve()

    response = client.post("/v1/cycle-starts", json={
        "cycle_id": "1001", "machine_id": "1", "floor_id": "3", "power_w": 2000,
    })

    assert response.status_code == 429
    assert response.headers["Retry-After"] == "1"
