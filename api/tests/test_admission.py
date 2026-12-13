"""О1.2. Обмежена черга й відмова 429 - без бази: запис у базу підміняється паузою або замінником.

Запуск із кореня проєкту:  python -m pytest api/tests -q   (потрібні Python 3.14, pytest, fastapi, httpx)
"""

import asyncio
import time

import pytest
from fastapi.testclient import TestClient

from app import config, cycle_starts, timing
from app.admission import Admission, QueueFull
from app.main import app


@pytest.fixture(autouse=True)
def clean_timing():
    timing.reset()
    yield
    timing.reset()


# --- черга сама по собі -------------------------------------------------------------------


def test_capacity_is_never_exceeded_by_concurrent_requests():
    """200 одночасних «маршрутів» на чергу місткістю 5 без обробників: приймається рівно 5."""
    admission: Admission[int] = Admission(capacity=5, retry_after_s=1)
    outcomes = []

    async def route(n: int):
        try:
            admission.reserve()
        except QueueFull:
            outcomes.append("429")
            return
        await asyncio.sleep(0.01)  # «запис у базу»: тут цикл подій перемикається на інші запити
        admission.commit(n)
        outcomes.append("202")

    async def main():
        await asyncio.gather(*(route(n) for n in range(200)))

    asyncio.run(main())
    assert outcomes.count("202") == 5
    assert outcomes.count("429") == 195
    assert admission.queue.qsize() == 5
    assert admission.max_depth == 5  # разом із бронями черга жодного разу не була більшою
    assert admission.refused == 195 and admission.accepted == 5


def test_refused_request_does_not_enter_queue():
    admission: Admission[str] = Admission(capacity=1, retry_after_s=1)
    admission.reserve()
    admission.commit("first")
    with pytest.raises(QueueFull):
        admission.reserve()
    assert admission.queue.qsize() == 1 and admission.reserved == 0  # відмова нічого не змінила
    assert admission.queue.get_nowait() == "first"


def test_release_returns_reserved_place():
    """Бронь, яка не дійшла до черги (помилка бази, повторний cycle_id), звільняє місце."""
    admission: Admission[str] = Admission(capacity=1, retry_after_s=1)
    admission.reserve()
    with pytest.raises(QueueFull):
        admission.reserve()
    admission.release()
    admission.reserve()  # місце знову вільне
    admission.commit("x")
    assert admission.queue.qsize() == 1


def test_place_freed_by_worker_is_available_again():
    admission: Admission[str] = Admission(capacity=1, retry_after_s=1)
    admission.reserve()
    admission.commit("a")
    admission.queue.get_nowait()  # обробник забрав запит із черги
    admission.reserve()
    admission.commit("b")
    assert admission.accepted == 2 and admission.refused == 0


def test_worker_sleeps_on_empty_queue_and_wakes_on_put():
    """Порожня черга: обробник призупинений на get(), не крутиться; запит будить його одразу."""
    admission: Admission[str] = Admission(capacity=3, retry_after_s=1)
    woke = {}

    async def worker():
        item = await admission.queue.get()
        woke["at"] = time.perf_counter()
        woke["item"] = item

    async def main():
        task = asyncio.create_task(worker())
        await asyncio.sleep(0.2)
        assert not task.done()  # 200 мс чекав і нічого не отримав
        put_at = time.perf_counter()
        admission.reserve()
        admission.commit("job-1")
        await asyncio.wait_for(task, timeout=1)
        return put_at

    put_at = asyncio.run(main())
    assert woke["item"] == "job-1"
    assert woke["at"] - put_at < 0.05


def test_too_many_is_problem_429_with_retry_after():
    admission: Admission[str] = Admission(capacity=2, retry_after_s=3)
    problem = admission.too_many()
    assert problem.status == 429
    assert problem.headers["Retry-After"] == "3"


def test_capacity_must_be_positive():
    with pytest.raises(ValueError):
        Admission(capacity=0)


# --- маршрут POST /v1/cycle-starts --------------------------------------------------------


@pytest.fixture()
def api(monkeypatch):
    """Маршрут без бази: запис рядка підмінено, обробники не запущені - черга лише наповнюється."""
    admission: Admission = Admission(capacity=3, retry_after_s=2)
    monkeypatch.setattr(cycle_starts, "ADMISSION", admission)
    inserts = []

    async def fake_insert(body):
        inserts.append(body.cycle_id)
        return {
            "id": len(inserts), "cycle_id": int(body.cycle_id), "machine_id": int(body.machine_id),
            "floor_id": int(body.floor_id), "power_w": body.power_w, "state": "queued", "reason": None,
            "received_at": None, "finished_at": None, "queue_wait_ms": None, "processing_ms": None,
            "delivery_wait_ms": None,
        }

    monkeypatch.setattr(cycle_starts, "_insert", fake_insert)
    client = TestClient(app)  # без `with`: lifespan (пул бази й обробники) не запускається
    client.headers["Authorization"] = f"Bearer {config.API_TOKEN}"
    return client, admission, inserts


def submit(client, n: int):
    return client.post("/v1/cycle-starts", json={
        "cycle_id": str(1000 + n), "machine_id": "1", "floor_id": "3", "power_w": 2000,
    })


def test_route_returns_202_until_full_then_429(api):
    client, admission, inserts = api
    statuses = [submit(client, n).status_code for n in range(5)]
    assert statuses == [202, 202, 202, 429, 429]
    assert len(inserts) == 3  # відхилені запити не записані в базу й не потрапили в чергу
    assert admission.queue.qsize() == 3


def test_route_429_body_and_headers(api):
    client, _admission, _inserts = api
    for n in range(3):
        submit(client, n)
    refused = submit(client, 99)
    assert refused.status_code == 429
    assert refused.headers["Retry-After"] == "2"
    assert refused.headers["content-type"].startswith("application/problem+json")
    assert refused.json()["status"] == 429


def test_failed_insert_returns_place(api, monkeypatch):
    client, admission, _inserts = api

    async def broken(_body):
        raise RuntimeError("database is down")

    monkeypatch.setattr(cycle_starts, "_insert", broken)
    assert submit(client, 1).status_code == 500  # middleware перетворює збій на Problem 500
    assert admission.reserved == 0 and admission.queue.qsize() == 0


def test_health_answers_while_queue_is_full(api):
    client, admission, _inserts = api
    for n in range(4):
        submit(client, n)
    assert admission.queue.full()
    started = time.perf_counter()
    response = client.get("/health")
    assert response.status_code == 200
    assert time.perf_counter() - started < 0.1  # /health не звертається ні до черги, ні до бази
