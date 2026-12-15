"""ЛР2. Паралельний розрахунок процесами і маршрути /v1/compute - без бази.

Запуск із кореня проєкту:  python -m pytest api/tests -q
"""

import itertools
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app import config, db
from app.main import app
from app.parallel import Run, Task

AUTH = {"Authorization": f"Bearer {config.API_TOKEN}"}
REF = (config.COMPUTE_P0_KW + config.COMPUTE_P1_KW / 2) * 16  # еталон на [0; 16]


@pytest.fixture
def client(monkeypatch):
    """Клієнт із запущеним циклом подій (lifespan), щоб фонові розрахунки жили між запитами; база не потрібна."""

    async def nothing() -> None:
        return None

    monkeypatch.setattr(db, "open_pool", nothing)
    monkeypatch.setattr(db, "close_pool", nothing)
    with TestClient(app) as c:
        yield c


# --- паралельний розрахунок ------------------------------------------------------------------


@pytest.mark.parametrize("method", ["midpoint", "trapezoid", "simpson"])
def test_one_two_and_four_processes_agree_with_reference(method):
    """О2.1: ті самі параметри для 1, 2 і 4 процесів - результат у межах допуску від еталона."""
    values = []
    for workers in (1, 2, 4):
        result = Run(Task(a=0, b=16, n=200_000, workers=workers, method=method)).execute()
        assert result["within_tolerance"], result["rel_error"]
        assert result["pids"] == workers  # частини справді рахували різні процеси
        values.append(result["value"])
    assert max(values) - min(values) < 1e-9 * REF


def test_parts_cover_all_points_once():
    result = Run(Task(a=0, b=16, n=100_001, workers=2, parts=5)).execute()
    parts = result["part_details"]
    assert [p["index"] for p in parts] == list(range(5))
    assert parts[0]["lo"] == 0 and parts[-1]["hi"] == 100_001
    assert all(p["hi"] == q["lo"] for p, q in itertools.pairwise(parts))


@pytest.mark.parametrize("mode", ["lock", "local"])
def test_protected_shared_sum_matches_reference(mode):
    """О2.4: з блокуванням і з локальними сумами результат у межах допуску."""
    result = Run(Task(a=0, b=16, n=400_000, workers=4, mode=mode, batch=50)).execute()
    assert result["within_tolerance"], result["rel_error"]


def test_unprotected_sum_can_only_lose_additions():
    """О2.4, режим none: доданки додатні, тож втрачене оновлення лише зменшує суму, а не збільшує.
    Чи загубиться оновлення в конкретному запуску, залежить від планувальника, - це показує дослід."""
    result = Run(Task(a=0, b=16, n=400_000, workers=4, mode="none", batch=10)).execute()
    assert result["value"] <= REF * (1 + 1e-12)


def test_timing_parts_add_up():
    result = Run(Task(a=0, b=16, n=200_000, workers=2)).execute()
    timing = result["timing"]
    assert timing["compute_s"] <= timing["wall_s"]
    assert timing["setup_s"] + timing["startup_s"] + timing["compute_s"] <= timing["wall_s"] + 0.05


def test_cancel_stops_all_parts_within_a_second():
    """Д2.6: частини перевіряють сигнал між порціями, активних частин стає 0, результату немає."""
    run = Run(Task(a=0, b=16, n=100_000_000, workers=2))
    outcome = {}
    worker = threading.Thread(target=lambda: outcome.update(run.execute()))
    worker.start()
    deadline = time.monotonic() + 10
    while run.active_parts() < 2 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert run.active_parts() == 2

    asked = time.monotonic()
    run.cancel()
    while run.active_parts() > 0 and time.monotonic() - asked < 1.0:
        time.sleep(0.01)
    assert run.active_parts() == 0
    assert time.monotonic() - asked < 1.0
    worker.join(timeout=5)
    assert outcome == {"cancelled": True}


def test_warm_pool_reuses_processes():
    first = Run(Task(a=0, b=16, n=100_000, workers=2, pool="warm")).execute()
    second = Run(Task(a=0, b=16, n=100_000, workers=2, pool="warm")).execute()
    pids = lambda r: {p["pid"] for p in r["part_details"]}
    assert pids(first) == pids(second)
    assert second["within_tolerance"]


# --- маршрути -------------------------------------------------------------------------------


def test_compute_returns_value_reference_error_time_and_workers(client):
    r = client.post("/v1/compute", json={"a": 0, "b": 16, "n": 100_000, "workers": 2}, headers=AUTH)
    assert r.status_code == 200
    assert r.headers["location"].startswith("/v1/compute/")
    body = r.json()
    assert body["state"] == "done"
    result = body["result"]
    for field in ("value", "reference", "error", "rel_error", "wall_s", "workers"):
        assert field in result
    assert result["workers"] == 2 and result["within_tolerance"]
    assert client.get(r.headers["location"], headers=AUTH).json()["result"] == result


def test_async_compute_can_be_cancelled(client):
    r = client.post("/v1/compute", json={"n": 100_000_000, "workers": 2, "async": True}, headers=AUTH)
    assert r.status_code == 202
    url = r.headers["location"]
    deadline = time.monotonic() + 10
    while client.get(url, headers=AUTH).json()["active_parts"] < 2 and time.monotonic() < deadline:
        time.sleep(0.02)
    assert client.get("/health").status_code == 200  # цикл подій вільний під час розрахунку

    assert client.delete(url, headers=AUTH).status_code == 202
    asked = time.monotonic()
    while True:
        state = client.get(url, headers=AUTH).json()
        if state["active_parts"] == 0 and state["state"] == "cancelled":
            break
        assert time.monotonic() - asked < 1.0, state
        time.sleep(0.02)
    assert state["result"] is None


@pytest.mark.parametrize(
    "body",
    [
        {"n": 11, "workers": 2, "method": "simpson"},
        {"n": 100, "workers": 0},
        {"n": 100, "workers": 4, "parts": 2},
        {"n": 100, "workers": 2, "a": 5, "b": 1},
        {"n": 100, "workers": 2, "mode": "none", "pool": "warm"},
        {"n": 100, "workers": 2, "pool": "warm", "async": True},
        {"n": 100, "workers": 2, "extra": 1},
    ],
)
def test_invalid_parameters_are_400(client, body):
    r = client.post("/v1/compute", json=body, headers=AUTH)
    assert r.status_code == 400
    assert r.headers["content-type"].startswith("application/problem+json")


def test_unknown_compute_is_404_and_token_is_required(client):
    assert client.get("/v1/compute/nope", headers=AUTH).status_code == 404
    assert client.post("/v1/compute", json={"n": 10, "workers": 1}).status_code == 401
