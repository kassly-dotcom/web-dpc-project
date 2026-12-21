"""ЛР4: перевірка HTTP-маршрутів пакетного звіту."""

import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import config, problems, reports

AUTH = {"Authorization": f"Bearer {config.API_TOKEN}"}


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(reports, "ROOT", tmp_path)

    small = tmp_path / "small"
    small.mkdir()

    (small / "reference.json").write_text(json.dumps({
        "rows": [],
        "input_rows": 0,
        "input_minutes": 0,
        "tolerance": 1e-9,
    }))

    app = FastAPI()
    problems.install(app)
    app.include_router(reports.router)

    return TestClient(app)


def test_reports_require_token(client):
    response = client.get("/v1/reports/main/reference")
    assert response.status_code == 401


def test_reference_available(client):
    response = client.get(
        "/v1/reports/main/reference",
        headers=AUTH,
    )
    assert response.status_code == 200
    assert response.json()["tolerance"] == 1e-9


def test_refresh_returns_202(client, monkeypatch):
    async def fake_runner(method, path, **kwargs):
        assert method == "POST"
        assert path == "/jobs"
        assert kwargs["json"]["script"] == "report.py"

        return {"run": "test-run", "state": "running"}

    monkeypatch.setattr(reports, "runner", fake_runner)

    response = client.post(
        "/v1/reports/main/refresh",
        headers=AUTH,
    )

    assert response.status_code == 202
    assert response.headers["Location"] == "/v1/reports/main"
    assert response.json()["run"] == "test-run"


def test_invalid_partitions(client):
    response = client.post(
        "/v1/reports/main/refresh",
        headers=AUTH,
        json={"partitions": 0},
    )
    assert response.status_code == 400


def test_missing_dataset(client):
    response = client.post(
        "/v1/reports/main/refresh",
        headers=AUTH,
        json={"dataset": "large"},
    )
    assert response.status_code == 404


def test_previous_report_visible_while_running(client, monkeypatch):
    root = reports.ROOT / "reports"
    previous = root / "runs" / "old-run"
    previous.mkdir(parents=True)

    (root / "current.json").write_text(json.dumps({
        "run": "old-run",
        "dataset": "small",
    }))

    rows = [{"dorm": 1, "hour": 8, "busy_minutes": 30}]

    (previous / "report.json").write_text(json.dumps({
        "run": "old-run",
        "dataset": "small",
        "rows": rows,
    }))

    async def fake_runner(*args, **kwargs):
        return {"jobs": [{
            "script": "report.py",
            "run": "new-run",
            "state": "running",
        }]}

    monkeypatch.setattr(reports, "runner", fake_runner)

    response = client.get("/v1/reports/main", headers=AUTH)

    assert response.status_code == 200
    assert response.json()["job"]["state"] == "running"
    assert response.json()["report"]["run"] == "old-run"
    assert response.json()["rows"] == rows
