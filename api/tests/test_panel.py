"""ЛР5: маршрути панелі без бази й Spark, генератор подій картки C27 і його еталон.

Запуск із кореня проєкту:  python -m pytest api/tests -q
"""

import json
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import config, db, panel, problems

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools" / "generator"))
import telemetry

AUTH = {"Authorization": f"Bearer {config.API_TOKEN}"}
START = telemetry.parse_time("2026-10-12T08:00:00Z")

WINDOW = {"floor_id": 1, "window_start": "2026-10-12T08:01:00.000Z", "window_end": "2026-10-12T08:02:00.000Z",
          "avg_power_w": 9000.0, "moments": 6, "events": 60}


class FakeConn:
    def __init__(self, rows):
        self.rows = rows

    async def execute(self, sql, *args):
        rows = self.rows
        if "FROM panel_windows" in sql:
            data = rows["windows"]
        elif "FROM stream_progress" in sql:
            data = rows["stream"]
        else:
            data = rows["limits"]

        class Cursor:
            async def fetchall(self):
                return data

            async def fetchone(self):
                return data[0] if data else None

        return Cursor()


@pytest.fixture
def client(tmp_path, monkeypatch):
    rows = {
        "windows": [{**WINDOW, "batch_id": 7, "written_at": "2026-12-21T10:00:00.000Z", "limit_w": 10000}],
        "stream": [{"name": "base-1", "watermark_s": 60, "dedup": True, "watermark": "2026-10-12T08:12:00.000Z"}],
        "limits": [{"floor_id": 1, "limit_w": 10000}, {"floor_id": 2, "limit_w": 4000}],
    }

    @asynccontextmanager
    async def connection():
        yield FakeConn(rows)

    monkeypatch.setattr(db, "connection", connection)
    monkeypatch.setattr(config, "PANEL_DATA_DIR", str(tmp_path))
    app = FastAPI()
    problems.install(app)
    app.include_router(panel.router)
    return TestClient(app)


def test_panel_requires_token(client):
    assert client.get("/v1/panel").status_code == 401


def test_panel_returns_finalized_windows_with_threshold(client):
    body = client.get("/v1/panel", headers=AUTH).json()
    window = body["windows"][0]
    assert window["threshold_w"] == 9000.0  # 90 % ліміту поверху 1
    assert window["over_threshold"] is True  # рівно на порозі - уже понад поріг
    assert "limit_w" in window and window["limit_w"] == 10000
    assert body["stream"]["watermark_s"] == 60


def test_batch_reads_published_result(client, tmp_path, monkeypatch):
    run = tmp_path / "batch" / "runs" / "r1"
    run.mkdir(parents=True)
    (run / "panel.json").write_text(json.dumps({"topic": "machine-telemetry", "input_events": 3, "windows": [WINDOW]}))
    (tmp_path / "batch" / "current.json").write_text(json.dumps({"run": "r1", "path": str(run / "panel.json")}))

    async def runner(method, path, **kwargs):
        return {"jobs": [{"script": "panel_batch.py", "run": "r1", "state": "done"}]}

    monkeypatch.setattr(panel, "_runner", runner)
    body = client.get("/v1/panel/batch", headers=AUTH).json()
    assert body["job"]["state"] == "done"
    assert body["windows"][0]["over_threshold"] is True
    assert body["batch"]["input_events"] == 3


def test_batch_refresh_starts_the_spark_job(client, monkeypatch):
    calls = []

    async def runner(method, path, **kwargs):
        calls.append((method, path, kwargs["json"]))
        return {"run": "r2", "state": "running"}

    monkeypatch.setattr(panel, "_runner", runner)
    response = client.post("/v1/panel/batch/refresh", headers=AUTH)
    assert response.status_code == 202
    assert response.headers["location"] == "/v1/panel/batch"
    method, path, job = calls[0]
    assert (method, path, job["script"], job["py_files"]) == ("POST", "/jobs", "panel_batch.py", ["panel_rules.py"])


# --- генератор і еталон -------------------------------------------------------------------


def test_every_machine_reports_every_10_seconds():
    events = telemetry.telemetry(27, START, 2)
    machines = sum(len(f["machines"]) for f in telemetry.FLOORS.values())
    assert len(events) == machines * 12  # 2 хв = 12 моментів
    assert len({e["event_time"] for e in events}) == 12
    assert len({e["event_id"] for e in events}) == len(events)


def test_floor_never_exceeds_its_limit():
    events = telemetry.telemetry(27, START, 10)
    totals = {}
    for e in events:
        totals[(e["floor_id"], e["event_time"])] = totals.get((e["floor_id"], e["event_time"]), 0) + e["power_w"]
    assert all(total <= telemetry.FLOORS[floor]["limit_w"] for (floor, _), total in totals.items())


def test_reference_is_average_of_moment_sums_and_boundary_goes_to_next_window():
    ev = [
        {"event_id": "a", "floor_id": 1, "machine_id": 1, "power_w": 2000, "event_time": "2026-10-12T08:00:00.000Z"},
        {"event_id": "b", "floor_id": 1, "machine_id": 2, "power_w": 1000, "event_time": "2026-10-12T08:00:00.000Z"},
        {"event_id": "c", "floor_id": 1, "machine_id": 1, "power_w": 0, "event_time": "2026-10-12T08:00:50.000Z"},
        {"event_id": "c", "floor_id": 1, "machine_id": 1, "power_w": 0, "event_time": "2026-10-12T08:00:50.000Z"},
        {"event_id": "d", "floor_id": 1, "machine_id": 1, "power_w": 600, "event_time": "2026-10-12T08:01:00.000Z"},
    ]
    first, second = telemetry.reference(ev)
    assert (first["avg_power_w"], first["moments"], first["events"]) == (1500.0, 2, 3)  # (3000 + 0) / 2, дубль не враховано
    assert second["window_start"] == "2026-10-12T08:01:00.000Z" and second["avg_power_w"] == 600.0


@pytest.mark.parametrize("scenario", telemetry.SCENARIOS)
def test_scenarios_keep_the_same_distinct_events_and_end_with_tick(scenario):
    sent, _stats, events = telemetry.scenario_events(27, START, 10, scenario)
    distinct = {item.event["event_id"] for item in sent if item.event["floor_id"] != telemetry.TICK_FLOOR}
    assert distinct == {e["event_id"] for e in events}
    assert sent[-1].event["floor_id"] == telemetry.TICK_FLOOR
    assert [item.arrival_s for item in sent] == sorted(item.arrival_s for item in sent)
    assert telemetry.reference([item.event for item in sent]) == telemetry.reference(events)


def test_late_scenario_delays_up_to_one_minute():
    sent, stats, _ = telemetry.scenario_events(27, START, 10, "late")
    delays = [item.arrival_s - (telemetry.parse_time(item.event["event_time"]) - START).total_seconds()
              for item in sent[:-1]]
    assert stats["late"] > 0 and max(delays) <= 60 and min(delays) >= 0
