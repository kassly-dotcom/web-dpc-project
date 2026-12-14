"""Маршрути контракту О1.3, потрібні клієнту О1.7: GET /v1/machines і GET /v1/cycles/{id}.

Потрібна база з О1.2 і змінна TEST_DATABASE_URL (див. test_cycles_list.py).
Тести створюють окрему схему laundry_test, робочі дані не змінюються.
"""

import os
import uuid
from pathlib import Path

import pytest

TEST_DB = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not TEST_DB, reason="TEST_DATABASE_URL is not set")

if TEST_DB:
    sep = "&" if "?" in TEST_DB else "?"
    os.environ["DATABASE_URL"] = f"{TEST_DB}{sep}options=-csearch_path%3Dlaundry_test"

MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
SCHEMA_FILES = ["001_create_schema.sql", "003_cycle_list_index.sql", "004_idempotency_key.sql",
                "005_rate_limit.sql", "006_more_programs.sql"]

TEST_DATA = """
INSERT INTO users (id, name, role) VALUES (1, 'Olena', 'student'), (2, 'Taras', 'student');
INSERT INTO floor (id, limit_w) VALUES (1, 10000);
INSERT INTO machine (id, floor_id, kind, power_w, status) VALUES
    (1, 1, 'washer', 2000, 'available'),
    (2, 1, 'dryer', 2000, 'out_of_service');
"""


@pytest.fixture()
def client():
    from fastapi.testclient import TestClient

    from web.backend.db import engine
    from web.backend.main import app

    with engine.begin() as conn:
        conn.exec_driver_sql("DROP SCHEMA IF EXISTS laundry_test CASCADE; CREATE SCHEMA laundry_test")
        conn.exec_driver_sql("SET search_path TO laundry_test")
        for name in SCHEMA_FILES:
            conn.exec_driver_sql((MIGRATIONS / name).read_text(encoding="utf-8"))
        conn.exec_driver_sql(TEST_DATA)
    return TestClient(app)


def test_list_machines(client):
    r = client.get("/v1/machines", headers={"X-User-Id": "1"})
    assert r.status_code == 200
    assert r.json() == {"items": [
        {"id": "1", "floor_id": "1", "kind": "washer", "power_w": 2000, "status": "available"},
        {"id": "2", "floor_id": "1", "kind": "dryer", "power_w": 2000, "status": "out_of_service"},
    ]}


def test_list_machines_requires_user(client):
    r = client.get("/v1/machines")
    assert r.status_code == 401
    assert r.json()["code"] == "unauthorized"


def test_get_own_cycle_after_booking(client):
    created = client.post("/v1/cycles", headers={"X-User-Id": "1", "Idempotency-Key": str(uuid.uuid4())},
                          json={"machine_id": "1", "program": "standard_wash"})
    assert created.status_code == 201
    r = client.get(created.headers["Location"], headers={"X-User-Id": "1"})
    assert r.status_code == 200
    assert r.json() == created.json()


def test_foreign_and_missing_cycle_look_the_same(client):
    created = client.post("/v1/cycles", headers={"X-User-Id": "1", "Idempotency-Key": str(uuid.uuid4())},
                          json={"machine_id": "1", "program": "standard_wash"})
    foreign = client.get(created.headers["Location"], headers={"X-User-Id": "2"})
    missing = client.get("/v1/cycles/999999", headers={"X-User-Id": "2"})
    assert foreign.status_code == missing.status_code == 404
    strip = lambda b: {k: v for k, v in b.items() if k != "request_id"}  # noqa: E731
    assert strip(foreign.json()) == strip(missing.json())
    assert foreign.json()["code"] == "cycle_not_found"


def test_get_cycle_with_non_numeric_id(client):
    r = client.get("/v1/cycles/abc", headers={"X-User-Id": "1"})
    assert r.status_code == 404
