"""ЛР6: перевірка покоління на ресурсі (О6.2) і перевірка історії (О6.3).

Чисті правила - без бази. Маршрути - на PostgreSQL в окремій схемі, якщо задано TEST_DATABASE_URL:
    TEST_DATABASE_URL=postgresql://app:app@localhost:5440/app python -m pytest api/tests/test_coordination.py -q
"""

import os
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from app import config, coordination, db, problems

AUTH = {"Authorization": f"Bearer {config.API_TOKEN}"}
TEST_DB = os.getenv("TEST_DATABASE_URL")
MIGRATION = Path(__file__).resolve().parents[2] / "migrations" / "009_coordination.sql"


# --- правила без бази ---------------------------------------------------------------------------

def test_decide_accepts_only_current_registered_generation():
    current = {"generation": 7, "owner": "coordinator-b"}
    assert coordination.decide(current, 7, fencing=True) is None
    assert coordination.decide(current, 5, fencing=True) == "stale-generation"
    assert coordination.decide(current, 9, fencing=True) == "unregistered-generation"
    assert coordination.decide(None, 7, fencing=True) == "no-registered-generation"


def test_decide_without_fencing_accepts_any_generation():
    current = {"generation": 7, "owner": "coordinator-b"}
    assert coordination.decide(current, 5, fencing=False) is None
    assert coordination.decide(None, 1, fencing=False) is None


def entry(seq, op, owner, generation, accepted=True, cycle_id=None):
    return {"seq": seq, "op": op, "owner": owner, "generation": generation, "accepted": accepted,
            "cycle_id": cycle_id, "floor_id": 2 if cycle_id else None}


FLOOR_OK = [{"floor_id": 2, "limit_w": 4000, "permitted_w": 4000, "invariant_ok": True}]


def test_check_history_ok_when_old_generation_is_rejected():
    history = [entry(1, "register", "a", 5), entry(2, "permit", "a", 5, cycle_id=201),
               entry(3, "register", "b", 7), entry(4, "permit", "b", 7, cycle_id=203),
               entry(5, "permit", "a", 5, accepted=False, cycle_id=202)]
    result = coordination.check_history(history, FLOOR_OK)
    assert result["ok"] and result["invariant_ok"]
    assert result["stale_accepted"] == []
    assert result["accepted_permits"] == 2 and result["rejected_permits"] == 1
    assert result["generations"] == [5, 7]


def test_check_history_finds_accepted_write_of_old_generation_and_broken_invariant():
    history = [entry(1, "register", "a", 5), entry(2, "permit", "a", 5, cycle_id=401),
               entry(3, "register", "b", 7), entry(4, "permit", "b", 7, cycle_id=403),
               entry(5, "permit", "a", 5, cycle_id=402)]
    floors = [{"floor_id": 4, "limit_w": 4000, "permitted_w": 6000, "invariant_ok": False}]
    result = coordination.check_history(history, floors)
    assert not result["ok"] and not result["invariant_ok"]
    assert [s["seq"] for s in result["stale_accepted"]] == [5]
    assert result["stale_accepted"][0]["registered_generation"] == 7
    assert result["stale_accepted"][0]["registered_seq"] == 3


def test_permit_before_new_registration_is_not_stale():
    """Запис старого покоління до реєстрації нового - звичайний запис тодішнього власника."""
    history = [entry(1, "register", "a", 5), entry(2, "permit", "a", 5, cycle_id=201), entry(3, "register", "b", 7)]
    assert coordination.check_history(history, FLOOR_OK)["ok"]


# --- маршрути на PostgreSQL ----------------------------------------------------------------------

@pytest.fixture
def client(monkeypatch):
    if not TEST_DB:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL tests")
    schema = f"coordination_test_{os.getpid()}"
    with psycopg.connect(TEST_DB, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.execute(f"SET search_path TO {schema}")
        conn.execute("CREATE TABLE floor_power (floor_id bigint PRIMARY KEY, limit_w integer NOT NULL, "
                     "used_w integer NOT NULL DEFAULT 0)")
        conn.execute("INSERT INTO floor_power (floor_id, limit_w) VALUES (2, 4000)")
        conn.execute(MIGRATION.read_text())

    @asynccontextmanager
    async def connection():
        conn = await psycopg.AsyncConnection.connect(TEST_DB, row_factory=dict_row,
                                                     options=f"-c search_path={schema}")
        try:
            yield conn
            await conn.commit()
        finally:
            await conn.close()

    async def no_etcd():
        return {"owner": None, "generation": None, "lease": None, "lease_ttl_s": None}

    monkeypatch.setattr(db, "connection", connection)
    monkeypatch.setattr(coordination, "owner_from_etcd", no_etcd)
    app = FastAPI()
    problems.install(app)
    app.include_router(coordination.router)
    yield TestClient(app)
    with psycopg.connect(TEST_DB, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def waiting(client, cycle_id, slot):
    reply = client.post("/v1/permit-requests", headers=AUTH, json={
        "cycle_id": cycle_id, "machine_id": cycle_id, "floor_id": 2, "power_w": 2000,
        "slot_start": f"2026-12-24T{slot}:00Z"})
    assert reply.status_code == 201


def register(client, owner, generation):
    return client.post("/v1/coordinator/generations", headers=AUTH, json={"owner": owner, "generation": generation})


def permit(client, owner, generation, cycle_id):
    return client.post("/v1/permits", headers=AUTH, json={"owner": owner, "generation": generation,
                                                          "cycle_id": cycle_id})


def test_resource_rejects_old_and_unregistered_generations(client, monkeypatch):
    monkeypatch.setattr(config, "FENCING", True)
    for cycle_id, slot in ((201, "08:00"), (202, "08:10"), (203, "07:55")):
        waiting(client, cycle_id, slot)

    assert permit(client, "coordinator-a", 5, 201).json()["type"].endswith("no-registered-generation")
    assert register(client, "coordinator-a", 5).status_code == 201
    assert permit(client, "coordinator-a", 5, 201).status_code == 201
    assert permit(client, "coordinator-a", 5, 201).json()["repeated"] is True  # повтор того самого запису

    assert register(client, "coordinator-b", 7).status_code == 201
    stale = register(client, "coordinator-a", 6)  # покоління не новіше за зареєстроване
    assert stale.status_code == 409 and stale.json()["current_generation"] == 7
    assert permit(client, "coordinator-b", 9, 203).json()["type"].endswith("unregistered-generation")
    assert permit(client, "coordinator-b", 7, 203).status_code == 201

    old = permit(client, "coordinator-a", 5, 202)  # старий власник після паузи
    assert old.status_code == 409 and old.json()["type"].endswith("stale-generation")

    order = client.get("/v1/permit-requests?state=all", headers=AUTH).json()
    assert [r["cycle_id"] for r in order["requests"]] == [203, 201, 202]  # за початком слоту
    assert order["floors"][0]["permitted_w"] == 4000

    check = client.get("/v1/history/check", headers=AUTH).json()
    assert check["ok"] and check["invariant_ok"] and check["rejected_permits"] == 3
    history = client.get("/v1/history", headers=AUTH).json()["operations"]
    assert [h["op"] for h in history if h["accepted"]] == ["register", "permit", "register", "permit"]


def test_without_fencing_old_owner_breaks_the_invariant(client, monkeypatch):
    monkeypatch.setattr(config, "FENCING", False)
    for cycle_id, slot in ((201, "08:00"), (202, "08:10"), (203, "07:55")):
        waiting(client, cycle_id, slot)
    register(client, "coordinator-a", 5)
    permit(client, "coordinator-a", 5, 201)
    register(client, "coordinator-b", 7)
    permit(client, "coordinator-b", 7, 203)
    assert permit(client, "coordinator-a", 5, 202).status_code == 201

    check = client.get("/v1/history/check", headers=AUTH).json()
    assert not check["ok"] and not check["invariant_ok"]
    assert check["floors_over_limit"][0]["permitted_w"] == 6000
    assert check["stale_accepted"][0]["cycle_id"] == 202
