"""ЛР6. О6.1 (зміна схеми й програми), О6.3 (/ready), Д6.3 (прапорці).

Оновлення двох екземплярів, SIGTERM і канарка потребують справжніх контейнерів:
web/tools/lab6.py (README, ЛР6). Сумісність версій О6.2 - test_compat.py.
"""

import json
import threading

import httpx
import psycopg
import pytest

from .test_client_routes import MIGRATIONS, TEST_DB, client
from .test_consumer import create_event, decline, engine, snapshot, success
from .test_lab2 import book
from .test_operations import start
from .test_simulator import make_client

pytestmark = pytest.mark.skipif(not TEST_DB, reason="TEST_DATABASE_URL is not set")


@pytest.fixture()
def flag(monkeypatch):
    from web.backend import flags
    return lambda on: monkeypatch.setattr(flags, "_values", {"program_power": on})


@pytest.fixture()
def any_hour(monkeypatch):
    from web.backend import operations
    monkeypatch.setattr(operations, "_within_quiet_hours", lambda *args: True)


def sql(text, params=()):
    with engine().begin() as conn:
        result = conn.exec_driver_sql(text, params)
        return result.all() if result.returns_rows else result.rowcount


def old_cycle(status="done"):
    """Рядок, який записала попередня версія: про program_power_w вона не знає."""
    return sql("""INSERT INTO cycle (user_id, machine_id, program, duration_min, status, price_kopecks, expires_at)
                  VALUES (1, 1, 'standard_wash', 60, %s, 5000, now() + interval '10 minutes') RETURNING id""", (status,))[0].id


# ---------- О6.1. Програми ----------

def test_booking_without_program_uses_previous_parameters(client, flag):
    sql("UPDATE machine SET status = 'available'")
    for on in (False, True):
        flag(on)
        for machine, program, minutes, price in (("1", "standard_wash", 60, 5000), ("2", "standard_dry", 45, 4000)):
            reply = book(client, body={"machine_id": machine})
            assert reply.status_code == 201, reply.text
            cycle = reply.json()
            assert (cycle["program"], cycle["duration_min"], cycle["price_kopecks"], cycle["power_w"]) == (
                program, minutes, price, 2000)
            client.post(f"/v1/cycles/{cycle['id']}/cancel", headers=client.auth_headers["1"])


def test_new_program_is_closed_until_flag(client, flag):
    flag(False)
    body = {"machine_id": "1", "program": "eco_wash"}
    refused = book(client, body=body)
    assert refused.status_code == 422
    assert refused.json()["errors"][0]["field"] == "body.program"
    assert len(client.get("/v1/programs", headers=client.auth_headers["1"]).json()["items"]) == 4

    flag(True)
    created = book(client, body=body)
    assert created.status_code == 201
    assert (created.json()["duration_min"], created.json()["power_w"]) == (90, 1200)
    assert len(client.get("/v1/programs", headers=client.auth_headers["1"]).json()["items"]) == 7


def test_refused_new_program_can_be_retried_with_same_key(client, flag):
    """422 за прапорцем не зберігається під ключем: після ввімкнення той самий намір виконається."""
    body = {"machine_id": "1", "program": "eco_wash"}
    flag(False)
    assert book(client, key="same-key", body=body).status_code == 422
    flag(True)
    created = book(client, key="same-key", body=body)
    assert created.status_code == 201
    flag(False)  # повтор виконаного бронювання від прапорця не залежить
    replay = book(client, key="same-key", body=body)
    assert replay.status_code == 201 and replay.json()["id"] == created.json()["id"]


def test_program_power_never_exceeds_machine(client, flag):
    flag(True)
    sql("UPDATE machine SET power_w = 800 WHERE id = 1")
    cycle = book(client, body={"machine_id": "1", "program": "eco_wash"}).json()
    assert cycle["power_w"] == 800


def test_change_program_updates_power_both_ways(client, flag):
    flag(True)
    held = book(client, body={"machine_id": "1"})
    url, version = f"/v1/cycles/{held.json()['id']}", held.headers["etag"]
    for program, power in (("delicate_wash", 1500), ("quick_wash", 2000)):
        changed = client.patch(url, json={"program": program}, headers={**client.auth_headers["1"], "If-Match": version})
        assert changed.status_code == 200, changed.text
        assert changed.json()["power_w"] == power
        version = changed.headers["etag"]


@pytest.mark.parametrize("answer", [success, decline])
def test_floor_power_follows_program(client, flag, any_hour, answer):
    """Резерв, звільнення після відмови оплати й після завершення - одне й те саме число."""
    from web.backend.completion import finish_due_cycles
    from web.backend.consumer import process_event

    flag(True)
    cycle = book(client, body={"machine_id": "1", "program": "eco_wash"}).json()["id"]
    event = create_event(client, cycle)
    assert event["payload"]["power_w"] == 1200
    assert snapshot(event)["used_w"] == 1200
    process_event(event, answer)
    if answer is success:
        assert snapshot(event)["used_w"] == 1200
        sql("UPDATE cycle SET started_at = now() - interval '3 hours'")
        assert finish_due_cycles() == 1
    assert snapshot(event)["used_w"] == 0


# ---------- О6.1. Міграції й дозаповнення ----------

def test_rows_of_previous_version_are_read_and_filled(client):
    from web.backend import backfill

    ids = [old_cycle() for _ in range(5)]
    items = client.get("/v1/cycles", headers=client.auth_headers["1"]).json()["items"]
    assert [item["power_w"] for item in items] == [2000] * 5  # перехідне читання без дозаповнення

    versions = sql("SELECT version FROM cycle ORDER BY id")
    assert backfill.run(batch=2, pause_s=0) == (5, 3)
    assert backfill.run(batch=2, pause_s=0) == (0, 0)  # повторний запуск нічого не змінює
    assert [r.program_power_w for r in sql("SELECT program_power_w FROM cycle WHERE id = ANY(%s)", (ids,))] == [2000] * 5
    assert sql("SELECT version FROM cycle ORDER BY id") == versions


def test_backfill_skips_row_locked_by_request(client):
    from web.backend import backfill

    locked, free = old_cycle(), old_cycle()
    with engine().connect() as other:
        other.exec_driver_sql("SELECT 1 FROM cycle WHERE id = %s FOR UPDATE", (locked,))
        assert backfill.run(pause_s=0) == (1, 1)
        with engine().connect() as conn:
            assert backfill.missing(conn) == 1
    assert backfill.run(pause_s=0) == (1, 1)


def migration(name):
    sql((MIGRATIONS / name).read_text(encoding="utf-8"))


def test_contract_refuses_unfilled_rows_then_closes_old_writer(client):
    from sqlalchemy.exc import IntegrityError
    from web.backend import backfill

    migration("017_program_power_validate.sql")
    old_cycle()
    with pytest.raises(IntegrityError):
        migration("018_program_power_contract.sql")
    old_cycle()  # файл відкотився цілком: попередня версія ще пише

    backfill.run(pause_s=0)
    migration("018_program_power_contract.sql")
    assert book(client, body={"machine_id": "1"}).status_code == 201
    with pytest.raises(IntegrityError):  # межа повернення
        old_cycle()


def test_only_unique_violation_means_busy_machine(client, monkeypatch):
    """Попередня версія видавала будь-яке порушене обмеження за 409 machine_busy (дослід rollback)."""
    from web.backend import cycles

    monkeypatch.setattr(cycles, "cycle_power", lambda *_: 0)  # порушує CHECK, а не унікальність
    refused = book(client, body={"machine_id": "1"})
    assert refused.status_code == 500, refused.text
    assert sql("SELECT count(*) AS n FROM cycle")[0].n == 0


# ---------- О6.3 ----------

def test_ready_reports_database_and_draining(client, monkeypatch):
    from sqlalchemy.exc import OperationalError
    from web.backend import db, drain

    assert client.get("/ready").json()["status"] == "ready"

    class Broken:
        def connect(self):
            raise OperationalError("SELECT 1", {}, psycopg.OperationalError("down"))

    with monkeypatch.context() as m:
        m.setattr(db, "engine", Broken())
        reply = client.get("/ready")
        assert (reply.status_code, reply.json()["reason"]) == (503, "database_unavailable")
        assert client.get("/health").status_code == 200

    monkeypatch.setattr(drain, "_draining", threading.Event())
    assert drain.begin() is True and drain.begin() is False
    reply = client.get("/ready")
    assert (reply.status_code, reply.json()["reason"]) == (503, "draining")
    assert reply.headers["connection"] == "close" and reply.headers["retry-after"] == "1"
    assert client.get("/health").status_code == 200  # живий, хоч і завершується


def test_draining_gateway_refuses_before_using_ticket(client, monkeypatch):
    from starlette.testclient import WebSocketDenialResponse
    from web.backend import drain, ws

    monkeypatch.setattr(drain, "_draining", threading.Event())
    drain.begin()
    monkeypatch.setattr(ws, "authenticate_ticket", lambda _: pytest.fail("квиток використано"))
    with pytest.raises(WebSocketDenialResponse) as refused:
        with client.websocket_connect("/v1/ws?ticket=x", headers={"Origin": "http://localhost:8083"}):
            pass
    assert refused.value.status_code == 503


# ---------- Д6.3 ----------

def test_flag_client_keeps_last_value(monkeypatch):
    from web.backend import flags

    monkeypatch.setattr(flags, "_values", {})
    monkeypatch.setattr(flags, "_available", None)
    request = httpx.Request("GET", "http://flags/flags")

    def answer(response):
        def get(*_, **__):
            if isinstance(response, Exception):
                raise response
            return response
        monkeypatch.setattr(flags.httpx, "get", get)
        flags.refresh()
        return flags.enabled("program_power")

    ok = lambda value: httpx.Response(200, json={"flags": {"program_power": {"enabled": value}}}, request=request)
    assert answer(httpx.ConnectError("down")) is False      # ще не було жодного значення
    assert answer(ok(True)) is True
    assert answer(httpx.ConnectError("down")) is True       # сервіс зник - діє останнє
    assert answer(httpx.Response(200, json=[], request=request)) is True   # зіпсована відповідь
    assert answer(httpx.Response(500, request=request)) is True
    assert answer(ok(False)) is False


def test_flag_server_stores_value_and_is_read_only(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from web.backend import flags_server

    monkeypatch.setattr(flags_server, "FLAGS_FILE", tmp_path / "flags.json")
    http = TestClient(flags_server.app)
    assert http.get("/flags").json()["flags"]["program_power"]["enabled"] is False
    flags_server.main(["set", "program_power", "on"])
    assert http.get("/flags").json()["flags"]["program_power"]["enabled"] is True
    assert json.loads((tmp_path / "flags.json").read_text(encoding="utf-8"))["program_power"]["enabled"] is True
    assert http.post("/flags", json={}).status_code == 405
    with pytest.raises(SystemExit):
        flags_server.main(["set", "no_such_flag", "on"])
