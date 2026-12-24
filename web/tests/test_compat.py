"""О6.2. Запити й події попередньої версії на новому сервері.

fixtures/lab5 записано зі справжньої попередньої версії (коміт 87bb196):
python web/tools/lab6.py capture. Тест повторює їх на поточному коді й порівнює відповіді.
Правило: код стану, заголовки, поля та їхні типи лишаються, предметні значення однакові;
нове поле у відповіді дозволене, зникле - ні.
"""

import json
from pathlib import Path

import pytest

from .test_client_routes import MIGRATIONS, TEST_DB
from .test_consumer import engine, success
from .test_lab6 import any_hour, flag, sql  # noqa: F401 - фікстури

pytestmark = pytest.mark.skipif(not TEST_DB, reason="TEST_DATABASE_URL is not set")

SAVED = Path(__file__).parent / "fixtures" / "lab5"
REQUESTS = json.loads((SAVED / "requests.json").read_text(encoding="utf-8"))["requests"]
EVENTS = {e["type"]: e for e in json.loads((SAVED / "events.json").read_text(encoding="utf-8"))["events"]}

# Значення, за якими клієнт ухвалює рішення: мають збігтися точно, а не лише за типом.
EXACT = {"program", "duration_min", "price_kopecks", "currency", "status", "version", "code", "type",
         "title", "kind", "power_w", "role", "state", "event_type", "position"}


@pytest.fixture()
def full_schema():
    """Усі міграції до 017 разом із початковими даними, як на стенді."""
    with engine().begin() as conn:
        conn.exec_driver_sql("DROP SCHEMA IF EXISTS laundry_test CASCADE; CREATE SCHEMA laundry_test")
        conn.exec_driver_sql("SET search_path TO laundry_test, public")
        for path in sorted(MIGRATIONS.glob("*.sql")):
            if path.name < "018":
                conn.exec_driver_sql(path.read_text(encoding="utf-8").replace("%", "%%"), ())


def differences(old, new, where="body"):
    """Що з відповіді попередньої версії зникло або змінило зміст."""
    if isinstance(old, dict) and isinstance(new, dict):
        found = []
        for name, value in old.items():
            if name not in new:
                found.append(f"{where}.{name}: зникло")
            elif name in EXACT and not isinstance(value, (dict, list)) and new[name] != value:
                found.append(f"{where}.{name}: {value!r} -> {new[name]!r}")
            else:
                found += differences(value, new[name], f"{where}.{name}")
        return found
    if isinstance(old, list) and isinstance(new, list):
        return differences(old[0], new[0], f"{where}[0]") if old and new else []
    return [] if type(old) is type(new) else [f"{where}: {type(old).__name__} -> {type(new).__name__}"]


def test_difference_rule():
    assert differences({"id": "1", "status": "held"}, {"id": "2", "status": "held", "added": 1}) == []
    assert differences({"id": "1"}, {}) == ["body.id: зникло"]
    assert differences({"id": "1"}, {"id": 1}) == ["body.id: str -> int"]
    assert differences({"items": [{"status": "held"}]}, {"items": [{"status": "done"}]}) != []


@pytest.mark.parametrize("flag_on", [False, True])
def test_saved_client_requests(full_schema, flag, any_hour, flag_on):  # noqa: F811
    from fastapi.testclient import TestClient
    from web.backend.consumer import process_event
    from web.backend.main import app

    flag(flag_on)
    http = TestClient(app)
    token = http.post("/v1/auth/login", json={"name": "Student 1", "password": "Student123!"}).json()["access_token"]
    ids = {"machine": "1"}
    wrong = []
    for saved in REQUESTS:
        name, body = saved["name"], saved["body"]
        if name == "operation":  # на стенді цей крок виконав обробник
            row = sql("SELECT id, event_type, payload FROM outbox_event WHERE event_type = 'cycle.start_requested'")[0]
            process_event({"id": str(row.id), "type": row.event_type, "payload": row.payload}, success)
        if name == "book another":
            ids["machine"] = "2"
        path = saved["path"].format(**ids) if "{" in saved["path"] else saved["path"]
        headers = {k.replace("_", "-"): v.format(**ids) for k, v in saved["headers"].items()}
        if body and "machine_id" in body:
            body = {**body, "machine_id": ids["machine"]}
        reply = http.request(saved["method"], path, json=body, headers={**headers, "Authorization": f"Bearer {token}"})

        old = saved["response"]
        if reply.status_code != old["status"]:
            wrong.append(f"{name}: {old['status']} -> {reply.status_code}")
            continue
        wrong += [f"{name}: зник заголовок {h}" for h in old["headers"] if h not in reply.headers]
        wrong += [f"{name}: {text}" for text in differences(old["body"], reply.json())]
        if name in ("book", "book another"):
            ids["cycle"] = reply.json()["id"]
        if name in ("book", "change"):
            ids["etag"] = reply.headers["etag"]
        if name == "start":
            ids["operation"] = reply.json()["id"]
    assert wrong == []


def old_writer_state(event):
    """Стан бази, який попередня версія лишила разом із подією cycle.start_requested."""
    data = event["data"]
    floor = sql("INSERT INTO floor (limit_w, used_w) VALUES (10000, %s) RETURNING id", (data["power_w"],))[0].id
    machine = sql("INSERT INTO machine (floor_id, kind, power_w, status) VALUES (%s, 'washer', 2000, 'reserved') RETURNING id",
                  (floor,))[0].id
    sql("""INSERT INTO cycle (id, user_id, machine_id, program, duration_min, status, version, price_kopecks, expires_at, start_pending)
           OVERRIDING SYSTEM VALUE VALUES (%s, 1, %s, %s, %s, 'held', %s, %s, now() + interval '10 minutes', true)""",
        (data["cycle_id"], machine, data["program"], data["duration_min"], event["entityversion"], data["price_kopecks"]))
    sql("INSERT INTO operation (id, cycle_id, user_id, idempotency_key) VALUES (%s, %s, 1, 'old')",
        (data["operation_id"], data["cycle_id"]))
    return floor


def envelopes():
    event = EVENTS["cycle.start_requested"]
    # До CloudEvents (ЛР4, перша версія): такі повідомлення ще можуть лежати в карантині.
    early = {"id": event["id"], "type": event["type"], "payload": event["data"]}
    return {"cloudevents": event, "before cloudevents": early}


@pytest.mark.parametrize("kind", ["cloudevents", "before cloudevents"])
def test_saved_event_is_processed_once(full_schema, kind):
    from web.backend.consumer import process_event
    from web.backend.quarantine import decode

    floor = old_writer_state(EVENTS["cycle.start_requested"])
    raw = json.dumps(envelopes()[kind]).encode()
    assert "schema_version" not in raw.decode()
    calls = []

    def external(payload):
        calls.append(payload)
        return success(payload)

    process_event(decode(raw), external)
    process_event(decode(raw), external)  # повторна доставка
    operation = EVENTS["cycle.start_requested"]["data"]["operation_id"]
    assert sql("SELECT state FROM operation WHERE id = %s", (operation,))[0].state == "succeeded"
    assert len(calls) == 1 and calls[0]["power_w"] == 2000
    assert sql("SELECT used_w FROM floor WHERE id = %s", (floor,))[0].used_w == 2000
    assert sql("SELECT count(*) AS n FROM notification WHERE operation_id = %s", (operation,))[0].n == 1


@pytest.mark.parametrize("kind", ["cycle.held", "cycle.started"])
def test_other_saved_events_are_accepted(kind):
    from web.backend.event_format import normalize_event
    assert normalize_event(EVENTS[kind])["payload"]["cycle_id"]


def test_unknown_schema_version_is_not_processed_silently():
    from web.backend.event_format import normalize_event
    event = EVENTS["cycle.start_requested"]
    with pytest.raises(ValueError, match="schema version"):
        normalize_event({**event, "data": {**event["data"], "schema_version": 3}})
    with pytest.raises(ValueError, match="schema version"):
        normalize_event({"id": "1", "type": "cycle.held", "payload": {"schema_version": 3}})


def test_new_events_carry_schema_version(full_schema, flag, any_hour):  # noqa: F811
    from fastapi.testclient import TestClient
    from web.backend.main import app

    http = TestClient(app)
    token = http.post("/v1/auth/login", json={"name": "Student 1", "password": "Student123!"}).json()["access_token"]
    auth = {"Authorization": f"Bearer {token}"}
    cycle = http.post("/v1/cycles", json={"machine_id": "1"}, headers={**auth, "Idempotency-Key": "a"}).json()["id"]
    http.post(f"/v1/cycles/{cycle}/starts", headers={**auth, "Idempotency-Key": "b"})
    rows = sql("SELECT event_type, payload FROM outbox_event")
    assert {r.event_type: r.payload["schema_version"] for r in rows} == {"cycle.held": 2, "cycle.start_requested": 2}
