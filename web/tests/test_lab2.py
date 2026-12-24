"""ЛР2. Конкуренція та повторення запитів: О2.1, О2.2, О2.3, Д2.1, Д2.2, Д2.4, Д2.5, Д2.6.

Як і тести ЛР1, працюють в окремій схемі laundry_test (потрібен TEST_DATABASE_URL):
    TEST_DATABASE_URL="postgresql+psycopg://app:app@localhost:5434/laundry_web" python -m pytest web/tests -q
Справжній дослід через nginx і два екземпляри - web/tools/lab2.py (README, ЛР2).
"""

import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

TEST_DB = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not TEST_DB, reason="TEST_DATABASE_URL is not set")

if TEST_DB:
    sep = "&" if "?" in TEST_DB else "?"
    os.environ["DATABASE_URL"] = f"{TEST_DB}{sep}options=-csearch_path%3Dlaundry_test%2Cpublic"

MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
SCHEMA_FILES = ["001_create_schema.sql", "003_cycle_list_index.sql", "004_idempotency_key.sql",
                "005_rate_limit.sql", "006_more_programs.sql"]
AUTH_MIGRATIONS = ["007_auth.sql", "008_auth_tokens.sql", "009_login_rate_limit.sql", "010_async_operations.sql", "011_message_quarantine.sql",
                   "016_program_power_expand.sql"]

TEST_DATA = """
INSERT INTO users (id, name, role) VALUES (1, 'Olena', 'student'), (2, 'Taras', 'student');
INSERT INTO floor (id, limit_w) VALUES (1, 10000);
INSERT INTO machine (id, floor_id, kind, power_w) VALUES
    (1, 1, 'washer', 2000), (2, 1, 'dryer', 2000), (3, 1, 'washer', 2000);
"""

WASH = {"machine_id": "1", "program": "standard_wash"}


@pytest.fixture()
def db():
    from web.backend.db import engine

    with engine.begin() as conn:
        conn.exec_driver_sql("DROP SCHEMA IF EXISTS laundry_test CASCADE")
        conn.exec_driver_sql("CREATE SCHEMA laundry_test")
        conn.exec_driver_sql("SET search_path TO laundry_test, public")
        for name in SCHEMA_FILES:
            conn.exec_driver_sql((MIGRATIONS / name).read_text(encoding="utf-8"))
        conn.exec_driver_sql(TEST_DATA)
        for name in AUTH_MIGRATIONS:
            conn.exec_driver_sql((MIGRATIONS / name).read_text(encoding="utf-8"))
    yield engine


@pytest.fixture()
def client(db):
    from fastapi.testclient import TestClient
    from web.backend.main import app

    test_client = TestClient(app)
    test_client.auth_headers = {}
    for user_id, (name, password) in {
        "1": ("Olena", "Student123!"), "2": ("Taras", "Student456!")
    }.items():
        login = test_client.post("/v1/auth/login", json={"name": name, "password": password})
        assert login.status_code == 200, login.text
        test_client.auth_headers[user_id] = {"Authorization": f"Bearer {login.json()['access_token']}"}
    return test_client


def book(client, user="1", key=None, body=None):
    headers = {**client.auth_headers[str(user)], "Idempotency-Key": key or str(uuid.uuid4())}
    return client.post("/v1/cycles", headers=headers, json=body or WASH)


def scalar(db, sql, **params):
    with db.connect() as conn:
        return conn.exec_driver_sql(sql, params).scalar()


def active_cycles(db, machine_id=1):
    return scalar(db, "SELECT count(*) FROM cycle WHERE machine_id = %(m)s AND status IN ('held', 'running')",
                  m=machine_id)


# ---------- О2.1 + Д2.2. Інваріант «машина в одному циклі» за одночасних запитів ----------

@pytest.mark.parametrize("mode", ["lock", "conditional"])
def test_concurrent_bookings_one_machine_one_cycle(client, db, monkeypatch, mode):
    from web.backend import cycles
    monkeypatch.setattr(cycles, "BOOKING_MODE", mode)

    with ThreadPoolExecutor(max_workers=12) as pool:
        codes = list(pool.map(lambda i: book(client, user=str(1 + i % 2)).status_code, range(12)))

    assert codes.count(201) == 1
    assert codes.count(409) == 11
    assert active_cycles(db) == 1
    assert scalar(db, "SELECT status FROM machine WHERE id = 1") == "reserved"


@pytest.mark.parametrize("mode", ["lock", "conditional"])
def test_both_modes_keep_lr1_rules(client, monkeypatch, mode):
    from web.backend import cycles
    monkeypatch.setattr(cycles, "BOOKING_MODE", mode)

    assert book(client, body={"machine_id": "999", "program": "standard_wash"}).status_code == 404
    mismatch = book(client, body={"machine_id": "2", "program": "standard_wash"})
    assert mismatch.status_code == 409
    assert mismatch.json()["code"] == "program_machine_mismatch"


# ---------- О2.2. Ключ ідемпотентності ----------

def test_key_is_required(client, db):
    r = client.post("/v1/cycles", headers=client.auth_headers["1"], json=WASH)
    assert r.status_code == 400
    assert r.json()["code"] == "idempotency_key_required"
    assert active_cycles(db) == 0


def test_repeat_with_same_key_returns_same_response_once(client, db):
    first = book(client, key="k-1")
    again = book(client, key="k-1")

    assert first.status_code == again.status_code == 201
    assert again.json() == first.json()
    assert again.headers["Location"] == first.headers["Location"]
    assert again.headers["Idempotent-Replayed"] == "true"
    assert scalar(db, "SELECT count(*) FROM cycle") == 1


def test_field_order_does_not_change_fingerprint(client):
    first = book(client, key="k-order", body={"machine_id": "1", "program": "standard_wash"})
    again = book(client, key="k-order", body={"program": "standard_wash", "machine_id": "1"})
    assert again.status_code == 201
    assert again.json()["id"] == first.json()["id"]


def test_same_key_other_body_is_422(client, db):
    book(client, key="k-2")
    other = book(client, key="k-2", body={"machine_id": "3", "program": "standard_wash"})
    assert other.status_code == 422
    assert other.json()["code"] == "idempotency_key_reused"
    assert active_cycles(db, 3) == 0


def test_key_scope_is_per_user(client, db):
    assert book(client, user="1", key="shared").status_code == 201
    second = book(client, user="2", key="shared", body={"machine_id": "3", "program": "standard_wash"})
    assert second.status_code == 201  # той самий ключ іншого користувача - інший намір


def test_domain_refusal_is_stored(client, db):
    """409 за першої спроби повторюється тим самим 409, навіть коли машина вже звільнилася."""
    owner = book(client, user="1")
    refused = book(client, user="2", key="late")
    assert refused.status_code == 409

    cancel = client.post(f"{owner.headers['Location']}/cancel", headers=client.auth_headers["1"])
    assert cancel.status_code == 200

    again = book(client, user="2", key="late")
    assert again.status_code == 409
    assert again.json()["code"] == "machine_busy"
    assert again.headers["Idempotent-Replayed"] == "true"


def test_concurrent_repeats_of_one_key_make_one_cycle(client, db):
    with ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda _: book(client, key="burst"), range(8)))

    assert {r.status_code for r in replies} == {201}
    assert len({r.json()["id"] for r in replies}) == 1
    assert scalar(db, "SELECT count(*) FROM cycle") == 1


def test_key_still_in_progress_is_409(client, db, monkeypatch):
    from web.backend import idempotency
    monkeypatch.setattr(idempotency, "WAIT_MS", 200)

    # Інша «транзакція екземпляра» зайняла ключ і ще не зафіксувалася.
    with db.connect() as other:
        other.exec_driver_sql(
            """INSERT INTO idempotency_key (user_id, operation, idem_key, request_hash, expires_at)
               VALUES (1, 'create_cycle', 'slow', repeat('0', 64), now() + interval '1 hour')""")
        r = book(client, key="slow")
        other.rollback()

    assert r.status_code == 409
    assert r.json()["code"] == "idempotency_in_progress"
    assert r.headers["Retry-After"] == "1"


def test_expired_keys_are_purged_in_batches(client, db):
    from web.backend import idempotency

    with db.begin() as conn:
        conn.exec_driver_sql(
            """INSERT INTO idempotency_key (user_id, operation, idem_key, request_hash, response_status,
                                            response_body, created_at, expires_at)
               SELECT 1, 'create_cycle', 'old-' || g, repeat('0', 64), 201, '{}'::jsonb,
                      now() - interval '3 days', now() - interval '2 days'
               FROM generate_series(1, 25) AS g""")
    book(client, key="fresh")

    with db.connect() as conn:
        assert idempotency.purge_expired(conn, batch=10) == 25
    assert scalar(db, "SELECT count(*) FROM idempotency_key") == 1


def test_expired_key_starts_new_intent(client, db):
    first = book(client, key="ttl")
    with db.begin() as conn:
        conn.exec_driver_sql("UPDATE idempotency_key SET created_at = now() - interval '2 days', "
                             "expires_at = now() - interval '1 day'")
    client.post(f"{first.headers['Location']}/cancel", headers=client.auth_headers["1"])

    again = book(client, key="ttl")
    assert again.status_code == 201
    assert again.json()["id"] != first.json()["id"]


# ---------- О2.3. Відмова після фіксації, до відповіді ----------

class Crash(BaseException):
    """Замість os._exit у тесті: процес «помирає», відповіді клієнт не отримує."""


def test_lost_response_then_retry_returns_stored_result(client, db, monkeypatch, tmp_path):
    from web.backend import faults

    monkeypatch.setattr(faults, "FAULTS", True)
    monkeypatch.setattr(faults, "FAULT_DIR", tmp_path)
    monkeypatch.setattr(faults.os, "_exit", lambda code: (_ for _ in ()).throw(Crash()))
    (tmp_path / "after_commit_before_response").touch()

    with pytest.raises(Crash):
        book(client, key="lost")

    assert not (tmp_path / "after_commit_before_response").exists()  # прапорець одноразовий
    assert scalar(db, "SELECT count(*) FROM cycle") == 1  # зміну вже зафіксовано

    retry = book(client, key="lost")  # «інший екземпляр»: стан лише в базі
    assert retry.status_code == 201
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert scalar(db, "SELECT count(*) FROM cycle") == 1
    assert retry.json()["id"] == str(scalar(db, "SELECT id FROM cycle"))


# ---------- Д2.1. Ліміт частоти ----------

def test_rate_limit_429_for_changing_requests(client, db, monkeypatch):
    from web.backend import ratelimit
    monkeypatch.setattr(ratelimit, "RATE_LIMIT", 3)
    monkeypatch.setattr(ratelimit, "RATE_WINDOW_S", 60)

    codes = [book(client, body={"machine_id": "1", "program": "standard_wash"}).status_code for _ in range(4)]
    assert codes[:3] == [201, 409, 409]
    assert codes[3] == 429

    limited = book(client)
    assert limited.json()["code"] == "rate_limited"
    assert 1 <= int(limited.headers["Retry-After"]) <= 60
    assert client.get("/v1/cycles", headers=client.auth_headers["1"]).status_code == 200  # читання не обмежене
    assert book(client, user="2", body={"machine_id": "3", "program": "standard_wash"}).status_code == 201


def test_rate_counter_is_shared_row_in_database(client, db, monkeypatch):
    """Обидва екземпляри збільшують той самий рядок бази - лічильник не в пам'яті процесу."""
    from web.backend import ratelimit
    monkeypatch.setattr(ratelimit, "RATE_WINDOW_S", 60)
    for _ in range(3):
        book(client)
    assert scalar(db, "SELECT sum(hits) FROM rate_limit_window WHERE user_id = 1") == 3


# ---------- Д2.4. PATCH з If-Match ----------

def test_patch_program_with_if_match(client, db):
    created = book(client)
    url = created.headers["Location"]
    etag = client.get(url, headers=client.auth_headers["1"]).headers["ETag"]
    assert etag == '"1"'

    no_header = client.patch(url, headers=client.auth_headers["1"], json={"program": "quick_wash"})
    assert no_header.status_code == 428

    ok = client.patch(url, headers={**client.auth_headers["1"], "If-Match": etag}, json={"program": "quick_wash"})
    assert ok.status_code == 200
    assert ok.headers["ETag"] == '"2"'
    assert ok.json()["program"] == "quick_wash"
    assert ok.json()["duration_min"] == 30
    assert ok.json()["price_kopecks"] == 3000

    stale = client.patch(url, headers={**client.auth_headers["1"], "If-Match": etag}, json={"program": "standard_wash"})
    assert stale.status_code == 412
    assert stale.headers["ETag"] == '"2"'
    assert scalar(db, "SELECT program FROM cycle") == "quick_wash"


def test_patch_rules(client, db):
    url = book(client).headers["Location"]
    wrong_kind = client.patch(url, headers={**client.auth_headers["1"], "If-Match": '"1"'}, json={"program": "quick_dry"})
    assert wrong_kind.status_code == 409
    assert wrong_kind.json()["code"] == "program_machine_mismatch"

    foreign = client.patch(url, headers={**client.auth_headers["2"], "If-Match": '"1"'}, json={"program": "quick_wash"})
    assert foreign.status_code == 404

    weak = client.patch(url, headers={**client.auth_headers["1"], "If-Match": 'W/"1"'}, json={"program": "quick_wash"})
    assert weak.status_code == 412

    client.post(f"{url}/cancel", headers=client.auth_headers["1"])
    late = client.patch(url, headers={**client.auth_headers["1"], "If-Match": '"2"'}, json={"program": "quick_wash"})
    assert late.status_code == 409
    assert late.json()["code"] == "cycle_not_modifiable"


def test_concurrent_patches_one_wins(client, db):
    url = book(client).headers["Location"]
    programs = ["quick_wash", "standard_wash"] * 4

    def patch(program):
        return client.patch(url, headers={**client.auth_headers["1"], "If-Match": '"1"'}, json={"program": program})

    with ThreadPoolExecutor(max_workers=8) as pool:
        codes = [r.status_code for r in pool.map(patch, programs)]
    assert codes.count(200) == 1
    assert codes.count(412) == 7
    assert scalar(db, "SELECT version FROM cycle") == 2


# ---------- Д2.5. Повторне скасування ----------

def test_repeated_cancel_does_not_release_twice(client, db):
    url = book(client, user="1").headers["Location"]

    first = client.post(f"{url}/cancel", headers=client.auth_headers["1"])
    assert first.status_code == 200
    assert first.json()["status"] == "cancelled"
    assert scalar(db, "SELECT status FROM machine WHERE id = 1") == "available"

    # Машину вже взяв інший студент; повторне скасування першого не має її звільнити.
    assert book(client, user="2").status_code == 201
    again = client.post(f"{url}/cancel", headers=client.auth_headers["1"])
    assert again.status_code == 200
    assert again.json() == first.json()
    assert scalar(db, "SELECT status FROM machine WHERE id = 1") == "reserved"
    assert active_cycles(db) == 1


def test_concurrent_cancels_release_once(client, db):
    url = book(client).headers["Location"]
    with ThreadPoolExecutor(max_workers=6) as pool:
        replies = list(pool.map(lambda _: client.post(f"{url}/cancel", headers=client.auth_headers["1"]), range(6)))
    assert {r.status_code for r in replies} == {200}
    assert scalar(db, "SELECT version FROM cycle") == 2  # held -> cancelled рівно один раз


def test_cancel_foreign_or_missing_is_404(client):
    url = book(client, user="1").headers["Location"]
    assert client.post(f"{url}/cancel", headers=client.auth_headers["2"]).status_code == 404
    assert client.post("/v1/cycles/999999/cancel", headers=client.auth_headers["1"]).status_code == 404


# ---------- Д2.6. Межі ресурсів ----------

def test_pool_exhausted_is_503(client, db, monkeypatch):
    from web.backend import db as dbmod
    small = dbmod.make_engine(pool_size=1, pool_timeout=0.3)
    monkeypatch.setattr(dbmod, "engine", small)

    with small.connect():  # єдине з'єднання пулу зайняте
        r = client.get("/v1/machines", headers=client.auth_headers["1"])
    small.dispose()

    assert r.status_code == 503
    assert r.json()["code"] == "db_pool_exhausted"
    assert r.headers["Retry-After"] == "1"


def test_statement_timeout_is_503(client, db, monkeypatch):
    from web.backend import db as dbmod
    short = dbmod.make_engine(statement_timeout_ms=300)
    monkeypatch.setattr(dbmod, "engine", short)

    with db.connect() as other:  # інша транзакція тримає рядок машини
        other.exec_driver_sql("SELECT 1 FROM machine WHERE id = 1 FOR UPDATE")
        r = book(client)
        other.rollback()
    short.dispose()

    assert r.status_code == 503
    assert r.json()["code"] == "db_statement_timeout"
    assert active_cycles(db) == 0  # запит скасовано до зміни


def test_request_budget_is_503(client, db, monkeypatch):
    from web.backend import middleware
    monkeypatch.setattr(middleware, "REQUEST_BUDGET_S", 0.3)

    with db.connect() as other:
        other.exec_driver_sql("SELECT 1 FROM machine WHERE id = 1 FOR UPDATE")
        r = book(client)
        other.rollback()

    assert r.status_code == 503
    assert r.json()["code"] == "request_budget_exceeded"
