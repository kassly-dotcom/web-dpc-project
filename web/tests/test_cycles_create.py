
"""Tests for POST /v1/cycles — machine booking."""

import os
os.environ.setdefault("JWT_SECRET", "test-secret-for-booking-tests-2026-secure")
import uuid
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import pytest

TEST_DB = os.getenv("TEST_DATABASE_URL")

pytestmark = pytest.mark.skipif(
    not TEST_DB,
    reason="TEST_DATABASE_URL is not set",
)

if TEST_DB:
    sep = "&" if "?" in TEST_DB else "?"
    os.environ["DATABASE_URL"] = (
        f"{TEST_DB}{sep}options=-csearch_path%3Dlaundry_test%2Cpublic"
    )

MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
SCHEMA_FILES = ["001_create_schema.sql", "003_cycle_list_index.sql", "004_idempotency_key.sql",
                "005_rate_limit.sql", "006_more_programs.sql"]

AUTH_MIGRATIONS = ["007_auth.sql", "008_auth_tokens.sql", "009_login_rate_limit.sql", "010_async_operations.sql", "011_message_quarantine.sql",
                   "016_program_power_expand.sql"]

TEST_DATA = """
INSERT INTO users (id, name, role)
VALUES
    (1, 'Olena', 'student'),
    (2, 'Taras', 'student');

INSERT INTO floor (id, limit_w)
VALUES (1, 10000);

INSERT INTO machine (id, floor_id, kind, power_w)
VALUES
    (1, 1, 'washer', 2000),
    (2, 1, 'dryer', 2000);
"""


@pytest.fixture()
def db():
    from web.backend.db import engine

    with engine.begin() as conn:
        conn.exec_driver_sql(
            "DROP SCHEMA IF EXISTS laundry_test CASCADE"
        )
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

    return TestClient(app)

@pytest.fixture()
def auth_headers(client):
    def get_headers(user_id):
        credentials = {1: ("Olena", "Student123!"), 2: ("Taras", "Student456!")}
        name, password = credentials[user_id]
        response = client.post("/v1/auth/login", json={"name": name, "password": password})
        assert response.status_code == 200, response.text
        return {"Authorization": f"Bearer {response.json()['access_token']}"}
    return get_headers


def test_successful_booking(client, db, auth_headers):
    response = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "machine_id": "1",
            "program": "standard_wash",
        },
    )

    assert response.status_code == 201

    data = response.json()
    assert data["machine_id"] == "1"
    assert data["program"] == "standard_wash"
    assert data["duration_min"] == 60
    assert data["price_kopecks"] == 5000
    assert data["status"] == "held"

    assert response.headers["location"] == f"/v1/cycles/{data['id']}"

    with db.connect() as conn:
        machine = conn.exec_driver_sql(
            "SELECT status FROM machine WHERE id = 1"
        ).first()

    assert machine.status == "reserved"


def test_second_booking_returns_409(client, auth_headers):
    first = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={"machine_id": "1", "program": "standard_wash"},
    )
    assert first.status_code == 201

    second = client.post(
        "/v1/cycles",
        headers={**auth_headers(2), "Idempotency-Key": str(uuid.uuid4())},
        json={"machine_id": "1", "program": "standard_wash"},
    )

    assert second.status_code == 409


def test_unknown_machine_returns_404(client, auth_headers):
    response = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={"machine_id": "999", "program": "standard_wash"},
    )

    assert response.status_code == 404


def test_wrong_machine_kind_returns_409(client, auth_headers):
    response = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={"machine_id": "1", "program": "standard_dry"},
    )

    assert response.status_code == 409


def test_invalid_program_returns_422(client, auth_headers):
    response = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={"machine_id": "1", "program": "turbo_wash"},
    )

    assert response.status_code == 422


def test_extra_field_returns_422(client, auth_headers):
    response = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "machine_id": "1",
            "program": "standard_wash",
            "price": 100,
        },
    )

    assert response.status_code == 422


def test_out_of_service_machine_returns_409(client, db, auth_headers):
    with db.begin() as conn:
        conn.exec_driver_sql(
            "UPDATE machine SET status = 'out_of_service' WHERE id = 1"
        )

    response = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={"machine_id": "1", "program": "standard_wash"},
    )

    assert response.status_code == 409


def test_expired_booking_can_be_replaced(client, db, auth_headers):
    # Создаём первое бронирование.
    first = client.post(
        "/v1/cycles",
        headers={**auth_headers(1), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "machine_id": "1",
            "program": "standard_wash",
        },
    )

    assert first.status_code == 201
    first_id = first.json()["id"]

    # Искусственно делаем срок бронирования истёкшим.
    with db.begin() as conn:
        conn.exec_driver_sql(
            """
            UPDATE cycle
            SET created_at = now() - interval '11 minutes',
                expires_at = now() - interval '1 minute'
            WHERE id = %(cycle_id)s
            """,
            {"cycle_id": first_id},
        )

    # Второй студент пытается забронировать ту же машину.
    second = client.post(
        "/v1/cycles",
        headers={**auth_headers(2), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "machine_id": "1",
            "program": "standard_wash",
        },
    )

    assert second.status_code == 201

    # Старое бронирование должно стать expired.
    with db.connect() as conn:
        old_cycle = conn.exec_driver_sql(
            "SELECT status FROM cycle WHERE id = %(id)s",
            {"id": first_id},
        ).first()

        machine = conn.exec_driver_sql(
            "SELECT status FROM machine WHERE id = 1"
        ).first()

    assert old_cycle.status == "expired"
    assert machine.status == "reserved"
    assert second.json()["status"] == "held"
    assert second.json()["id"] != first_id



def test_concurrent_bookings_only_one_succeeds(client, auth_headers):
    tokens = {1: auth_headers(1), 2: auth_headers(2)}
    def book(user_id):
        return client.post(
            "/v1/cycles",
            headers={**tokens[user_id], "Idempotency-Key": str(uuid.uuid4())},
            json={
                "machine_id": "1",
                "program": "standard_wash",
            },
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(book, 1),
            executor.submit(book, 2),
        ]
        responses = [future.result() for future in futures]

    statuses = sorted(response.status_code for response in responses)

    assert statuses == [201, 409]
