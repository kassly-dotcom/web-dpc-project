"""О4.1. Перевірка асинхронного запуску циклів."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from .test_client_routes import client, TEST_DB


pytestmark = pytest.mark.skipif(
    not TEST_DB,
    reason="TEST_DATABASE_URL is not set",
)


@pytest.fixture()
def booked(client, monkeypatch):
    from web.backend import operations

    # Тести не залежать від поточного часу доби.
    monkeypatch.setattr(
        operations,
        "_within_quiet_hours",
        lambda *args: True,
    )

    response = client.post(
        "/v1/cycles",
        headers={
            **client.auth_headers["1"],
            "Idempotency-Key": str(uuid4()),
        },
        json={
            "machine_id": "1",
            "program": "standard_wash",
        },
    )

    assert response.status_code == 201, response.text

    return response.json()["id"]


def start(client, cycle_id, key):
    return client.post(
        f"/v1/cycles/{cycle_id}/starts",
        headers={
            **client.auth_headers["1"],
            "Idempotency-Key": key,
        },
    )


def test_operation_created(client, booked):
    response = start(client, booked, str(uuid4()))

    assert response.status_code == 202, response.text
    assert response.headers["Retry-After"] == "1"
    assert response.json()["state"] == "pending"
    assert response.json()["version"] == 1

    location = response.headers["Location"]

    result = client.get(
        location,
        headers=client.auth_headers["1"],
    )

    assert result.status_code == 200
    assert result.json()["id"] == response.json()["id"]


def test_same_key_returns_same_operation(client, booked):
    from web.backend.db import engine

    key = str(uuid4())

    first = start(client, booked, key)
    second = start(client, booked, key)

    assert first.status_code == second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert second.headers["Idempotent-Replayed"] == "true"

    with engine.connect() as conn:
        assert conn.exec_driver_sql(
            "SELECT count(*) FROM operation"
        ).scalar_one() == 1

        assert conn.exec_driver_sql(
            """
            SELECT count(*) FROM outbox_event
            WHERE event_type = 'cycle.start_requested'
            """
        ).scalar_one() == 1


def test_operation_is_private(client, booked):
    created = start(client, booked, str(uuid4()))

    response = client.get(
        created.headers["Location"],
        headers=client.auth_headers["2"],
    )

    assert response.status_code == 404


def test_foreign_cycle_cannot_be_started(client, booked):
    response = client.post(
        f"/v1/cycles/{booked}/starts",
        headers={
            **client.auth_headers["2"],
            "Idempotency-Key": str(uuid4()),
        },
    )

    assert response.status_code == 404


def test_start_requires_key(client, booked):
    response = client.post(
        f"/v1/cycles/{booked}/starts",
        headers=client.auth_headers["1"],
    )

    assert response.status_code == 400


def test_different_key_cannot_start_twice(client, booked):
    assert start(
        client, booked, str(uuid4())
    ).status_code == 202

    assert start(
        client, booked, str(uuid4())
    ).status_code == 409


def test_pending_cycle_cannot_be_cancelled(client, booked):
    assert start(
        client, booked, str(uuid4())
    ).status_code == 202

    response = client.post(
        f"/v1/cycles/{booked}/cancel",
        headers=client.auth_headers["1"],
    )

    assert response.status_code == 409


def test_concurrent_repeats(client, booked):
    from web.backend.db import engine

    key = str(uuid4())

    with ThreadPoolExecutor(max_workers=5) as pool:
        responses = list(
            pool.map(
                lambda _: start(client, booked, key),
                range(5),
            )
        )

    assert all(r.status_code == 202 for r in responses)
    assert len({r.json()["id"] for r in responses}) == 1

    with engine.connect() as conn:
        assert conn.exec_driver_sql(
            "SELECT count(*) FROM operation"
        ).scalar_one() == 1

        assert conn.exec_driver_sql(
            """
            SELECT count(*) FROM outbox_event
            WHERE event_type = 'cycle.start_requested'
            """
        ).scalar_one() == 1


def test_quiet_hours():
    from web.backend.operations import _within_quiet_hours

    assert _within_quiet_hours(
        datetime(2026, 12, 20, 22, 0, tzinfo=timezone.utc),
        60,
        "UTC",
    )

    assert not _within_quiet_hours(
        datetime(2026, 12, 20, 22, 30, tzinfo=timezone.utc),
        60,
        "UTC",
    )