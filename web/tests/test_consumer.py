"""О4.3–О4.4: оброблення подій, відмови та інваріанти."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from .test_client_routes import TEST_DB, client
from .test_operations import booked, start
from .test_simulator import make_client


pytestmark = pytest.mark.skipif(
    not TEST_DB,
    reason="TEST_DATABASE_URL is not set",
)


def engine():
    from web.backend.db import engine
    return engine


def create_event(client, booked):
    response = start(client, booked, str(uuid4()))
    assert response.status_code == 202, response.text

    operation_id = response.json()["id"]

    with engine().connect() as conn:
        row = conn.exec_driver_sql(
            """
            SELECT id, event_type, payload
            FROM outbox_event
            WHERE event_type = 'cycle.start_requested'
              AND payload->>'operation_id' = %s
            """,
            (operation_id,),
        ).first()

    return {
        "id": str(row.id),
        "type": row.event_type,
        "payload": row.payload,
    }


def success(payload):
    return {
        "operation_id": payload["operation_id"],
        "outcome": "succeeded",
        "payment_id": str(uuid4()),
        "effect_id": str(uuid4()),
        "started": True,
    }


def decline(payload):
    return {
        "operation_id": payload["operation_id"],
        "outcome": "declined",
        "reason": "payment_declined",
        "started": False,
    }


def snapshot(event):
    operation_id = event["payload"]["operation_id"]

    with engine().connect() as conn:
        row = conn.exec_driver_sql(
            """
            SELECT o.state,
                   c.status AS cycle_status,
                   c.start_pending,
                   m.status AS machine_status,
                   f.used_w,
                   o.result
            FROM operation o
            JOIN cycle c ON c.id = o.cycle_id
            JOIN machine m ON m.id = c.machine_id
            JOIN floor f ON f.id = m.floor_id
            WHERE o.id = %s
            """,
            (operation_id,),
        ).mappings().one()

        return dict(row)


def count_processed(event):
    with engine().connect() as conn:
        return conn.exec_driver_sql(
            """
            SELECT count(*)
            FROM processed_message
            WHERE event_id = %s
            """,
            (event["id"],),
        ).scalar_one()


def count_notifications(event):
    with engine().connect() as conn:
        return conn.exec_driver_sql(
            """
            SELECT count(*)
            FROM notification
            WHERE operation_id = %s
            """,
            (event["payload"]["operation_id"],),
        ).scalar_one()


def test_success_and_deduplication(client, booked):
    from web.backend.consumer import process_event

    event = create_event(client, booked)

    calls = []

    def external(payload):
        calls.append(payload)
        return success(payload)

    assert process_event(event, external) == "succeeded"
    assert process_event(event, external) == "duplicate"

    state = snapshot(event)

    assert state["state"] == "succeeded"
    assert state["cycle_status"] == "running"
    assert state["machine_status"] == "running"
    assert state["start_pending"] is False
    assert state["used_w"] == 2000

    assert len(calls) == 1
    assert count_processed(event) == 1
    assert count_notifications(event) == 1

    with engine().connect() as conn:
        assert conn.exec_driver_sql(
            """
            SELECT count(*) FROM outbox_event
            WHERE event_type = 'cycle.started'
            """
        ).scalar_one() == 1


def test_declined_payment_releases_power(client, booked):
    from web.backend.consumer import process_event

    event = create_event(client, booked)

    assert process_event(event, decline) == "failed"
    assert process_event(event, decline) == "duplicate"

    state = snapshot(event)

    assert state["state"] == "failed"
    assert state["cycle_status"] == "cancelled"
    assert state["machine_status"] == "available"
    assert state["start_pending"] is False
    assert state["used_w"] == 0
    assert state["result"]["reason"] == "payment_declined"

    assert count_processed(event) == 1
    assert count_notifications(event) == 1


def test_temporary_external_failure(client, booked):
    from web.backend.consumer import process_event
    from web.backend.simulator import TemporaryExternalError

    event = create_event(client, booked)

    def unavailable(payload):
        raise TemporaryExternalError("Temporary outage")

    with pytest.raises(TemporaryExternalError):
        process_event(event, unavailable)

    state = snapshot(event)

    assert state["state"] == "running"
    assert state["start_pending"] is True
    assert state["used_w"] == 2000
    assert count_processed(event) == 0
    assert count_notifications(event) == 0

    assert process_event(event, success) == "succeeded"
    assert count_notifications(event) == 1


def test_recovery_after_external_effect(
    client, booked, tmp_path, monkeypatch
):
    from web.backend import consumer

    event = create_event(client, booked)
    simulator = make_client(tmp_path, monkeypatch)

    def external(payload):
        body = {
            key: payload[key]
            for key in (
                "operation_id",
                "cycle_id",
                "machine_id",
                "program",
                "duration_min",
                "price_kopecks",
                "power_w",
            )
        }

        response = simulator.post(
            "/start",
            json=body,
            headers={
                "Idempotency-Key": body["operation_id"]
            },
        )

        assert response.status_code == 200
        return response.json()

    def crash(place):
        if place == "after_external_before_commit":
            raise RuntimeError("Controlled crash")

    with monkeypatch.context() as patch:
        patch.setattr(consumer, "fault", crash)

        with pytest.raises(RuntimeError, match="Controlled crash"):
            consumer.process_event(event, external)

    assert simulator.get("/effects").json()["count"] == 1
    assert snapshot(event)["state"] == "running"
    assert count_processed(event) == 0
    assert count_notifications(event) == 0

    assert consumer.process_event(event, external) == "succeeded"

    assert simulator.get("/effects").json()["count"] == 1
    assert count_processed(event) == 1
    assert count_notifications(event) == 1


def test_ten_concurrent_starts_respect_power_limit(client, booked):
    with engine().begin() as conn:
        conn.exec_driver_sql(
            """
            INSERT INTO machine
                (id, floor_id, kind, power_w, status)
            SELECT n, 1, 'washer', 2000, 'available'
            FROM generate_series(3, 11) AS n
            """
        )

    cycle_ids = [booked]

    for machine_id in range(3, 12):
        response = client.post(
            "/v1/cycles",
            headers={
                **client.auth_headers["1"],
                "Idempotency-Key": str(uuid4()),
            },
            json={
                "machine_id": str(machine_id),
                "program": "standard_wash",
            },
        )

        assert response.status_code == 201
        cycle_ids.append(response.json()["id"])

    with ThreadPoolExecutor(max_workers=10) as pool:
        responses = list(
            pool.map(
                lambda cycle_id: start(
                    client, cycle_id, str(uuid4())
                ),
                cycle_ids,
            )
        )

    assert sum(r.status_code == 202 for r in responses) == 5
    assert sum(r.status_code == 409 for r in responses) == 5

    with engine().connect() as conn:
        assert conn.exec_driver_sql(
            "SELECT used_w FROM floor WHERE id = 1"
        ).scalar_one() == 10000

        assert conn.exec_driver_sql(
            "SELECT count(*) FROM operation"
        ).scalar_one() == 5


def test_cycle_completion_releases_power_once(client, booked):
    from web.backend.consumer import process_event
    from web.backend.completion import finish_due_cycles

    event = create_event(client, booked)

    assert process_event(event, success) == "succeeded"

    with engine().begin() as conn:
        conn.exec_driver_sql(
            """
            UPDATE cycle
            SET started_at = now() - interval '2 hours'
            WHERE id = %s
            """,
            (int(booked),),
        )

    assert finish_due_cycles() == 1
    assert finish_due_cycles() == 0

    state = snapshot(event)

    assert state["cycle_status"] == "done"
    assert state["machine_status"] == "available"
    assert state["used_w"] == 0
    assert count_notifications(event) == 2

    with engine().connect() as conn:
        assert conn.exec_driver_sql(
            """
            SELECT count(*) FROM outbox_event
            WHERE event_type = 'cycle.finished'
            """
        ).scalar_one() == 1
