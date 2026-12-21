"""О4.4: наскрізна перевірка відновлення після керованих відмов."""

import json
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import httpx
import psycopg
from psycopg.rows import dict_row


API = "http://localhost:8080"
SIMULATOR = "http://localhost:8084"
DATABASE = "postgresql://app:app@localhost:5434/laundry_web"

RESULT_FILE = Path("web/results/lr4/recovery.json")


def docker(*args, env=None):
    return subprocess.check_output(
        ["docker", "compose", *args],
        text=True,
        env=env,
    ).strip()


def restarts(service):
    container = docker("ps", "-q", service)
    return int(subprocess.check_output(
        ["docker", "inspect", "--format", "{{.RestartCount}}", container],
        text=True,
    ).strip())


def wait_for(check, timeout=120):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        result = check()

        if result:
            return result

        time.sleep(1)

    raise TimeoutError("Condition was not satisfied")


def healthy(url):
    try:
        return httpx.get(url, timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


def set_failure_rate(rate):
    env = dict(os.environ, WEB_PAYMENT_FAIL_RATE=str(rate))

    docker(
        "up", "-d", "--no-deps", "--force-recreate",
        "simulator", env=env,
    )

    wait_for(lambda: healthy(SIMULATOR + "/health"))


def create_machine(conn):
    # Окремий тестовий поверх із дозволеним часом запуску.
    zones = [
        "UTC",
        "Pacific/Honolulu",
        "Asia/Tokyo",
        "America/New_York",
    ]

    zone = next(
        z for z in zones
        if 8 <= datetime.now(ZoneInfo(z)).hour <= 19
    )

    floor_id = conn.execute(
        """
        INSERT INTO floor (limit_w, timezone)
        VALUES (10000, %s)
        RETURNING id
        """,
        (zone,),
    ).fetchone()["id"]

    machine_id = conn.execute(
        """
        INSERT INTO machine (floor_id, kind, power_w)
        VALUES (%s, 'washer', 2000)
        RETURNING id
        """,
        (floor_id,),
    ).fetchone()["id"]

    return floor_id, machine_id


def run_case(conn, client, expected, inject_faults=False):
    floor_id, machine_id = create_machine(conn)

    booking = client.post(
        API + "/v1/cycles",
        headers={"Idempotency-Key": str(uuid4())},
        json={
            "machine_id": str(machine_id),
            "program": "standard_wash",
        },
    )

    assert booking.status_code == 201, booking.text
    cycle_id = booking.json()["id"]

    # Чекаємо публікації cycle.held перед керованою відмовою.
    wait_for(lambda: conn.execute(
        """
        SELECT published_at IS NOT NULL AS ready
        FROM outbox_event
        WHERE entity_id = %s AND event_type = 'cycle.held'
        """,
        (cycle_id,),
    ).fetchone()["ready"])

    before = {
        service: restarts(service)
        for service in ["outbox-publisher", "cycle-consumer"]
    }

    if inject_faults:
        docker(
            "exec", "-T", "outbox-publisher",
            "touch", "/faults/publisher_before_send",
        )

        docker(
            "exec", "-T", "cycle-consumer",
            "touch", "/faults/after_external_before_commit",
        )

    key = str(uuid4())

    response = client.post(
        API + f"/v1/cycles/{cycle_id}/starts",
        headers={"Idempotency-Key": key},
    )

    assert response.status_code == 202, response.text

    operation_id = response.json()["id"]
    location = response.headers["Location"]

    print("Operation:", operation_id, flush=True)

    def final_state():
        status = client.get(API + location)
        status.raise_for_status()
        data = status.json()

        if data["state"] in {"succeeded", "failed"}:
            return data

        return None

    operation = wait_for(final_state)

    assert operation["state"] == expected, operation

    repeated = client.post(
        API + f"/v1/cycles/{cycle_id}/starts",
        headers={"Idempotency-Key": key},
    )

    assert repeated.json()["id"] == operation_id

    effects = httpx.get(
        SIMULATOR + "/effects",
        params={"operation_id": operation_id},
        timeout=10,
    ).json()["count"]

    notifications = conn.execute(
        """
        SELECT count(*) AS n
        FROM notification
        WHERE operation_id = %s
        """,
        (operation_id,),
    ).fetchone()["n"]

    event = conn.execute(
        """
        SELECT id, published_at
        FROM outbox_event
        WHERE entity_id = %s
          AND event_type = 'cycle.start_requested'
        """,
        (cycle_id,),
    ).fetchone()

    processed = conn.execute(
        """
        SELECT count(*) AS n
        FROM processed_message
        WHERE event_id = %s
        """,
        (event["id"],),
    ).fetchone()["n"]

    cycle = conn.execute(
        """
        SELECT c.status, f.used_w, m.status AS machine_status
        FROM cycle c
        JOIN machine m ON m.id = c.machine_id
        JOIN floor f ON f.id = m.floor_id
        WHERE c.id = %s
        """,
        (cycle_id,),
    ).fetchone()

    started_events = conn.execute(
        """
        SELECT count(*) AS n
        FROM outbox_event
        WHERE entity_id = %s
          AND event_type = 'cycle.started'
        """,
        (cycle_id,),
    ).fetchone()["n"]

    after = {
        service: restarts(service)
        for service in before
    }

    success = expected == "succeeded"

    assert effects == (1 if success else 0)
    assert notifications == 1
    assert processed == 1
    assert event["published_at"] is not None
    assert started_events == (1 if success else 0)
    assert cycle["status"] == (
        "running" if success else "cancelled"
    )
    assert cycle["used_w"] == (2000 if success else 0)

    if inject_faults:
        assert after["outbox-publisher"] > before["outbox-publisher"]
        assert after["cycle-consumer"] > before["cycle-consumer"]

    result = {
        "operation_id": operation_id,
        "event_id": str(event["id"]),
        "state": operation["state"],
        "operation_result": operation["result"],
        "external_effects": effects,
        "notifications": notifications,
        "processed_messages": processed,
        "cycle_started_events": started_events,
        "cycle_status": cycle["status"],
        "machine_status": cycle["machine_status"],
        "floor_used_w": cycle["used_w"],
        "publisher_restarts": (
            after["outbox-publisher"] - before["outbox-publisher"]
        ),
        "consumer_restarts": (
            after["cycle-consumer"] - before["cycle-consumer"]
        ),
    }

    print(json.dumps(result, indent=2, ensure_ascii=False))
    return result


def main():
    wait_for(lambda: healthy(API + "/health"))
    wait_for(lambda: healthy(SIMULATOR + "/health"))

    with psycopg.connect(
        DATABASE, autocommit=True, row_factory=dict_row
    ) as conn, httpx.Client(timeout=15) as client:

        login = client.post(
            API + "/v1/auth/login",
            json={
                "name": "Student 1",
                "password": "Student123!",
            },
        )

        assert login.status_code == 200, login.text

        client.headers.update({
            "Authorization": "Bearer " + login.json()["access_token"]
        })

        try:
            print("CASE 1: SUCCESS WITH TWO CONTROLLED CRASHES")

            set_failure_rate(0)

            success = run_case(
                conn, client, "succeeded", inject_faults=True
            )

            print("CASE 2: PAYMENT DECLINED")

            set_failure_rate(1)

            declined = run_case(conn, client, "failed")

            report = {
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "success_with_recovery": success,
                "payment_declined": declined,
            }

            RESULT_FILE.write_text(
                json.dumps(report, indent=2, ensure_ascii=False) + "\n"
            )

            print("O4.4: ALL CHECKS PASSED")
            print("Results:", RESULT_FILE)

        finally:
            # Повертаємо передбачені карткою 10% відмов.
            set_failure_rate(0.1)


if __name__ == "__main__":
    main()
