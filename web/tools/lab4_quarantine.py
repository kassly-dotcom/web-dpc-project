"""Д4.4: наскрізна перевірка карантину."""

import json
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg
from psycopg.rows import dict_row

from lab4_recovery import (
    API, SIMULATOR, DATABASE,
    docker, wait_for, healthy,
    create_machine, set_failure_rate,
)


def main():
    set_failure_rate(0)

    try:
        with psycopg.connect(
            DATABASE,
            autocommit=True,
            row_factory=dict_row,
        ) as conn, httpx.Client(timeout=15) as client:

            login = client.post(
                API + "/v1/auth/login",
                json={
                    "name": "Student 1",
                    "password": "Student123!",
                },
            )

            login.raise_for_status()

            client.headers.update({
                "Authorization": "Bearer " + login.json()["access_token"]
            })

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

            print("Stopping simulator...", flush=True)

            docker("stop", "simulator")

            try:
                response = client.post(
                    API + f"/v1/cycles/{cycle_id}/starts",
                    headers={"Idempotency-Key": str(uuid4())},
                )

                assert response.status_code == 202, response.text

                operation_id = response.json()["id"]

                print("Operation:", operation_id, flush=True)

                def quarantined():
                    return conn.execute(
                        """
                        SELECT q.*
                        FROM message_quarantine q
                        JOIN outbox_event e
                            ON q.event_id = e.id::text
                        WHERE e.payload->>'operation_id' = %s
                          AND q.state = 'quarantined'
                        """,
                        (operation_id,),
                    ).fetchone()

                row = wait_for(quarantined, timeout=120)

                assert row["attempts"] == 3

                event_id = row["event_id"]

                print("PASS: Message quarantined")
                print("Attempts:", row["attempts"])
                print("Event ID:", event_id)
                print("Reason:", row["reason"])

            finally:
                docker("start", "simulator")

                wait_for(
                    lambda: healthy(SIMULATOR + "/health")
                )

            print("Replaying original event...")

            print(docker(
                "exec", "-T", "cycle-consumer",
                "python", "-m", "web.backend.quarantine",
                "replay", event_id,
            ))

            restored = conn.execute(
                """
                SELECT state, event_id, attempts
                FROM message_quarantine
                WHERE event_id = %s
                """,
                (event_id,),
            ).fetchone()

            assert restored["state"] == "resolved"
            assert restored["event_id"] == event_id

            operation = client.get(
                API + f"/v1/operations/{operation_id}"
            ).json()

            assert operation["state"] == "succeeded"

            # Повторне відновлення не створює другого ефекту.
            docker(
                "exec", "-T", "cycle-consumer",
                "python", "-m", "web.backend.quarantine",
                "replay", event_id,
            )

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

            assert effects == 1
            assert notifications == 1

            report = {
                "operation_id": operation_id,
                "original_event_id": event_id,
                "replayed_event_id": restored["event_id"],
                "attempts": row["attempts"],
                "quarantine_reason": row["reason"],
                "quarantine_state": restored["state"],
                "operation_state": operation["state"],
                "external_effects": effects,
                "notifications": notifications,
            }

            Path("web/results/lr4").mkdir(
                parents=True, exist_ok=True
            )

            Path("web/results/lr4/quarantine.json").write_text(
                json.dumps(report, indent=2, ensure_ascii=False) + "\n"
            )

            print(json.dumps(report, indent=2, ensure_ascii=False))
            print("D4.4: ALL CHECKS PASSED")

    finally:
        set_failure_rate(0.1)


if __name__ == "__main__":
    main()
