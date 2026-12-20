"""Д3.4. Дослідження повільного приймача."""

import math
import time
import uuid
from collections import Counter
from datetime import datetime

import httpx

BASE = "http://127.0.0.1:8000"
REQUESTS = 60
RATE = 4

headers = {"Authorization": "Bearer dev-token"}

statuses = Counter()
accepted = []
final_states = Counter()
latencies = []

with httpx.Client(
    base_url=BASE,
    headers=headers,
    timeout=15,
) as client:

    started = time.perf_counter()

    # Подаємо запити з однаковою інтенсивністю.
    for i in range(REQUESTS):
        target = started + i / RATE

        time.sleep(max(0, target - time.perf_counter()))

        response = client.post(
            "/v1/cycle-starts",
            json={
                "cycle_id": str(uuid.uuid4()),
                "machine_id": str(
                    uuid.uuid4().int % 10**17 + 1
                ),
                "floor_id": "3",
                "power_w": 2000,
            },
        )

        statuses[response.status_code] += 1

        if response.status_code == 202:
            accepted.append(response.json()["id"])

        elif response.status_code == 429:
            assert "Retry-After" in response.headers

        else:
            raise RuntimeError(
                f"Unexpected response: {response.status_code}"
            )

    # Очікуємо завершення всіх прийнятих запитів.
    pending = set(accepted)
    deadline = time.perf_counter() + 180

    while pending:
        if time.perf_counter() > deadline:
            raise RuntimeError("Jobs did not finish in time")

        for job_id in list(pending):

            response = client.get(
                f"/v1/cycle-starts/{job_id}"
            )

            response.raise_for_status()
            job = response.json()

            if job["state"] in {"done", "rejected", "failed"}:

                final_states[job["state"]] += 1
                pending.remove(job_id)

                if job["state"] == "done":

                    received = datetime.fromisoformat(
                        job["received_at"]
                    )

                    finished = datetime.fromisoformat(
                        job["finished_at"]
                    )

                    latencies.append(
                        (finished - received).total_seconds()
                        * 1000
                    )

        time.sleep(0.2)

    elapsed = time.perf_counter() - started

    latencies.sort()

    p95 = (
        latencies[math.ceil(0.95 * len(latencies)) - 1]
        if latencies else None
    )

    metrics = client.get("/metrics").json()

    throughput = final_states["done"] / elapsed
    rejected_share = statuses[429] / REQUESTS * 100

    print("HTTP responses:", dict(statuses))
    print("Final states:", dict(final_states))
    print("Throughput:", round(throughput, 2), "jobs/s")
    print("P95 execution:", p95, "ms")
    print("429 share:", round(rejected_share, 2), "%")
    print("Queue peak:", metrics["queue"]["max_depth"])
    print("Ray peak:", metrics["ray_in_flight_peak"])
    print("Ray limit:", metrics["ray_in_flight_limit"])

    assert metrics["ray_in_flight_peak"] <= \
        metrics["ray_in_flight_limit"]

    assert metrics["queue"]["max_depth"] <= \
        metrics["queue_capacity"]

    assert final_states["failed"] == 0
    assert final_states["rejected"] == 0

    print("D3.4: PASSED")