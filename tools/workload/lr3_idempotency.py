"""Д3.3. Перевірка ідемпотентності HTTP API."""

import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import httpx


BASE = "http://127.0.0.1:8000"
KEY = str(uuid.uuid4())

body = {
    "cycle_id": str(uuid.uuid4()),
    "machine_id": str(uuid.uuid4().int % 10**17 + 1),
    "floor_id": "3",
    "power_w": 2000,
}

headers = {
    "Authorization": "Bearer dev-token",
    "Idempotency-Key": KEY,
}

barrier = Barrier(8)

with httpx.Client(
    base_url=BASE,
    headers=headers,
    timeout=15,
) as client:

    before = client.get("/v1/floor-power/3").json()

    def submit(_):
        barrier.wait()
        return client.post("/v1/cycle-starts", json=body)

    # Одночасно надсилаємо вісім однакових запитів.
    with ThreadPoolExecutor(max_workers=8) as executor:
        responses = list(executor.map(submit, range(8)))

    statuses = Counter(r.status_code for r in responses)
    print("Concurrent responses:", dict(statuses))

    assert statuses == {202: 1, 200: 7}

    ids = {r.json()["id"] for r in responses}

    print("Unique request IDs:", len(ids))
    assert len(ids) == 1

    job_id = ids.pop()

    # Повтор того самого запиту.
    repeated = client.post("/v1/cycle-starts", json=body)

    print("Repeated request:", repeated.status_code)

    assert repeated.status_code == 200
    assert repeated.json()["id"] == job_id

    # Той самий ключ, але інше тіло.
    changed = client.post(
        "/v1/cycle-starts",
        json={**body, "power_w": 3000},
    )

    print("Changed body:", changed.status_code)
    assert changed.status_code == 409

    # Очікуємо завершення запиту.
    for _ in range(120):
        result = client.get(
            f"/v1/cycle-starts/{job_id}"
        ).json()

        if result["state"] in {"done", "rejected", "failed"}:
            break

        time.sleep(0.5)

    print("Final state:", result["state"])
    assert result["state"] == "done"

    after = client.get("/v1/floor-power/3").json()

    difference = after["used_w"] - before["used_w"]

    print("Power difference:", difference)
    print("Invariant:", after["invariant_ok"])

    assert difference == 2000
    assert after["invariant_ok"] is True

    print("D3.3: PASSED")