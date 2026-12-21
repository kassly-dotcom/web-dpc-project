from fastapi.testclient import TestClient

from web.backend import simulator_server as simulator


def make_client(tmp_path, monkeypatch):
    monkeypatch.setattr(
        simulator, "DB_PATH",
        str(tmp_path / "simulator.sqlite3")
    )
    monkeypatch.setattr(simulator, "MIN_DELAY_S", 0)
    monkeypatch.setattr(simulator, "MAX_DELAY_S", 0)
    monkeypatch.setattr(simulator, "FAIL_RATE", 0)

    return TestClient(simulator.app)


def payload():
    return {
        "operation_id": "op-1",
        "cycle_id": "cycle-1",
        "machine_id": "1",
        "program": "standard_wash",
        "duration_min": 60,
        "price_kopecks": 5000,
        "power_w": 2000,
    }


def test_repeated_payment_creates_one_effect(tmp_path, monkeypatch):
    client = make_client(tmp_path, monkeypatch)

    headers = {"Idempotency-Key": "op-1"}

    first = client.post("/start", json=payload(), headers=headers)
    second = client.post("/start", json=payload(), headers=headers)

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == second.json()
    assert second.headers["Idempotent-Replayed"] == "true"
    assert first.json()["outcome"] == "succeeded"

    effects = client.get("/effects", params={"operation_id": "op-1"})

    assert effects.json()["count"] == 1


def test_declined_payment_is_remembered(tmp_path, monkeypatch):
    client = make_client(tmp_path, monkeypatch)
    monkeypatch.setattr(simulator, "FAIL_RATE", 1.0)

    headers = {"Idempotency-Key": "op-1"}

    first = client.post("/start", json=payload(), headers=headers)
    second = client.post("/start", json=payload(), headers=headers)

    assert first.json()["outcome"] == "declined"
    assert second.json() == first.json()
    assert second.headers["Idempotent-Replayed"] == "true"

    assert client.get("/effects").json()["count"] == 0


def test_same_key_with_different_body_is_rejected(tmp_path, monkeypatch):
    client = make_client(tmp_path, monkeypatch)

    headers = {"Idempotency-Key": "op-1"}

    first = client.post("/start", json=payload(), headers=headers)
    changed = payload()
    changed["price_kopecks"] = 7000

    second = client.post("/start", json=changed, headers=headers)

    assert first.status_code == 200
    assert second.status_code == 409
    assert client.get("/effects").json()["count"] == 1
