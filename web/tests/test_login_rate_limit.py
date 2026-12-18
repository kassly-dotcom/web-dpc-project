# Д3.3. Перевірка обмеження спроб входу та тимчасового блокування.

import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

os.environ.setdefault("JWT_SECRET", "test-secret-for-login-tests")

from web.backend.db import get_connection
from web.backend.main import app

class FakeConnection:
    """Імітація запитів до БД для перевірки обмеження входу."""

    def __init__(self):
        self.attempts = {}

    def exec_driver_sql(self, sql, params=None):
        params = params or {}
        name = params.get("name", "")
        result = None

        if "pg_advisory_xact_lock" in sql:
            pass

        elif "SELECT attempts" in sql:
            result = self.attempts.get(name)

        elif "SELECT id, name, role FROM users" in sql:
            if name == "Student 1" and params["password"] == "Student123!":
                result = SimpleNamespace(id=1, name=name, role="user")

        elif "INSERT INTO login_attempts" in sql:
            self.attempts[name] = SimpleNamespace(
                attempts=params["attempts"],
                first_failed_at=params["first"],
                blocked_until=params["blocked"],
            )

        elif "DELETE FROM login_attempts" in sql:
            self.attempts.pop(name, None)

        else:
            raise AssertionError(f"Неочікуваний SQL-запит: {sql}")

        return SimpleNamespace(first=lambda: result)

    def commit(self):
        pass


@pytest.fixture
def login_client():
    db = FakeConnection()

    def test_connection():
        yield db

    app.dependency_overrides[get_connection] = test_connection

    try:
        with TestClient(app) as client:
            yield client, db
    finally:
        app.dependency_overrides.pop(get_connection, None)


def send_login(client, password):
    return client.post(
        "/v1/auth/login",
        json={"name": "Student 1", "password": password},
    )

def test_wrong_password_returns_401(login_client):
    # Неправильний пароль не дозволяє увійти.
    client, _ = login_client

    response = send_login(client, "wrong-password")

    assert response.status_code == 401

def test_five_failed_attempts_block_login(login_client):
    # Після п'яти помилок сервер блокує вхід, навіть із правильним паролем.
    client, _ = login_client

    for _ in range(4):
        assert send_login(client, "wrong-password").status_code == 401

    assert send_login(client, "wrong-password").status_code == 429
    assert send_login(client, "Student123!").status_code == 429

def test_login_after_block_expires(login_client):
    # Після завершення блокування правильний пароль знову працює.
    client, db = login_client

    for _ in range(5):
        send_login(client, "wrong-password")

    attempt = db.attempts["student 1"]

    # Імітуємо завершення двохвилинного блокування.
    attempt.blocked_until = datetime.now(timezone.utc) - timedelta(seconds=1)

    response = send_login(client, "Student123!")

    assert response.status_code == 200
    assert "access_token" in response.json()
    assert "student 1" not in db.attempts