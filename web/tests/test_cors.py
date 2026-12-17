# О3.3. Перевірка CORS: дозволений і заборонений Origin та OPTIONS-запити.

import os

from fastapi.testclient import TestClient

os.environ.setdefault("JWT_SECRET", "test-secret-for-cors-tests")

from web.backend.main import app

client = TestClient(app)

def test_allowed_origin():
    response = client.options(
        "/v1/me",
        headers={
            "Origin": "http://127.0.0.1:8083",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "authorization",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://127.0.0.1:8083"
    assert "authorization" in response.headers["access-control-allow-headers"].lower()

def test_forbidden_origin():
    response = client.options(
        "/v1/me",
        headers={
            "Origin": "http://evil.example",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "authorization",
        },
    )

    assert response.status_code == 400
    assert "access-control-allow-origin" not in response.headers