"""О1.6. GET /health, X-Request-ID і рядок журналу JSON.

Ці тести не потребують бази: /health до неї не звертається, а для помилки
використовується маршрут, якого немає. Запуск: python -m pytest web/tests -q
"""

import json

import pytest
from fastapi.testclient import TestClient

from web.backend import jsonlog
from web.backend.main import app


@pytest.fixture()
def client():
    return TestClient(app)


def log_lines(capsys) -> list[dict]:
    out = capsys.readouterr().out
    return [json.loads(line) for line in out.splitlines() if line.startswith("{")]


def test_health_reports_instance_without_db(client, monkeypatch):
    monkeypatch.setattr("web.backend.main.INSTANCE", "app-b")
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "instance": "app-b"}


def test_every_response_has_request_id(client):
    ok = client.get("/health")
    missing = client.get("/no-such-route")
    assert ok.headers["X-Request-ID"]
    assert missing.headers["X-Request-ID"]
    assert ok.headers["X-Request-ID"] != missing.headers["X-Request-ID"]


def test_incoming_request_id_is_kept(client):
    r = client.get("/health", headers={"X-Request-ID": "nginx-req-42"})
    assert r.headers["X-Request-ID"] == "nginx-req-42"


def test_unsafe_request_id_is_replaced(client):
    r = client.get("/health", headers={"X-Request-ID": "bad id\twith spaces"})
    assert r.headers["X-Request-ID"] != "bad id\twith spaces"
    assert len(r.headers["X-Request-ID"]) == 36  # UUID


def test_problem_body_carries_same_request_id(client):
    r = client.get("/no-such-route", headers={"X-Request-ID": "trace-404"})
    assert r.status_code == 404
    assert r.headers["content-type"].startswith("application/problem+json")
    assert r.json()["request_id"] == "trace-404"


def test_log_line_fields(client, capsys, monkeypatch):
    monkeypatch.setattr(jsonlog, "INSTANCE", "app-a")
    capsys.readouterr()
    client.get("/health", headers={"X-Request-ID": "log-check-1"})
    line = next(l for l in log_lines(capsys) if l.get("request_id") == "log-check-1")
    assert line["event"] == "http.request"
    assert line["instance"] == "app-a"
    assert line["method"] == "GET"
    assert line["route"] == "/health"
    assert line["status"] == 200
    assert isinstance(line["duration_ms"], (int, float))
    assert line["time"].endswith("Z")


def test_log_uses_route_template_not_url(client, capsys):
    capsys.readouterr()
    client.get("/v1/cycles/12345", headers={"X-Request-ID": "tmpl-1"})
    line = next(l for l in log_lines(capsys) if l.get("request_id") == "tmpl-1")
    assert line["route"] == "/v1/cycles/{cycle_id}"


def test_secrets_are_not_logged(client, capsys):
    capsys.readouterr()
    client.get(
        "/health?token=SECRET-QUERY",
        headers={"Authorization": "Bearer SECRET-TOKEN", "X-Request-ID": "secret-1",
                 "Cookie": "session=SECRET-COOKIE"},
    )
    out = capsys.readouterr().out
    assert "secret-1" in out
    assert "SECRET" not in out


def test_cors_allows_only_listed_origin(client):
    allowed = client.options("/v1/cycles", headers={
        "Origin": "http://localhost:8083",
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "content-type,x-user-id",
    })
    assert allowed.headers["access-control-allow-origin"] == "http://localhost:8083"
    assert "x-request-id" in allowed.headers  # preflight теж проходить через middleware О1.6

    other = client.options("/v1/cycles", headers={
        "Origin": "https://evil.example",
        "Access-Control-Request-Method": "POST",
    })
    assert "access-control-allow-origin" not in other.headers
