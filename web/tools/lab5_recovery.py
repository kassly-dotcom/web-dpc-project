"""О5.3, О5.4. Перевірка відновлення сповіщень у браузері."""

import re
import time
from getpass import getpass
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg
from psycopg.rows import dict_row
from playwright.sync_api import sync_playwright, expect

from lab4_recovery import create_machine, DATABASE


password = getpass("Student 1 password: ")

API = "http://localhost:8080"
FRONTEND = "http://localhost:8083"

with httpx.Client(base_url=API, timeout=15) as client:
    login = client.post(
        "/v1/auth/login",
        json={
            "name": "Student 1",
            "password": password,
        },
    )
    login.raise_for_status()

    client.headers["Authorization"] = (
        f"Bearer {login.json()['access_token']}"
    )

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=False)
        page = browser.new_page(
            viewport={"width": 1440, "height": 1000}
        )

        # Тестовий доступ до справжнього WebSocket браузера.
        page.add_init_script("""
            const OriginalWebSocket = window.WebSocket;

            window.WebSocket = class extends OriginalWebSocket {
                constructor(...args) {
                    super(...args);
                    window.__lab5Socket = this;
                }
            };
        """)

        page.goto(FRONTEND)

        page.locator(
            "#login-form input[name=name]"
        ).fill("Student 1")

        page.locator(
            "#login-form input[name=password]"
        ).fill(password)

        page.locator(
            "#login-form button[type=submit]"
        ).click()

        expect(page.locator("#ws-status")).to_contain_text(
            "історію синхронізовано",
            timeout=30000,
        )

        before = int(
            page.locator("#notification-position").inner_text()
        )

        print("PASS: Initial synchronization", before)

        # Тимчасово забороняємо повторне отримання квитка.
        ticket_route = "**/v1/ws-tickets"

        page.route(
            ticket_route,
            lambda route: route.abort(),
        )

        # Розриваємо справжнє WebSocket-з'єднання.
        page.evaluate("window.__lab5Socket.close()")

        expect(page.locator("#ws-status")).to_contain_text(
            "З'єднання втрачено",
            timeout=10000,
        )

        print("PASS: WebSocket disconnected")

        # Створюємо тестову машину.
        with psycopg.connect(
            DATABASE,
            autocommit=True,
            row_factory=dict_row,
        ) as conn:
            _, machine_id = create_machine(conn)

        # Бронюємо машину через HTTP API.
        booking = client.post(
            "/v1/cycles",
            json={
                "machine_id": str(machine_id),
                "program": "quick_wash",
            },
            headers={
                "Idempotency-Key": str(uuid4()),
            },
        )

        booking.raise_for_status()
        cycle_id = booking.json()["id"]

        # Запускаємо цикл, поки браузер не підключений.
        start = client.post(
            f"/v1/cycles/{cycle_id}/starts",
            headers={
                "Idempotency-Key": str(uuid4()),
            },
        )

        start.raise_for_status()

        operation_id = start.json()["id"]

        print("PASS: Operation created", operation_id)

        notification = None
        deadline = time.monotonic() + 60

        # Очікуємо сповіщення у PostgreSQL через HTTP API.
        while time.monotonic() < deadline:
            response = client.get(
                "/v1/me/notifications",
                params={
                    "after": before,
                    "limit": 100,
                },
            )

            response.raise_for_status()

            for item in response.json()["items"]:
                if item["operation_id"] == operation_id:
                    notification = item
                    break

            if notification is not None:
                break

            time.sleep(0.5)

        assert notification is not None

        position = notification["position"]

        print("PASS: Notification created offline", position)

        item = page.locator(
            "#notification-list .notification"
        ).filter(
            has_text=re.compile(rf"#{position}\s*·")
        )

        expect(item).to_have_count(0)

        print("PASS: Notification not received while disconnected")

        # Дозволяємо повторне підключення.
        page.unroute(ticket_route)

        expect(page.locator("#ws-status")).to_contain_text(
            "історію синхронізовано",
            timeout=30000,
        )

        expect(item).to_have_count(1, timeout=15000)

        expect(item).to_contain_text(
            f"Машина №{machine_id}"
        )

        expect(item).to_contain_text(
            f"Цикл №{cycle_id}"
        )

        print("PASS: Missed notification recovered")

        # Перевіряємо відсутність дубля після синхронізації.
        page.wait_for_timeout(6000)

        expect(item).to_have_count(1)

        print("PASS: No duplicate notifications")

        Path("web/results/lr5").mkdir(
            parents=True,
            exist_ok=True,
        )

        page.locator("#notifications-card").screenshot(
            path="web/results/lr5/recovery.png",
        )

        print("Screenshot: web/results/lr5/recovery.png")
        print("O5.3/O5.4: ALL CHECKS PASSED")

        browser.close()