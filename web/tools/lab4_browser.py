"""О4.5: наскрізна перевірка клієнта у браузері."""

import re
from pathlib import Path

import httpx
import psycopg
from psycopg.rows import dict_row
from playwright.sync_api import sync_playwright, expect

from lab4_recovery import create_machine, DATABASE


with psycopg.connect(
    DATABASE,
    autocommit=True,
    row_factory=dict_row,
) as conn:

    floor_id, machine_id = create_machine(conn)

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=False)
        page = browser.new_page(
            viewport={"width": 1440, "height": 1000}
        )

        page.set_default_timeout(15000)

        page.goto("http://localhost:8083")

        page.locator("#login-form input[name=name]").fill(
            "Student 1"
        )

        page.locator("#login-form input[name=password]").fill(
            "Student123!"
        )

        page.locator("#login-form button[type=submit]").click()

        expect(page.locator("#auth-info")).to_contain_text(
            "Student 1"
        )

        print("PASS: Login")

        page.locator("#load-machines").click()

        machine = page.locator(
            "#machines tbody tr"
        ).filter(
            has=page.locator(
                "td:first-child",
                has_text=re.compile(f"^{machine_id}$")
            )
        )

        expect(machine).to_have_count(1)

        with page.expect_response(
            lambda r: r.url.endswith("/v1/cycles")
            and r.request.method == "POST"
        ) as booking_response:

            machine.get_by_role(
                "button", name="Забронювати"
            ).click()

        booking = booking_response.value

        assert booking.status == 201

        cycle_id = booking.json()["id"]

        print("PASS: Booking", cycle_id)

        cycle = page.locator(
            "#cycles tbody tr"
        ).filter(
            has=page.locator(
                "td:first-child",
                has_text=re.compile(f"^{cycle_id}$")
            )
        )

        with page.expect_response(
            lambda r:
                r.url.endswith(f"/cycles/{cycle_id}/starts")
                and r.request.method == "POST"
        ) as start_response:

            cycle.get_by_role(
                "button", name="Оплатити й запустити"
            ).click()

        response = start_response.value

        assert response.status == 202

        operation_id = response.json()["id"]

        print("PASS: Async operation", operation_id)

        expect(page.locator("#result h3")).to_have_text(
            re.compile(
                "Оплата успішна|Не вдалося запустити"
            ),
            timeout=120000,
        )

        operation = conn.execute(
            """
            SELECT state, result
            FROM operation
            WHERE id = %s
            """,
            (operation_id,),
        ).fetchone()

        assert operation["state"] in {"succeeded", "failed"}

        success = operation["state"] == "succeeded"

        expected_status = (
            "running" if success else "cancelled"
        )

        expect(
            cycle.locator(f".badge.{expected_status}")
        ).to_be_visible(timeout=15000)

        print("PASS: Final state", operation["state"])

        with page.expect_response(
            lambda r:
                r.url.endswith(f"/cycles/{cycle_id}/starts")
                and r.request.method == "POST"
        ) as repeat_response:

            cycle.get_by_role(
                "button", name="Перевірити запуск"
            ).click()

        repeated = repeat_response.value

        assert repeated.status == 202
        assert repeated.json()["id"] == operation_id

        print("PASS: Same operation on retry")

        effects_response = httpx.get(
            "http://localhost:8084/effects",
            params={"operation_id": operation_id},
            timeout=10,
        )

        effects_response.raise_for_status()
        effects = effects_response.json()["count"]

        assert effects == (1 if success else 0)

        print("PASS: No duplicate effects")

        Path("web/results/lr4").mkdir(
            parents=True, exist_ok=True
        )

        page.screenshot(
            path="web/results/lr4/browser-check.png",
            full_page=True,
        )

        print("Screenshot: web/results/lr4/browser-check.png")
        print("O4.5: ALL BROWSER CHECKS PASSED")

        page.wait_for_timeout(3000)
        browser.close()
