"""Д5.6. Перевірка обмеженого буфера повільного клієнта."""

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

# Значення використовується лише для локального тесту.
os.environ.setdefault("JWT_SECRET", "lab5-local-test-secret")

from web.backend import ws
from web.backend.ws_connections import (
    connections,
    register,
    unregister,
    dispatch_notification,
)

USER_ID = "test-slow-user"

class SlowWebSocket:
    def __init__(self):
        self.headers = {
            "origin": "http://localhost:8083",
        }

        self.query_params = {
            "ticket": "test-ticket",
        }

        self.app = SimpleNamespace(
            state=SimpleNamespace(
                ws_origins={"http://localhost:8083"},
            )
        )

        self.connected = asyncio.Event()
        self.blocked = asyncio.Event()
        self.release = asyncio.Event()

        self.close_code = None

    async def accept(self):
        pass

    async def receive(self):
        await asyncio.Future()

    async def send_json(self, message):
        if message["type"] == "connected":
            self.connected.set()
        else:
            # Імітація повільного клієнта.
            self.blocked.set()
            await self.release.wait()

    async def close(self, code, reason=""):
        self.close_code = code

def notification(position):
    return {
        "type": "notification",
        "user_id": USER_ID,
        "position": position,
    }

async def main():
    fake = SlowWebSocket()

    session = {
        "user_id": USER_ID,
    }

    with (
        patch.object(
            ws,
            "authenticate_ticket",
            return_value=session,
        ),
        patch.object(
            ws,
            "session_is_active",
            return_value=True,
        ),
    ):

        task = asyncio.create_task(
            ws.websocket_endpoint(fake)
        )

        await asyncio.wait_for(
            fake.connected.wait(), timeout=5
        )

        slow_queue = next(iter(connections[USER_ID]))

        fast_queue = register(USER_ID)

        try:
            # Перше сповіщення затримується під час надсилання.
            await dispatch_notification(notification(1))

            await asyncio.wait_for(
                fake.blocked.wait(), timeout=5
            )

            fast_queue.get_nowait()

            max_observed = 0

            # Заповнюємо буфер повільного клієнта.
            for position in range(2, 102):

                message = notification(position)

                await dispatch_notification(message)

                assert fast_queue.get_nowait() == message

                max_observed = max(
                    max_observed,
                    slow_queue.qsize(),
                )

                assert slow_queue.qsize() <= 100

            assert slow_queue.qsize() == 100

            print("PASS: Buffer limit = 100")
            print("Maximum observed:", max_observed)

            # Наступне сповіщення переповнює буфер.
            overflow = notification(102)

            await dispatch_notification(overflow)

            assert slow_queue not in connections[USER_ID]
            assert fast_queue.get_nowait() == overflow

            print("PASS: Overflow detected")
            print("PASS: Fast client unaffected")

            # Завершуємо затримане надсилання.
            fake.release.set()

            await asyncio.wait_for(task, timeout=5)

            assert fake.close_code == 1013

            print("PASS: Slow connection closed with code 1013")

            # Інший клієнт продовжує отримувати сповіщення.
            message = notification(103)

            await dispatch_notification(message)

            assert fast_queue.get_nowait() == message

            print("PASS: Fast client continues receiving notifications")

            results = {
                "buffer_limit": 100,
                "max_observed": max_observed,
                "overflow_detected": True,
                "close_code": fake.close_code,
                "fast_client_unaffected": True,
                "passed": True,
            }

            output = Path("web/results/lr5/slow-client.json")

            output.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            output.write_text(
                json.dumps(results, indent=2),
                encoding="utf-8",
            )

            print("Results:", output)
            print("D5.6 tests: ALL PASSED")

        finally:
            fake.release.set()
            unregister(USER_ID, fast_queue)

            if not task.done():
                task.cancel()

                await asyncio.gather(
                    task,
                    return_exceptions=True,
                )

if __name__ == "__main__":
    asyncio.run(main())