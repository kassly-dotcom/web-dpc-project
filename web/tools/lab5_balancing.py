"""Д5.7. Балансування WebSocket-з'єднань."""

import asyncio
import json
import subprocess
from collections import Counter
from getpass import getpass
from pathlib import Path

import httpx
import websockets

API = "http://localhost:8080"
WS = "ws://localhost:8080/v1/ws"
ORIGIN = "http://localhost:8083"

COMPOSE = ["docker", "compose", "-p", "laundry-web"]

def docker_command(*args):
    return subprocess.check_output(
        [*args],
        text=True,
    ).strip()


async def wait_healthy(service):
    for _ in range(60):
        container_id = await asyncio.to_thread(
            docker_command,
            *COMPOSE,
            "ps", "-q", service,
        )

        status = await asyncio.to_thread(
            docker_command,
            "docker", "inspect",
            "--format", "{{.State.Health.Status}}",
            container_id,
        )

        if status == "healthy":
            return

        await asyncio.sleep(1)

    raise RuntimeError(f"{service} is not healthy")

async def connect(client):
    response = await client.post("/v1/ws-tickets")
    response.raise_for_status()

    ticket = response.json()["ticket"]

    socket = await websockets.connect(
        f"{WS}?ticket={ticket}",
        origin=ORIGIN,
    )

    try:
        message = json.loads(
            await asyncio.wait_for(socket.recv(), timeout=10)
        )

        assert message["type"] == "connected"

        return socket, message["instance"]

    except Exception:
        await socket.close()
        raise

async def main():
    password = getpass("Student 1 password: ")

    sockets = []

    async with httpx.AsyncClient(
        base_url=API,
        timeout=15,
    ) as client:

        response = await client.post(
            "/v1/auth/login",
            json={
                "name": "Student 1",
                "password": password,
            },
        )

        response.raise_for_status()

        client.headers["Authorization"] = (
            f"Bearer {response.json()['access_token']}"
        )

        try:
            # Встановлюємо 20 одночасних з'єднань.
            for _ in range(20):
                sockets.append(await connect(client))

            before = dict(Counter(
                instance
                for _, instance in sockets
            ))

            print("Before restart:", before)

            assert sum(before.values()) == 20
            assert set(before) == {"app-a", "app-b"}

            print("PASS: Connections distributed across two gateways")

            app_a = [
                socket
                for socket, instance in sockets
                if instance == "app-a"
            ]

            app_b = [
                socket
                for socket, instance in sockets
                if instance == "app-b"
            ]

            # Перезапускаємо лише один шлюз.
            print("Restarting app-a...")

            await asyncio.to_thread(
                subprocess.run,
                [*COMPOSE, "restart", "app-a"],
                check=True,
            )

            # Старі з'єднання app-a не мігрують.
            await asyncio.wait_for(
                asyncio.gather(
                    *(socket.wait_closed() for socket in app_a)
                ),
                timeout=20,
            )

            print("PASS: Old app-a connections closed")

            # З'єднання іншого шлюзу залишаються активними.
            for socket in app_b:
                pong = await socket.ping()

                await asyncio.wait_for(
                    pong,
                    timeout=5,
                )

            print("PASS: Existing app-b connections remain active")

            await wait_healthy("app-a")

            # Очікуємо завершення fail_timeout nginx.
            await asyncio.sleep(6)

            print("PASS: app-a recovered")

            # Відновлюємо втрачені з'єднання.
            new_connections = []

            for _ in app_a:
                connection = await connect(client)

                new_connections.append(connection)
                sockets.append(connection)

            after = dict(Counter(
                ["app-b"] * len(app_b)
                + [
                    instance
                    for _, instance in new_connections
                ]
            ))

            print("After reconnect:", after)

            assert sum(after.values()) == 20
            assert set(after) == {"app-a", "app-b"}

            print("PASS: Restored 20 connections")

            results = {
                "algorithm": "least_conn",
                "total_connections": 20,
                "before_restart": before,
                "restarted_gateway": "app-a",
                "closed_connections": len(app_a),
                "preserved_connections": len(app_b),
                "after_reconnect": after,
                "passed": True,
            }

            output = Path("web/results/lr5/balancing.json")

            output.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            output.write_text(
                json.dumps(results, indent=2),
                encoding="utf-8",
            )

            print("Results:", output)
            print("D5.7 tests: ALL PASSED")

        finally:
            await asyncio.gather(
                *(socket.close() for socket, _ in sockets),
                return_exceptions=True,
            )

if __name__ == "__main__":
    asyncio.run(main())