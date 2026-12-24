"""Д5.5. Перевірка heartbeat та виявлення розриву WebSocket."""

import asyncio
import base64
import json
import os
import socket
import time
from getpass import getpass
from pathlib import Path

import httpx
import websockets

API = "http://localhost:8080"
WS = "ws://localhost:8080/v1/ws"
ORIGIN = "http://localhost:8083"

def read_frame(stream):
    header = stream.read(2)

    if not header:
        return None, b""

    if len(header) != 2:
        raise RuntimeError("Incomplete frame")

    opcode = header[0] & 0x0F
    length = header[1] & 0x7F

    if length == 126:
        length = int.from_bytes(stream.read(2), "big")

    elif length == 127:
        length = int.from_bytes(stream.read(8), "big")

    payload = stream.read(length)

    return opcode, payload

async def healthy_connection(ticket):
    started = time.monotonic()

    async with websockets.connect(
        f"{WS}?ticket={ticket}",
        origin=ORIGIN,
        ping_interval=None,
    ) as ws:

        message = json.loads(await ws.recv())

        assert message["type"] == "connected"

        print("Healthy client connected:", message["instance"])

        # З'єднання має пережити proxy_read_timeout nginx.
        await asyncio.sleep(65)

        pong = await ws.ping()
        await asyncio.wait_for(pong, timeout=5)

        elapsed = round(time.monotonic() - started, 2)

        print("PASS: Healthy connection survived", elapsed, "s")

        return {
            "instance": message["instance"],
            "duration_s": elapsed,
            "passed": True,
        }

def unresponsive_connection(ticket):
    key = base64.b64encode(
        os.urandom(16)
    ).decode()

    request = (
        f"GET /v1/ws?ticket={ticket} HTTP/1.1\r\n"
        "Host: localhost:8080\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        f"Origin: {ORIGIN}\r\n"
        "\r\n"
    )

    with socket.create_connection(
        ("localhost", 8080),
        timeout=30,
    ) as sock:

        sock.sendall(request.encode())

        with sock.makefile("rb") as stream:

            status = stream.readline()

            assert b"101" in status, status

            while True:
                line = stream.readline()

                if line in (b"\r\n", b""):
                    break

            print("Unresponsive client connected")

            started = time.monotonic()
            ping_at = None
            close_code = None

            # Навмисно не відповідаємо на ping.
            while True:
                opcode, payload = read_frame(stream)

                if opcode == 9:
                    if ping_at is None:
                        ping_at = time.monotonic()

                        print("PASS: Server sent PING")

                elif opcode == 8:
                    if len(payload) >= 2:
                        close_code = int.from_bytes(
                            payload[:2], "big"
                        )

                    break

                elif opcode is None:
                    break

            assert ping_at is not None

            elapsed = round(
                time.monotonic() - started, 2
            )

            detection = round(
                time.monotonic() - ping_at, 2
            )

            print("PASS: Unresponsive connection closed")
            print("Close code:", close_code)
            print("Detection after PING:", detection, "s")

            return {
                "duration_s": elapsed,
                "detection_after_ping_s": detection,
                "close_code": close_code,
                "passed": True,
            }

async def main():
    password = getpass("Student 1 password: ")

    with httpx.Client(base_url=API) as client:
        response = client.post(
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

        def ticket():
            response = client.post("/v1/ws-tickets")
            response.raise_for_status()
            return response.json()["ticket"]

        healthy_ticket = ticket()
        unresponsive_ticket = ticket()

    healthy, unresponsive = await asyncio.gather(
        healthy_connection(healthy_ticket),
        asyncio.to_thread(
            unresponsive_connection,
            unresponsive_ticket,
        ),
    )

    results = {
        "ping_interval_s": 10,
        "ping_timeout_s": 5,
        "proxy_read_timeout_s": 60,
        "healthy_connection": healthy,
        "unresponsive_connection": unresponsive,
    }

    output = Path("web/results/lr5/heartbeat.json")

    output.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    output.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    print("Results:", output)
    print("D5.5 tests: ALL PASSED")

if __name__ == "__main__":
    asyncio.run(main())