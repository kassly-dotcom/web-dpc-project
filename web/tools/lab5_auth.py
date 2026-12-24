import asyncio
import getpass
import json

import httpx
import websockets
from websockets.exceptions import ConnectionClosed, InvalidHandshake


BASE = "http://localhost:8080"
WS_BASE = "ws://localhost:8080/v1/ws"
ORIGIN = "http://localhost:8083"


async def get_ticket(client, headers):
    response = await client.post(
        "/v1/ws-tickets",
        headers=headers,
    )
    response.raise_for_status()

    data = response.json()
    assert data["expires_in"] == 30

    return data["ticket"]


async def expect_denied(ticket, origin, label):
    try:
        async with websockets.connect(
            f"{WS_BASE}?ticket={ticket}",
            origin=origin,
        ):
            raise AssertionError("Connection must be rejected")

    except InvalidHandshake as exc:
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None)

        if status is None:
            status = getattr(exc, "status_code", None)

        assert status == 403
        print(f"{label}: PASS (HTTP {status})")


async def expect_closed(ws, label):
    try:
        await asyncio.wait_for(ws.recv(), timeout=10)
        raise AssertionError("Connection must be closed")

    except ConnectionClosed as exc:
        assert exc.rcvd is not None
        assert exc.rcvd.code == 1008
        print(f"{label}: PASS (1008)")


async def main():
    password = getpass.getpass("Student 1 password: ")

    async with httpx.AsyncClient(
        base_url=BASE,
        timeout=15,
    ) as client:

        response = await client.post("/v1/ws-tickets")
        assert response.status_code == 401
        print("Ticket without JWT: PASS (401)")

        login = await client.post(
            "/v1/auth/login",
            json={
                "name": "Student 1",
                "password": password,
            },
        )
        login.raise_for_status()

        token = login.json()["access_token"]

        headers = {
            "Authorization": f"Bearer {token}"
        }

        ticket1 = await get_ticket(client, headers)
        print("Ticket creation: PASS (TTL = 30 s)")

        async with websockets.connect(
            f"{WS_BASE}?ticket={ticket1}",
            origin=ORIGIN,
        ) as ws1:

            info1 = json.loads(await ws1.recv())
            print("Connection 1:", info1)

            await expect_denied(
                ticket1,
                ORIGIN,
                "Repeated ticket",
            )

            ticket2 = await get_ticket(client, headers)

            async with websockets.connect(
                f"{WS_BASE}?ticket={ticket2}",
                origin=ORIGIN,
            ) as ws2:

                info2 = json.loads(await ws2.recv())
                print("Connection 2:", info2)

                assert info1["instance"] != info2["instance"]
                print("Two different gateways: PASS")

                bad_origin_ticket = await get_ticket(
                    client, headers
                )

                await expect_denied(
                    bad_origin_ticket,
                    "http://evil.example",
                    "Forbidden Origin",
                )

                expired_ticket = await get_ticket(
                    client, headers
                )

                print("Waiting 31 seconds...")
                await asyncio.sleep(31)

                await expect_denied(
                    expired_ticket,
                    ORIGIN,
                    "Expired ticket",
                )

                logout = await client.post(
                    "/v1/auth/logout",
                    headers=headers,
                )

                logout.raise_for_status()
                print("Logout: PASS")

                await asyncio.gather(
                    expect_closed(ws1, "Connection 1 closed"),
                    expect_closed(ws2, "Connection 2 closed"),
                )

    print("O5.1 tests: ALL PASSED")


if __name__ == "__main__":
    asyncio.run(main())