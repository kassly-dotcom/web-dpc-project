"""О5.2. Перевірка доставки через два шлюзи."""

import asyncio
import getpass
import json
import os
from uuid import uuid4

import httpx
import psycopg
import websockets
from confluent_kafka import Producer
from psycopg.rows import dict_row

from lab4_recovery import create_machine, DATABASE


BASE = "http://localhost:8080"
WS_BASE = "ws://localhost:8080/v1/ws"
ORIGIN = "http://localhost:8083"

KAFKA = f"localhost:{os.getenv('KAFKA_HOST_PORT', '9095')}"


async def login(client, name, password):
    response = await client.post(
        "/v1/auth/login",
        json={"name": name, "password": password},
    )
    response.raise_for_status()

    headers = {
        "Authorization":
            f"Bearer {response.json()['access_token']}"
    }

    me = await client.get("/v1/me", headers=headers)
    me.raise_for_status()

    return headers, me.json()["id"]


async def get_ticket(client, headers):
    response = await client.post(
        "/v1/ws-tickets",
        headers=headers,
    )
    response.raise_for_status()

    return response.json()["ticket"]


async def receive_notification(ws, operation_id):
    async with asyncio.timeout(60):
        while True:
            data = json.loads(await ws.recv())

            if (
                data.get("type") == "notification"
                and data.get("operation_id") == operation_id
            ):
                return data


class NotificationClient:
    def __init__(self):
        self.seen = set()
        self.notifications = []

    def apply(self, notification):
        notification_id = notification["id"]

        if notification_id in self.seen:
            return False

        self.seen.add(notification_id)
        self.notifications.append(notification)

        return True


def republish(notification):
    producer = Producer({
        "bootstrap.servers": KAFKA,
        "acks": "all",
    })

    deliveries = []

    producer.produce(
        "notifications",
        key=str(notification["user_id"]),
        value=json.dumps(notification).encode("utf-8"),
        on_delivery=lambda error, message: deliveries.append(error),
    )

    assert producer.flush(10) == 0
    assert deliveries == [None]


async def main():
    password1 = getpass.getpass("Student 1 password: ")
    password2 = getpass.getpass("Student 2 password: ")

    with psycopg.connect(
        DATABASE,
        autocommit=True,
        row_factory=dict_row,
    ) as conn:
        floor_id, machine_id = create_machine(conn)

    print("Test machine:", machine_id)

    async with httpx.AsyncClient(
        base_url=BASE,
        timeout=15,
    ) as client:

        headers1, user1 = await login(
            client, "Student 1", password1
        )

        headers2, user2 = await login(
            client, "Student 2", password2
        )

        assert user1 != user2

        ticket1 = await get_ticket(client, headers1)

        async with websockets.connect(
            f"{WS_BASE}?ticket={ticket1}",
            origin=ORIGIN,
        ) as ws1:

            info1 = json.loads(await ws1.recv())
            print("Student 1, connection 1:", info1)

            ticket2 = await get_ticket(client, headers1)

            async with websockets.connect(
                f"{WS_BASE}?ticket={ticket2}",
                origin=ORIGIN,
            ) as ws2:

                info2 = json.loads(await ws2.recv())
                print("Student 1, connection 2:", info2)

                assert info1["instance"] != info2["instance"]
                print("PASS: Two different gateways")

                ticket3 = await get_ticket(client, headers2)

                async with websockets.connect(
                    f"{WS_BASE}?ticket={ticket3}",
                    origin=ORIGIN,
                ) as ws3:

                    info3 = json.loads(await ws3.recv())
                    print("Student 2:", info3)

                    # Реальне бронювання.
                    booking = await client.post(
                        "/v1/cycles",
                        headers={
                            **headers1,
                            "Idempotency-Key": str(uuid4()),
                        },
                        json={
                            "machine_id": str(machine_id),
                            "program": "quick_wash",
                        },
                    )

                    assert booking.status_code == 201, booking.text

                    cycle_id = booking.json()["id"]
                    print("PASS: Booking", cycle_id)

                    # Асинхронний запуск циклу.
                    start = await client.post(
                        f"/v1/cycles/{cycle_id}/starts",
                        headers={
                            **headers1,
                            "Idempotency-Key": str(uuid4()),
                        },
                        json={},
                    )

                    assert start.status_code == 202, start.text

                    operation_id = start.json()["id"]
                    print("PASS: Operation", operation_id)

                    # Отримання через два шлюзи.
                    n1, n2 = await asyncio.gather(
                        receive_notification(ws1, operation_id),
                        receive_notification(ws2, operation_id),
                    )

                    assert n1 == n2
                    assert str(n1["user_id"]) == str(user1)

                    print(
                        "PASS:",
                        info1["instance"],
                        "notification", n1["id"],
                        n1["event_type"],
                    )

                    print(
                        "PASS:",
                        info2["instance"],
                        "notification", n2["id"],
                        n2["event_type"],
                    )

                    # Клієнтська дедуплікація.
                    client1 = NotificationClient()
                    client2 = NotificationClient()

                    assert client1.apply(n1)
                    assert client2.apply(n2)

                    # Повторна публікація того самого повідомлення.
                    await asyncio.to_thread(republish, n1)

                    duplicate1, duplicate2 = await asyncio.gather(
                        receive_notification(ws1, operation_id),
                        receive_notification(ws2, operation_id),
                    )

                    assert duplicate1["id"] == n1["id"]
                    assert duplicate2["id"] == n2["id"]

                    assert not client1.apply(duplicate1)
                    assert not client2.apply(duplicate2)

                    assert len(client1.notifications) == 1
                    assert len(client2.notifications) == 1

                    print("PASS: Duplicate ignored by client 1")
                    print("PASS: Duplicate ignored by client 2")

                    # Перевірка доступу іншого користувача.
                    try:
                        async with asyncio.timeout(5):
                            while True:
                                data = json.loads(await ws3.recv())

                                if data.get("type") == "notification":
                                    assert (
                                        str(data["user_id"])
                                        == str(user2)
                                    )
                                    assert (
                                        data.get("operation_id")
                                        != operation_id
                                    )

                    except TimeoutError:
                        print("PASS: Student 2 received no foreign notification")

    print("O5.2 tests: ALL PASSED")


if __name__ == "__main__":
    asyncio.run(main())