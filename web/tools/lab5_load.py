"""Д5.4. Дослідження навантаження зі 100 WebSocket-з'єднаннями."""

import asyncio
import json
import re
import subprocess
from collections import Counter
from getpass import getpass
from pathlib import Path

import httpx

from lab5_balancing import connect, API, COMPOSE

TOTAL_CONNECTIONS = 100

def to_mib(value):
    match = re.fullmatch(
        r"([\d.]+)\s*(B|KiB|MiB|GiB|kB|KB|MB|GB)",
        value.strip(),
    )

    if match is None:
        raise ValueError(f"Unknown memory value: {value}")

    number = float(match.group(1))
    unit = match.group(2)

    factors = {
        "B": 1 / 1024**2,
        "KiB": 1 / 1024,
        "MiB": 1,
        "GiB": 1024,
        "kB": 1000 / 1024**2,
        "KB": 1000 / 1024**2,
        "MB": 1000**2 / 1024**2,
        "GB": 1000**3 / 1024**2,
    }

    return round(number * factors[unit], 3)


def memory_snapshot():
    container_ids = {}

    for service in ("app-a", "app-b"):
        container_ids[service] = subprocess.check_output(
            [*COMPOSE, "ps", "-q", service],
            text=True,
        ).strip()

    output = subprocess.check_output(
        [
            "docker", "stats",
            "--no-stream",
            "--format", "{{json .}}",
            *container_ids.values(),
        ],
        text=True,
    )

    result = {}

    for line in output.splitlines():
        item = json.loads(line)

        for service, container_id in container_ids.items():
            if container_id.startswith(item["ID"]):
                usage = item["MemUsage"]

                result[service] = {
                    "memory_usage": usage,
                    "memory_mib": to_mib(
                        usage.split("/")[0].strip()
                    ),
                    "cpu": item["CPUPerc"],
                }

    assert set(result) == {"app-a", "app-b"}

    return result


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

        before = await asyncio.to_thread(memory_snapshot)

        print("Memory before load:")
        print(json.dumps(before, indent=2))

        try:
            # Послідовне встановлення з'єднань,
            # але всі вони залишаються активними одночасно.
            for index in range(TOTAL_CONNECTIONS):
                sockets.append(await connect(client))

                if (index + 1) % 10 == 0:
                    print(
                        f"Connected: {index + 1}/"
                        f"{TOTAL_CONNECTIONS}"
                    )

            distribution = dict(Counter(
                instance
                for _, instance in sockets
            ))

            assert sum(distribution.values()) == 100
            assert set(distribution) == {"app-a", "app-b"}

            print("Distribution:", distribution)

            await asyncio.sleep(10)

            # Перевіряємо активність усіх з'єднань.
            for socket, _ in sockets:
                pong = await socket.ping()

                await asyncio.wait_for(
                    pong,
                    timeout=5,
                )

            print("PASS: All 100 connections are active")

            during = await asyncio.to_thread(memory_snapshot)

            print("Memory under load:")
            print(json.dumps(during, indent=2))

        finally:
            await asyncio.gather(
                *(socket.close() for socket, _ in sockets),
                return_exceptions=True,
            )

        await asyncio.sleep(5)

        after = await asyncio.to_thread(memory_snapshot)

        difference = {
            service: round(
                during[service]["memory_mib"]
                - before[service]["memory_mib"],
                3,
            )
            for service in ("app-a", "app-b")
        }

        results = {
            "total_connections": TOTAL_CONNECTIONS,
            "distribution": distribution,
            "before_load": before,
            "under_load": during,
            "after_load": after,
            "memory_difference_mib": difference,
            "passed": True,
        }

        output = Path("web/results/lr5/load-100.json")

        output.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        output.write_text(
            json.dumps(results, indent=2),
            encoding="utf-8",
        )

        print("Memory difference (MiB):", difference)
        print("Results:", output)
        print("D5.4 tests: ALL PASSED")

if __name__ == "__main__":
    asyncio.run(main())