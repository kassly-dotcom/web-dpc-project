"""О1.6. Журнал у форматі JSON: один рядок на подію в stdout.

Назва екземпляра береться зі змінної INSTANCE (app-a / app-b у compose.yaml),
тож у спільному виводі `docker compose logs` видно, який екземпляр обробив запит.
У журнал навмисно не потрапляють заголовки, тіла запитів і рядок запиту (query):
так паролі, токени й інші облікові дані не можуть опинитися в журналі.
"""

import json
import os
import sys
from datetime import UTC, datetime

INSTANCE = os.getenv("INSTANCE", "local")


def log(event: str, **fields: object) -> None:
    line = {
        "time": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "instance": INSTANCE,
        "event": event,
    }
    line.update(fields)
    sys.stdout.write(json.dumps(line, ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()
