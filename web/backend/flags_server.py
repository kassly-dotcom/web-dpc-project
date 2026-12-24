"""Д6.3. Сервіс прапорців функцій.

HTTP лише для читання: GET /flags, GET /health. Змінити прапорець можна тільки командою всередині
контейнера, тож ані клієнт, ані інший сервіс цього зробити не можуть:

    docker compose exec flags python -m web.backend.flags_server set program_power on
    docker compose exec flags python -m web.backend.flags_server list

Значення зберігаються у файлі на томі й переживають перезапуск.
"""

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI

FLAGS_FILE = Path(os.getenv("FLAGS_FILE", "/data/flags.json"))

# Кожен прапорець має опис і умову видалення: інакше їх лише більшає.
KNOWN = {
    "program_power": {
        "description": "Програми з власною потужністю (eco_wash, delicate_wash, eco_dry)",
        "remove_when": "застосовано міграцію 018 і нові програми більше не вимикають",
    },
}

app = FastAPI(title="Laundry feature flags")


def read() -> dict:
    try:
        saved = json.loads(FLAGS_FILE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        saved = {}
    return {name: {"enabled": False, "updated_at": None, **saved.get(name, {}), **about}
            for name, about in KNOWN.items()}


def write(name: str, value: bool) -> None:
    if name not in KNOWN:
        raise SystemExit(f"Невідомий прапорець {name}; є: {', '.join(KNOWN)}")
    saved = {key: {"enabled": flag["enabled"], "updated_at": flag["updated_at"]}
             for key, flag in read().items()}
    saved[name] = {"enabled": value, "updated_at": datetime.now(timezone.utc).isoformat()}
    FLAGS_FILE.parent.mkdir(parents=True, exist_ok=True)
    # Заміна файлу атомарна: читач бачить або старий, або новий вміст.
    fresh = FLAGS_FILE.with_suffix(".tmp")
    fresh.write_text(json.dumps(saved, indent=2), encoding="utf-8")
    os.replace(fresh, FLAGS_FILE)


@app.get("/flags")
def get_flags():
    return {"flags": read()}


@app.get("/health")
def health():
    return {"status": "ok"}


def main(args: list[str]) -> None:
    if len(args) == 3 and args[0] == "set" and args[2] in ("on", "off"):
        write(args[1], args[2] == "on")
    elif args != ["list"]:
        raise SystemExit("Команди: list | set <прапорець> on|off")
    for name, flag in read().items():
        print(f"{name}: {'on' if flag['enabled'] else 'off'} (змінено: {flag['updated_at']})")


if __name__ == "__main__":
    main(sys.argv[1:])
