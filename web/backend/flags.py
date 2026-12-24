"""Д6.3. Прапорці функцій: клієнт сервісу конфігурації (flags_server.py).

Окремий потік раз на FLAGS_POLL_S читає GET /flags, а запити користувачів беруть значення з
пам'яті, тому сервіс прапорців не додає їм затримки. Якщо сервіс недоступний, лишається останнє
відоме значення; якщо його ще не було (процес щойно запустився) - прапорець вимкнено.
"""

import os
import threading

import httpx

from .jsonlog import log

FLAGS_URL = os.getenv("FLAGS_URL")
FLAGS_POLL_S = float(os.getenv("FLAGS_POLL_S", "1"))

_values: dict[str, bool] = {}
_available: bool | None = None


def enabled(name: str) -> bool:
    return _values.get(name, False)


def refresh() -> None:
    global _values, _available
    try:
        response = httpx.get(f"{FLAGS_URL}/flags", timeout=1)
        response.raise_for_status()
        fresh = {name: flag["enabled"] is True for name, flag in response.json()["flags"].items()}
    except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError) as exc:
        if _available is not False:
            log("flags.unavailable", error=type(exc).__name__, kept=_values)
        _available = False
        return
    if fresh != _values or not _available:
        log("flags.updated", flags=fresh)
    _values, _available = fresh, True


def poll(stop: threading.Event) -> None:
    """Перше читання - одразу після старту, далі періодично."""
    while True:
        refresh()
        if stop.wait(FLAGS_POLL_S):
            return
