"""Керовані відмови (протокол комплекту, docs/FAULTS.md).

fault("after_commit_before_response") стоїть рівно там, де має статися відмова. Якщо FAULTS=on
і є файл /faults/<місце>, процес видаляє файл, пише в журнал fault.hit і одразу завершується:
без finally і без коректної зупинки. Docker перезапускає контейнер (restart: unless-stopped).

Перевірка й видалення - одна дія (unlink): з двох екземплярів, що одночасно дійшли до місця,
файл видалить лише один, тож один прапорець дає рівно одну відмову.
"""

import os
from pathlib import Path

from .jsonlog import log

FAULTS = os.getenv("FAULTS", "off") == "on"
FAULT_DIR = Path(os.getenv("FAULT_DIR", "/faults"))


def fault(place: str) -> None:
    if not FAULTS:
        return
    try:
        (FAULT_DIR / place).unlink()
    except FileNotFoundError:
        return  # прапорця немає або його вже забрав інший процес
    log("fault.hit", place=place)
    os._exit(1)
