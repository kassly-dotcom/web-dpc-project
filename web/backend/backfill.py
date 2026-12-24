"""О6.1, кроки 3 і 5. Заповнення cycle.program_power_w порціями.

    docker compose exec app-a python -m web.backend.backfill            # заповнити
    docker compose exec app-a python -m web.backend.backfill --check    # лише перевірити

Рядок без значення створила попередня версія, а вона завжди брала потужність машини, тож
записується саме вона. Кожна порція - окрема коротка транзакція. SKIP LOCKED пропускає рядки, які
зараз змінює запит користувача, а заповнені рядки не змінюються, тому команду можна перервати й
запустити знову. Версія циклу (ETag) не зростає: для клієнта цикл не змінився.
Код виходу 1 - лишилися незаповнені рядки.
"""

import argparse
import sys
import time

from . import db
from .jsonlog import log


def fill_batch(conn, batch: int) -> int:
    return conn.exec_driver_sql(
        """UPDATE cycle AS c
           SET program_power_w = m.power_w
           FROM machine AS m
           WHERE m.id = c.machine_id
             AND c.id IN (SELECT id FROM cycle
                          WHERE program_power_w IS NULL
                          ORDER BY id
                          LIMIT %(batch)s
                          FOR UPDATE SKIP LOCKED)""",
        {"batch": batch},
    ).rowcount


def missing(conn) -> int:
    return conn.exec_driver_sql("SELECT count(*) FROM cycle WHERE program_power_w IS NULL").scalar_one()


def run(batch: int = 1000, pause_s: float = 0.05) -> tuple[int, int]:
    """Повертає (заповнено рядків, порцій)."""
    total = batches = 0
    while True:
        with db.engine.begin() as conn:
            filled = fill_batch(conn, batch)
        if filled == 0:
            return total, batches
        total, batches = total + filled, batches + 1
        time.sleep(pause_s)  # між порціями база вільна для звичайних запитів


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--check", action="store_true", help="лише порахувати незаповнені рядки")
    args = parser.parse_args()
    if args.batch < 1:
        parser.error("--batch має бути додатним")

    filled, batches = (0, 0) if args.check else run(args.batch)
    with db.engine.connect() as conn:
        left = missing(conn)
    log("backfill.checked" if args.check else "backfill.done", filled=filled, batches=batches, missing=left)
    return 1 if left else 0


if __name__ == "__main__":
    sys.exit(main())
