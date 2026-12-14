"""Д2.1. Ліміт частоти змінювальних запитів, спільний для app-a і app-b.

Фіксоване вікно RATE_WINDOW_S секунд на користувача. Лічильник - рядок у PostgreSQL
(rate_limit_window), тож запити через обидва екземпляри рахуються разом. Збільшення й читання -
одна інструкція INSERT ... ON CONFLICT DO UPDATE ... RETURNING, без «прочитати, перевірити,
записати». Перевищення - 429 з Retry-After до кінця вікна.

Лічильник фіксується окремо й одразу (commit до предметної операції): відхилена чи невдала
операція теж витрачає спробу, інакше клієнт міг би безкарно засипати сервер помилковими запитами.
"""

import math
import os
from typing import Annotated

from fastapi import Depends
from sqlalchemy import Connection

from .auth import current_user_id
from .db import get_connection
from .problems import ProblemError

RATE_LIMIT = int(os.getenv("RATE_LIMIT", "100"))      # змінювальних запитів на вікно
RATE_WINDOW_S = int(os.getenv("RATE_WINDOW_S", "10"))  # довжина вікна, с

HIT_SQL = """
    INSERT INTO rate_limit_window AS w (user_id, window_start, hits)
    VALUES (%(user_id)s::bigint,
            to_timestamp(floor(extract(epoch FROM now()) / %(window)s::int) * %(window)s::int),
            1)
    ON CONFLICT (user_id, window_start) DO UPDATE SET hits = w.hits + 1
    RETURNING hits,
              extract(epoch FROM (window_start + make_interval(secs => %(window)s::int) - now())) AS left_s
"""


def limit_writes(
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
) -> None:
    """Залежність змінювальних маршрутів (POST, PATCH): рахує запит і відхиляє зайві."""
    if RATE_LIMIT <= 0:  # 0 - ліміт вимкнено (порівняльні досліди)
        return
    row = conn.exec_driver_sql(HIT_SQL, {"user_id": user_id, "window": RATE_WINDOW_S}).first()
    conn.commit()
    if row.hits > RATE_LIMIT:
        retry_after = max(1, math.ceil(float(row.left_s)))
        raise ProblemError(429, "rate_limited", "Too many requests",
                           f"At most {RATE_LIMIT} changing requests per {RATE_WINDOW_S} s",
                           headers={"Retry-After": str(retry_after)})


def purge_old_windows(conn: Connection) -> int:
    deleted = conn.exec_driver_sql(
        "DELETE FROM rate_limit_window WHERE window_start < now() - interval '1 hour'"
    ).rowcount
    conn.commit()
    return deleted
