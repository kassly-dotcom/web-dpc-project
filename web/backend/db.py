"""Підключення до PostgreSQL.

Адреса бази — змінна середовища DATABASE_URL, наприклад
postgresql+psycopg://app:app@localhost:5434/laundry_web

Д2.6. Межі ресурсів одного екземпляра (розрахунок — README, Д2.6):
- DB_POOL_SIZE з'єднань у пулі, без переповнення (max_overflow=0): екземпляр ніколи не
  відкриває більше, ніж розраховано;
- DB_POOL_TIMEOUT_S — скільки запит чекає вільного з'єднання; вичерпання -> 503 + Retry-After;
- DB_STATEMENT_TIMEOUT_MS — найдовша інструкція SQL; довша скасовується базою -> 503.
"""

import os
from collections.abc import Iterator

from sqlalchemy import Connection, create_engine, event

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql+psycopg://app:app@localhost:5434/laundry_web"
)

POOL_SIZE = int(os.getenv("DB_POOL_SIZE", "10"))
POOL_TIMEOUT_S = float(os.getenv("DB_POOL_TIMEOUT_S", "5"))
STATEMENT_TIMEOUT_MS = int(os.getenv("DB_STATEMENT_TIMEOUT_MS", "3000"))


def make_engine(pool_size: int = POOL_SIZE, pool_timeout: float = POOL_TIMEOUT_S,
                statement_timeout_ms: int = STATEMENT_TIMEOUT_MS):
    new_engine = create_engine(
        DATABASE_URL,
        pool_pre_ping=True,
        pool_size=pool_size,
        max_overflow=0,
        pool_timeout=pool_timeout,
    )

    # Тайм-аут інструкції ставимо на кожне нове з'єднання (параметр options у DATABASE_URL
    # тестів уже зайнятий search_path, тому не через нього).
    @event.listens_for(new_engine, "connect")
    def _set_timeouts(dbapi_conn, _record):
        dbapi_conn.execute(f"SET statement_timeout = {int(statement_timeout_ms)}")
        dbapi_conn.commit()

    return new_engine


engine = make_engine()


def get_connection() -> Iterator[Connection]:
    """Залежність FastAPI: одне з'єднання на запит (engine читається тут, щоб тест міг
    підмінити його пулом на одне з'єднання)."""
    with engine.connect() as conn:
        yield conn
