"""О2.2. Збережений ключ ідемпотентності (алгоритм лекції 4, розд. 5.2).

Усе в ОДНІЙ транзакції з предметною зміною:
1. INSERT ключа ... ON CONFLICT DO NOTHING. Первинний ключ (user_id, operation, idem_key) -
   єдиний арбітр: окремої перевірки «чи є ключ?» перед вставкою немає (вона пропустила б гонку).
2. Вставка вдалася -> виконуємо операцію, записуємо відповідь у той самий рядок, COMMIT.
3. Ключ уже є -> інша транзакція його зафіксувала: тіло з іншим відбитком - 422,
   той самий відбиток - збережена відповідь без другої предметної зміни.
4. Ключ ще обробляється (рядок іншої транзакції не зафіксовано): вставка чекає не довше
   lock_timeout, далі - 409 idempotency_in_progress з Retry-After.

Предметну відмову (409 machine_busy, 404) теж зберігаємо: повтор із тим самим ключем поверне
той самий результат, навіть якщо машина вже звільнилася. Помилка перевірки даних (422) до
операції не доходить і не зберігається.
"""

import hashlib
import json
import os
from dataclasses import dataclass

from sqlalchemy import Connection
from sqlalchemy.exc import OperationalError

from .problems import ProblemError

TTL_HOURS = int(os.getenv("IDEMPOTENCY_TTL_H", "24"))
WAIT_MS = int(os.getenv("IDEMPOTENCY_WAIT_MS", "2000"))
MAX_KEY_LENGTH = 255


@dataclass
class Stored:
    status: int
    body: dict
    location: str | None


def fingerprint(payload: dict) -> str:
    """sha256 канонічного JSON: перестановка полів не змінює відбитка, зміна значення - змінює."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def require_key(key: str | None) -> str:
    if key is None or not key.strip():
        raise ProblemError(400, "idempotency_key_required", "Idempotency-Key is required",
                           "Send the same Idempotency-Key in every attempt of one booking")
    key = key.strip()
    if len(key) > MAX_KEY_LENGTH or not key.isprintable():
        raise ProblemError(400, "idempotency_key_invalid", "Invalid Idempotency-Key",
                           f"Key must be 1-{MAX_KEY_LENGTH} printable characters")
    return key


def claim(conn: Connection, user_id: str, operation: str, key: str, request_hash: str) -> Stored | None:
    """Займає ключ у поточній транзакції. None - ключ наш, операцію треба виконати.
    Stored - результат попередньої спроби, який треба повернути як є."""
    params = {"user_id": user_id, "operation": operation, "key": key, "hash": request_hash}

    # Прострочений ключ (строк гарантії минув) більше нічого не захищає: звільняємо його.
    conn.exec_driver_sql(
        """DELETE FROM idempotency_key
           WHERE user_id = %(user_id)s::bigint AND operation = %(operation)s
             AND idem_key = %(key)s AND expires_at <= now()""",
        params,
    )

    try:
        conn.exec_driver_sql(f"SET LOCAL lock_timeout = {WAIT_MS}")
        inserted = conn.exec_driver_sql(
            f"""INSERT INTO idempotency_key (user_id, operation, idem_key, request_hash, expires_at)
                VALUES (%(user_id)s::bigint, %(operation)s, %(key)s, %(hash)s,
                        now() + interval '{TTL_HOURS} hours')
                ON CONFLICT DO NOTHING""",
            params,
        ).rowcount == 1
        conn.exec_driver_sql("SET LOCAL lock_timeout = DEFAULT")
    except OperationalError as exc:
        if type(exc.orig).__name__ != "LockNotAvailable":
            raise
        conn.rollback()  # перервана транзакція: далі лише ROLLBACK
        raise ProblemError(409, "idempotency_in_progress", "Request is still being processed",
                           "A request with this Idempotency-Key is in progress; retry later",
                           headers={"Retry-After": "1"}) from None

    if inserted:
        return None

    row = conn.exec_driver_sql(
        """SELECT request_hash, response_status, response_body, response_location
           FROM idempotency_key
           WHERE user_id = %(user_id)s::bigint AND operation = %(operation)s AND idem_key = %(key)s""",
        params,
    ).first()
    conn.rollback()  # лише читали

    if row.request_hash != request_hash:
        raise ProblemError(422, "idempotency_key_reused", "Idempotency-Key reused",
                           "This key was already used for a different request body")
    return Stored(row.response_status, row.response_body, row.response_location)


def save(conn: Connection, user_id: str, operation: str, key: str, result: Stored) -> None:
    """Відповідь записується в рядок ключа ДО COMMIT - разом із предметною зміною."""
    conn.exec_driver_sql(
        """UPDATE idempotency_key
           SET response_status = %(status)s, response_body = %(body)s, response_location = %(location)s
           WHERE user_id = %(user_id)s::bigint AND operation = %(operation)s AND idem_key = %(key)s""",
        {"status": result.status, "body": json.dumps(result.body, ensure_ascii=False),
         "location": result.location, "user_id": user_id, "operation": operation, "key": key},
    )


def purge_expired(conn: Connection, batch: int = 1000) -> int:
    """Прибирання порціями: лише завершені ключі, строк яких минув понад годину тому
    (запас на розбіжність годинників). Повертає кількість видалених рядків за всі порції."""
    total = 0
    while True:
        deleted = conn.exec_driver_sql(
            """DELETE FROM idempotency_key
               WHERE ctid IN (SELECT ctid FROM idempotency_key
                              WHERE expires_at < now() - interval '1 hour'
                                AND response_status IS NOT NULL
                              LIMIT %(batch)s)""",
            {"batch": batch},
        ).rowcount
        conn.commit()
        total += deleted
        if deleted < batch:
            return total
