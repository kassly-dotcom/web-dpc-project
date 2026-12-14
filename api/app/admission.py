"""О1.2. Обмежена черга запитів на запуск циклу й відмова 429 під перевантаженням.

Примітив синхронізації - asyncio.Queue(maxsize=QUEUE_CAPACITY) у єдиному циклі подій api.

- Обробник (О1.3) чекає на `await queue.get()`. Якщо черга порожня, корутина обробника
  призупиняється: вона не крутиться в циклі й не займає процесор, а її майбутнє (future)
  стоїть у списку очікувачів черги. Щойно маршрут кладе запит `put_nowait`, черга будить
  рівно одного очікувача. Решта обробників спить далі.
- Маршрут (О1.1) ніколи не чекає місця в черзі: якщо місця немає, запит одразу отримує
  429 з Retry-After і в чергу не потрапляє. Тому приймання не блокується, а пам'ять не росте.

Перевірка «чи є місце» й зайняття місця - одна дія `reserve()`. Між ними немає `await`, а
цикл подій перемикає корутини лише на `await`, тож дві корутини не можуть одночасно побачити
одне й те саме вільне місце. Місце бронюється ДО запису в базу: якщо бронювати після
(перевірити -> записати в базу -> покласти), між перевіркою й записом інші запити можуть
зайняти чергу, і прийнятий у базу запит доведеться відкочувати.

Облік місткості: `queue.qsize() + reserved <= capacity` завжди. reserved - місця, заброньовані
запитами, які зараз пишуть рядок у базу. Тому `commit()` гарантовано вміщується в чергу.
"""

import asyncio

from . import config
from .jsonlog import log
from .problems import Problem


class QueueFull(Exception):
    """Місця в черзі немає: маршрут відповідає 429."""


class Admission[T]:
    def __init__(self, capacity: int | None = None, retry_after_s: int | None = None) -> None:
        self.capacity = capacity if capacity is not None else config.QUEUE_CAPACITY
        if self.capacity < 1:
            raise ValueError("QUEUE_CAPACITY must be at least 1")
        self.retry_after_s = retry_after_s if retry_after_s is not None else config.RETRY_AFTER_S
        self.queue: asyncio.Queue[T] = asyncio.Queue(maxsize=self.capacity)
        self.reserved = 0  # заброньовані, але ще не покладені в чергу місця
        self.accepted = 0  # скільки запитів покладено в чергу (для /metrics і досліду)
        self.refused = 0  # скільки запитів відхилено з 429
        self.max_depth = 0  # найбільша зайнятість черги разом із бронями (доказ, що межа не перевищена)

    @property
    def depth(self) -> int:
        return self.queue.qsize() + self.reserved

    def reserve(self) -> None:
        """Перевірити й зайняти місце однією дією. Немає місця - QueueFull, нічого не змінено."""
        if self.depth >= self.capacity:
            self.refused += 1
            raise QueueFull
        self.reserved += 1
        self.max_depth = max(self.max_depth, self.depth)

    def commit(self, item: T) -> None:
        """Покласти запит на заброньоване місце. Місце є гарантовано, тому без очікування."""
        if self.reserved < 1:
            raise RuntimeError("commit() without reserve()")
        self.reserved -= 1
        self.queue.put_nowait(item)
        self.accepted += 1

    def release(self) -> None:
        """Повернути бронь, якщо запит не дійшов до черги (помилка бази, повторний запит)."""
        if self.reserved < 1:
            raise RuntimeError("release() without reserve()")
        self.reserved -= 1

    def too_many(self) -> Problem:
        """Відповідь 429 у форматі Problem Details. Retry-After - через скільки секунд повторити."""
        log("admission.refused", queue_length=self.queue.qsize(), reserved=self.reserved,
            capacity=self.capacity)
        return Problem(429, "queue-full", "Queue is full",
                       f"The queue holds {self.capacity} requests; try again later",
                       headers={"Retry-After": str(self.retry_after_s)})

    def snapshot(self) -> dict[str, int]:
        return {
            "capacity": self.capacity,
            "length": self.queue.qsize(),
            "reserved": self.reserved,
            "max_depth": self.max_depth,
            "accepted": self.accepted,
            "refused_429": self.refused,
        }
