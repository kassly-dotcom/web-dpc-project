"""О1.3. Пул обробників запитів на запуск циклу.

Модель виконання - asyncio: один цикл подій, рівно WORKERS корутин-обробників, які читають
спільну обмежену чергу (О1.2).

- Порожня черга: обробник чекає на `await queue.get()`. Корутина призупинена й нічого не
  споживає; цикл подій у цей час приймає HTTP-запити. Щойно маршрут О1.1 кладе запит у
  чергу, asyncio.Queue будить одного з обробників.
- Повільний виклик (оплата 200-700 мс) - теж `await`, тому він не блокує ні приймання нових
  запитів, ні інших обробників. Паралельно оплачується до WORKERS запитів.
- Після оплати виконується предметна зміна - запуск циклу (функція `effect`, пункт О1.4).
  Критична секція є лише всередині effect; оплата до неї не входить.

Стани: queued -> processing -> done | rejected | failed.
  done     - потужність поверху виділено, цикл можна запускати;
  rejected - предметне правило: не вистачає потужності поверху (reason від effect);
  failed   - помилка оброблення: збій оплати, бази тощо.
Кожен узятий із черги запит отримує кінцевий стан - помилки не «губляться» в обробнику.
"""

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol

from . import config, payment, timing
from .jsonlog import log


@dataclass(frozen=True)
class Job:
    """Запит на запуск циклу в черзі. Ідентифікатори - рядки, як у контракті Web."""

    id: str
    cycle_id: str
    machine_id: str
    floor_id: str
    power_w: int


class Store(Protocol):
    """Де зберігається стан запиту (таблиця cycle_start, пункт О1.1)."""

    async def mark_processing(self, job_id: str) -> None: ...

    async def finish(self, job_id: str, state: str, reason: str | None, stages: dict) -> None: ...


# Предметна зміна (О1.4): None - цикл запущено, рядок - причина відхилення (rejected).
Effect = Callable[[Job], Awaitable[str | None]]
Pay = Callable[[Job], Awaitable[object]]


class WorkerPool:
    def __init__(self, queue: asyncio.Queue, store: Store, effect: Effect,
                 size: int | None = None, pay: Pay | None = payment.charge) -> None:
        self.queue = queue
        self.store = store
        self.effect = effect
        self.size = size if size is not None else config.WORKERS
        self.pay = pay
        self.busy = 0  # скільки запитів зараз в обробленні (для /metrics)
        self.finished: Counter[str] = Counter()  # кінцеві стани з моменту запуску
        self._tasks: list[asyncio.Task] = []

    def start(self) -> None:
        if self.size < 1:
            raise ValueError("WORKERS must be at least 1")
        self._tasks = [asyncio.create_task(self._run(n), name=f"worker-{n}") for n in range(1, self.size + 1)]
        log("workers.started", workers=self.size)

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        log("workers.stopped")

    @property
    def running(self) -> int:
        return sum(1 for task in self._tasks if not task.done())

    async def _run(self, n: int) -> None:
        while True:
            job = await self.queue.get()  # порожня черга - чекаємо тут, не займаючи потік
            try:
                await self._handle(n, job)
            finally:
                self.queue.task_done()

    async def _handle(self, n: int, job: Job) -> None:
        timing.started(job.id)
        self.busy += 1
        state, reason = "failed", None
        try:
            await self.store.mark_processing(job.id)
            if self.pay is not None:
                await self.pay(job)  # повільний виклик - поза критичною секцією
            reason = await self.effect(job)  # предметна зміна: перевірка й зміна ресурсу разом (О1.4)
            state = "done" if reason is None else "rejected"
        except Exception as exc:  # noqa: BLE001 - будь-яка помилка оброблення означає failed
            reason = f"{type(exc).__name__}: {exc}"[:200]
            log("worker.error", worker=n, id=job.id, error=type(exc).__name__)
        finally:
            self.busy -= 1
            timing.finished(job.id)

        self.finished[state] += 1
        stages = timing.stages(job.id)
        try:
            await self.store.finish(job.id, state, reason, stages)
        except Exception as exc:  # noqa: BLE001 - стан не записано, але обробник працює далі
            log("worker.finish_failed", worker=n, id=job.id, error=type(exc).__name__)
        log("cycle_start.finished", worker=n, id=job.id, cycle_id=job.cycle_id, state=state, **stages)
