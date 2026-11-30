"""О1.5. Позначки часу запиту й метрики етапів.

Чотири позначки монотонного годинника (time.perf_counter: не стрибає під час переведення
системного годинника) для кожного запиту:

  received  - маршрут О1.1 отримав POST (до запису в базу й черги);
  started   - обробник узяв запит із черги;
  finished  - запит отримав кінцевий стан;
  delivered - ПЕРШИЙ GET, який повернув кінцевий стан. До цього позначки немає.

Інтервали (етапи):

  queue_wait_ms    received -> started    очікування в черзі
  processing_ms    started  -> finished   оброблення (оплата + запуск циклу)
  delivery_wait_ms finished -> delivered  результат готовий, але ще не прочитаний клієнтом
  service_ms       received -> finished   повне виконання запиту в сервісі

Перцентилі в /metrics рахуються окремо для кожного інтервалу за вибіркою з останніх
WINDOW запитів цього процесу. Це НЕ час HTTP-відповіді: latency_ms із каркаса - лише час
відповіді на POST (202), який не містить ні черги, ні оплати.

Позначки живуть у пам'яті процесу: монотонні значення різних процесів не порівнюються.
Після рестарту api позначки зникають (як і сама черга, див. О1.1).
"""

import time
from collections import OrderedDict, deque
from dataclasses import dataclass

from .jsonlog import log
from .metrics import _percentile

WINDOW = 1000  # розмір вибірки для перцентилів кожного етапу
MAX_TRACKED = 10_000  # скільки незабраних запитів пам'ятаємо (старіші витісняються)

STAGES = {
    "queue_wait_ms": ("received", "started"),
    "processing_ms": ("started", "finished"),
    "delivery_wait_ms": ("finished", "delivered"),
    "service_ms": ("received", "finished"),
}


@dataclass
class Marks:
    received: float
    started: float | None = None
    finished: float | None = None
    delivered: float | None = None

    def in_order(self) -> bool:
        values = [v for v in (self.received, self.started, self.finished, self.delivered) if v is not None]
        return all(a <= b for a, b in zip(values, values[1:]))


_marks: OrderedDict[str, Marks] = OrderedDict()
_delivered_stages: OrderedDict[str, dict] = OrderedDict()  # етапи вже виданих запитів
_samples: dict[str, deque[float]] = {name: deque(maxlen=WINDOW) for name in STAGES}
order_errors = 0


def now() -> float:
    return time.perf_counter()


def received(job_id: str, at: float | None = None) -> None:
    _marks[job_id] = Marks(received=at if at is not None else now())
    while len(_marks) > MAX_TRACKED:
        _marks.popitem(last=False)


def started(job_id: str) -> None:
    if (m := _marks.get(job_id)) is not None:
        m.started = now()


def finished(job_id: str) -> None:
    if (m := _marks.get(job_id)) is None:
        return
    m.finished = now()
    _check(job_id, m)
    for name in ("queue_wait_ms", "processing_ms", "service_ms"):
        if (value := _interval(m, name)) is not None:
            _samples[name].append(value)


def known(job_id: str) -> bool:
    """Чи знає цей процес позначки запиту (якщо api перезапускали - не знає)."""
    return job_id in _marks or job_id in _delivered_stages


def delivered(job_id: str) -> bool:
    """Позначити першу видачу кінцевого результату. True - саме цей GET був першим."""
    m = _marks.get(job_id)
    if m is None or m.finished is None or m.delivered is not None:
        return False
    m.delivered = now()
    _check(job_id, m)
    _samples["delivery_wait_ms"].append(_interval(m, "delivery_wait_ms"))
    del _marks[job_id]  # усі чотири позначки є - запит більше не відстежуємо
    _delivered_stages[job_id] = _stages(m)
    while len(_delivered_stages) > MAX_TRACKED:
        _delivered_stages.popitem(last=False)
    return True


def stages(job_id: str) -> dict[str, float | None]:
    """Інтервали запиту в мілісекундах (None - етап ще не завершено або позначок немає)."""
    if (m := _marks.get(job_id)) is not None:
        return _stages(m)
    return _delivered_stages.get(job_id) or dict.fromkeys(STAGES)


def summary() -> dict[str, object]:
    """Для /metrics: перцентилі кожного етапу з явно названими інтервалом і вибіркою."""
    result: dict[str, object] = {
        "sample": f"last {WINDOW} requests of this api process, per stage",
        "order_errors": order_errors,
    }
    for name, (start, end) in STAGES.items():
        values = list(_samples[name])
        result[name] = {
            "interval": f"{start} -> {end}",
            "count": len(values),
            "p50": _percentile(values, 50),
            "p95": _percentile(values, 95),
            "p99": _percentile(values, 99),
        }
    return result


def reset() -> None:
    """Для тестів і дослідів: почати вибірку заново."""
    global order_errors
    _marks.clear()
    _delivered_stages.clear()
    for values in _samples.values():
        values.clear()
    order_errors = 0


def _interval(m: Marks, name: str) -> float | None:
    start, end = STAGES[name]
    a, b = getattr(m, start), getattr(m, end)
    if a is None or b is None:
        return None
    return round((b - a) * 1000, 1)


def _stages(m: Marks) -> dict[str, float | None]:
    return {name: _interval(m, name) for name in STAGES}


def _check(job_id: str, m: Marks) -> None:
    global order_errors
    if not m.in_order():
        order_errors += 1
        log("timing.order_error", id=job_id)
