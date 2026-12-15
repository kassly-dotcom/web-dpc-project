"""О2.1, О2.3, О2.4, Д2.6. Паралельний розрахунок інтеграла процесами.

Схема (послідовна частина позначена [S], паралельна - [P]):
  [S] перевірка параметрів, створення спільних об'єктів і пулу з `workers` процесів;
  [S] поділ номерів точок на `parts` суміжних частин без пропусків і перекриття (integral.split);
  [P] кожен процес обчислює суму зважених значень своєї частини (integral.part_sum);
  [S] батьківський процес отримує суми частин і об'єднує їх у порядку номерів частин
      (integral.combine), множить на h (або h/3) і порівнює з еталоном; пул завершується.

Режими спільної суми (mode, О2.4):
  local - кожна частина повертає локальну суму, об'єднання лише в батьківському процесі;
  lock  - частини після кожної порції з `batch` точок додають її суму до спільної змінної під блокуванням;
  none  - те саме без блокування: «прочитати - додати - записати» з різних процесів перетинаються,
          і частина додавань губиться (втрата оновлень). Лише для досліду.
Спільна змінна - multiprocessing.RawValue("d") у спільній пам'яті: звичайна глобальна змінна в
кожному процесі своя, тому додавання до неї в дочірніх процесах батьківський процес не побачив би.

Скасування (Д2.6): частини перевіряють подію скасування після кожної порції й завершуються, лічильник
active_parts зменшується до нуля, результат не видається.

Час (О2.3) вимірюється в батьківському процесі й у частинах одним годинником time.perf_counter
(монотонний годинник системи, спільний для процесів): setup_s - запуск пулу: створення спільних
об'єктів і всіх `workers` процесів (для теплого пулу - лише при першому розрахунку), startup_s - від
передачі частин у пул до початку останньої частини (передавання параметрів частин процесам), compute_s - найдовша частина, collect_s - від кінця останньої частини до
отримання всіх результатів, merge_s - об'єднання, shutdown_s - завершення пулу, wall_s - усе разом.
"""

import cProfile
import math
import multiprocessing
import os
import pstats
import threading
import time
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from dataclasses import dataclass, field
from multiprocessing.sharedctypes import Synchronized
from typing import Any

from . import config, integral

MODES = ("local", "lock", "none")
POOLS = ("fresh", "warm")


@dataclass(frozen=True)
class Task:
    a: float
    b: float
    n: int
    workers: int
    method: str = "midpoint"
    order: str = "sequential"
    mode: str = "local"
    function: str = "card"
    parts: int | None = None  # None - по одній частині на процес (статичний поділ)
    batch: int = 1000  # розмір порції для режимів lock і none
    pool: str = "fresh"
    profile: bool = False
    p0: float = field(default_factory=lambda: config.COMPUTE_P0_KW)
    p1: float = field(default_factory=lambda: config.COMPUTE_P1_KW)

    @property
    def part_count(self) -> int:
        return self.parts or self.workers

    @property
    def h(self) -> float:
        return (self.b - self.a) / self.n

    def validate(self) -> None:
        if self.method not in integral.METHODS:
            raise ValueError(f"method must be one of {integral.METHODS}")
        if self.order not in integral.ORDERS:
            raise ValueError(f"order must be one of {integral.ORDERS}")
        if self.mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        if self.function not in integral.FUNCTIONS:
            raise ValueError(f"function must be one of {integral.FUNCTIONS}")
        if self.pool not in POOLS:
            raise ValueError(f"pool must be one of {POOLS}")
        if not (math.isfinite(self.a) and math.isfinite(self.b)) or self.b <= self.a:
            raise ValueError("a and b must be finite numbers with a < b")
        if not 1 <= self.n <= config.COMPUTE_MAX_N:
            raise ValueError(f"n must be between 1 and {config.COMPUTE_MAX_N}")
        if self.method == "simpson" and self.n % 2:
            raise ValueError("simpson needs an even n")
        if not 1 <= self.workers <= config.COMPUTE_MAX_WORKERS:
            raise ValueError(f"workers must be between 1 and {config.COMPUTE_MAX_WORKERS}")
        if not self.workers <= self.part_count <= integral.points(self.method, self.n):
            raise ValueError("parts must be at least workers and at most the number of points")
        if self.part_count > config.COMPUTE_MAX_PARTS:
            raise ValueError(f"parts must be at most {config.COMPUTE_MAX_PARTS}")
        if not 1 <= self.batch <= 1_000_000:
            raise ValueError("batch must be between 1 and 1000000")
        if self.pool == "warm" and self.mode != "local":
            raise ValueError("pool=warm works only with mode=local")


# --- дочірній процес ------------------------------------------------------------------------

_shared: dict[str, Any] = {}


def _init(total: Any, lock: Any, cancel: Any, active: Synchronized, barrier: Any) -> None:
    """Ініціалізатор процесу пулу: спільні об'єкти передаються під час створення процесу."""
    _shared.update(total=total, lock=lock, cancel=cancel, active=active, barrier=barrier)


def _ready() -> int:
    """Запуск пулу: кожен процес чекає на бар'єрі, доки не стартують усі, тож кожен бере рівно одне
    таке завдання. Після цього в пулі `workers` живих процесів, і частини розходяться між ними."""
    _shared["barrier"].wait(timeout=60)
    return os.getpid()


def _part(task: Task, index: int, lo: int, hi: int, portion: int) -> dict[str, Any]:
    """Одна частина в процесі пулу: сума своїх точок і час."""
    if task.part_count == task.workers:
        # Статичний поділ: частин стільки ж, скільки процесів. Бар'єр не дає процесу, що звільнився
        # першим, узяти ще одну частину, - кожен процес рахує рівно одну.
        _shared["barrier"].wait(timeout=60)
    start = time.perf_counter()
    total, lock, cancel, active = _shared["total"], _shared["lock"], _shared["cancel"], _shared["active"]
    with active.get_lock():
        active.value += 1
    try:
        if cancel.is_set():
            return {
                "index": index,
                "lo": lo,
                "hi": hi,
                "pid": os.getpid(),
                "start": start,
                "end": time.perf_counter(),
                "sum": None,
                "cancelled": True,
            }

        def on_portion(vals: list[float]) -> bool:
            if task.mode != "local":
                portion_sum = integral.combine(vals, task.order)
                if task.mode == "lock":
                    with lock:
                        total.value += portion_sum
                else:  # none: читання й запис спільної змінної без блокування
                    total.value += portion_sum
            return not cancel.is_set()

        profiler = cProfile.Profile() if task.profile else None
        if profiler:
            profiler.enable()
        value = integral.part_sum(
            task.function,
            task.method,
            task.order,
            task.a,
            task.h,
            task.n,
            lo,
            hi,
            task.p0,
            task.p1,
            portion,
            on_portion,
        )
        if profiler:
            profiler.disable()
        end = time.perf_counter()
        part = {
            "index": index,
            "lo": lo,
            "hi": hi,
            "pid": os.getpid(),
            "start": start,
            "end": end,
            "sum": value,
            "cancelled": value is None,
        }
        if profiler:
            part["profile"] = _top(profiler)
        return part
    finally:
        with active.get_lock():
            active.value -= 1


def _top(profiler: cProfile.Profile, limit: int = 6) -> list[dict[str, Any]]:
    """Найдорожчі функції частини за власним часом (tottime)."""
    stats = pstats.Stats(profiler)
    rows = []
    for (file, line, name), (_, calls, tottime, cumtime, _) in stats.stats.items():  # type: ignore[attr-defined]
        where = f"{os.path.basename(file)}:{line}" if line else "built-in"
        rows.append(
            {
                "function": f"{name} ({where})",
                "calls": calls,
                "tottime_s": round(tottime, 4),
                "cumtime_s": round(cumtime, 4),
            }
        )
    rows.sort(key=lambda r: r["tottime_s"], reverse=True)
    return rows[:limit]


# --- батьківський процес --------------------------------------------------------------------


class _Pool:
    """Пул процесів разом зі спільними об'єктами."""

    def __init__(self, workers: int) -> None:
        ctx = multiprocessing.get_context(config.COMPUTE_START_METHOD)
        self.total = ctx.RawValue("d", 0.0)
        self.lock = ctx.Lock()
        self.cancel = ctx.Event()
        self.active = ctx.Value("i", 0)
        barrier = ctx.Barrier(workers)
        self.executor = ProcessPoolExecutor(
            max_workers=workers,
            mp_context=ctx,
            initializer=_init,
            initargs=(self.total, self.lock, self.cancel, self.active, barrier),
        )
        self.pids = {f.result() for f in [self.executor.submit(_ready) for _ in range(workers)]}
        self.busy = threading.Lock()  # теплий пул виконує один розрахунок за раз

    def shutdown(self) -> None:
        self.executor.shutdown(wait=True, cancel_futures=True)


_warm: dict[int, _Pool] = {}
_warm_lock = threading.Lock()


def _warm_pool(workers: int) -> _Pool:
    with _warm_lock:
        if workers not in _warm:
            _warm[workers] = _Pool(workers)
        return _warm[workers]


def shutdown_warm_pools() -> None:
    with _warm_lock:
        for pool in _warm.values():
            pool.shutdown()
        _warm.clear()


class Run:
    """Один розрахунок. execute() блокує потік; active_parts() і cancel() викликаються з інших потоків."""

    def __init__(self, task: Task) -> None:
        task.validate()
        self.task = task
        self._pool: _Pool | None = None
        self._cancel_requested = threading.Event()

    def active_parts(self) -> int:
        pool = self._pool
        return pool.active.value if pool else 0

    def cancel(self) -> None:
        self._cancel_requested.set()
        pool = self._pool
        if pool:
            pool.cancel.set()

    @property
    def cancelled(self) -> bool:
        return self._cancel_requested.is_set()

    def execute(self) -> dict[str, Any]:
        """Розрахунок від початку до кінця. Повертає результат або {"cancelled": True}."""
        task = self.task
        t0 = time.perf_counter()
        pool = _warm_pool(task.workers) if task.pool == "warm" else _Pool(task.workers)
        if task.pool == "warm":
            pool.busy.acquire()
            pool.cancel.clear()
        self._pool = pool
        if self._cancel_requested.is_set():
            pool.cancel.set()
        pool.total.value = 0.0
        t_setup = time.perf_counter()

        try:
            ranges = integral.split(integral.points(task.method, task.n), task.part_count)
            portion = task.batch if task.mode != "local" else config.COMPUTE_PORTION
            t_submit = time.perf_counter()
            futures: list[Future] = [
                pool.executor.submit(_part, task, k, lo, hi, portion) for k, (lo, hi) in enumerate(ranges)
            ]
            pending, arrived = set(futures), 0.0
            while pending:
                _, pending = wait(pending, return_when=FIRST_COMPLETED)
                arrived = time.perf_counter()
            parts = [f.result() for f in futures]
            t_results = arrived

            if any(p["cancelled"] for p in parts) or self._cancel_requested.is_set():
                return {"cancelled": True}

            t_merge = time.perf_counter()
            if task.mode == "local":
                weighted = integral.combine([p["sum"] for p in parts], task.order)
            else:
                weighted = pool.total.value
            value = weighted * integral.scale(task.method, task.h)
            t_merged = time.perf_counter()
        finally:
            if task.pool == "warm":
                pool.busy.release()
            t_shutdown = time.perf_counter()
            if task.pool == "fresh":
                pool.shutdown()
            t_end = time.perf_counter()

        reference = integral.reference(task.function, task.a, task.b, task.p0, task.p1)
        error = value - reference
        rel_error = abs(error) / abs(reference) if reference else abs(error)
        last_start = max(p["start"] for p in parts)
        last_end = max(p["end"] for p in parts)
        compute = [p["end"] - p["start"] for p in parts]
        return {
            "cancelled": False,
            "value": value,
            "reference": reference,
            "error": error,
            "rel_error": rel_error,
            "tolerance": config.COMPUTE_TOLERANCE,
            "within_tolerance": rel_error <= config.COMPUTE_TOLERANCE,
            "wall_s": t_end - t0,
            "workers": task.workers,
            "parts": task.part_count,
            "pids": len({p["pid"] for p in parts}),
            # скільки процесорів бачить процес api (у Docker Desktop - скільки ядер віддано віртуальній машині)
            "host": {"cpus": os.cpu_count(), "start_method": config.COMPUTE_START_METHOD},
            "timing": {
                "setup_s": t_setup - t0,
                "startup_s": last_start - t_submit,
                "compute_s": max(compute),
                "compute_min_s": min(compute),
                "collect_s": max(0.0, t_results - last_end),
                "merge_s": t_merged - t_merge,
                "shutdown_s": t_end - t_shutdown,
                "wall_s": t_end - t0,
            },
            "part_details": [
                {
                    "index": p["index"],
                    "lo": p["lo"],
                    "hi": p["hi"],
                    "pid": p["pid"],
                    "start_s": p["start"] - t_submit,
                    "compute_s": p["end"] - p["start"],
                    "sum": p["sum"],
                    **({"profile": p["profile"]} if "profile" in p else {}),
                }
                for p in parts
            ],
        }
