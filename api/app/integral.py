"""О2.1, О2.2, Д2.4. Ядро розрахунку ЛР2 без процесів: функція картки, еталон, методи, поділ і сумування.

Картка C27, розділ 4: потужність пральні впродовж дня
    P(t) = P0 + P1 * sin^2(pi * t / 16),  t - години від 8:00, проміжок [0; 16];
первісна
    F(t) = (P0 + P1 / 2) * t - (4 * P1 / pi) * sin(pi * t / 8).
Інтеграл - енергія пральні за день у кВт·год (P0, P1 у кВт, задаються змінними COMPUTE_P0_KW і
COMPUTE_P1_KW). Еталон - F(b) - F(a), він не залежить від чисельного методу.

Тестова функція "exp" (exp(t / 4), первісна 4 * exp(t / 4)) потрібна лише для О2.2: на повному
проміжку [0; 16] усі три методи інтегрують функцію картки точно (див. README), тож порядок збіжності
на ній не видно.

Сітка. Крок h = (b - a) / n.
  midpoint  - n точок x_i = a + (i + 0.5) h, i = 0..n-1, ваги 1, результат h * сума;
  trapezoid - n + 1 вузлів x_i = a + i h, i = 0..n, ваги 1/2 на кінцях і 1 всередині, результат h * сума;
  simpson   - n + 1 вузлів (n парне), ваги 1, 4, 2, 4, ..., 2, 4, 1, результат h / 3 * сума.
Вага залежить від глобального номера вузла, тому частини можуть починатися з будь-якого номера,
а поділ на частини не змінює набору доданків.

Порядок сумування (order, Д2.4): sequential - зліва направо; pairwise - попарне дерево;
kahan - компенсоване сумування Кехена.
"""

import math
from collections.abc import Callable, Iterable

METHODS = ("midpoint", "trapezoid", "simpson")
ORDERS = ("sequential", "pairwise", "kahan")
FUNCTIONS = ("card", "exp")


# --- функції та еталон ---------------------------------------------------------------------


def card_value(t: float, p0: float, p1: float) -> float:
    s = math.sin(math.pi * t / 16)
    return p0 + p1 * s * s


def card_antiderivative(t: float, p0: float, p1: float) -> float:
    return (p0 + p1 / 2) * t - (4 * p1 / math.pi) * math.sin(math.pi * t / 8)


def reference(function: str, a: float, b: float, p0: float, p1: float) -> float:
    """Еталон через первісну: F(b) - F(a)."""
    if function == "card":
        return card_antiderivative(b, p0, p1) - card_antiderivative(a, p0, p1)
    if function == "exp":
        return 4 * math.exp(b / 4) - 4 * math.exp(a / 4)
    raise ValueError(f"unknown function {function}")


# --- сітка й поділ на частини --------------------------------------------------------------


def points(method: str, n: int) -> int:
    """Скільки точок (доданків) має сітка: n для midpoint, n + 1 вузлів для trapezoid і simpson."""
    return n if method == "midpoint" else n + 1


def split(total: int, parts: int) -> list[tuple[int, int]]:
    """Поділ номерів 0..total-1 на parts суміжних частин [lo, hi) без пропусків і перекриття."""
    if parts < 1:
        raise ValueError("parts must be positive")
    return [(k * total // parts, (k + 1) * total // parts) for k in range(parts)]


def scale(method: str, h: float) -> float:
    """Множник суми зважених значень: h або h / 3 для Сімпсона."""
    return h / 3 if method == "simpson" else h


def terms(
    function: str, method: str, a: float, h: float, n: int, lo: int, hi: int, p0: float, p1: float
) -> list[float]:
    """Зважені значення функції в точках з номерами lo..hi-1 (без множника h)."""
    off = 0.5 if method == "midpoint" else 0.0
    if function == "card":
        sin, c = math.sin, math.pi / 16
        vals = [p0 + p1 * (s := sin(c * (a + (i + off) * h))) * s for i in range(lo, hi)]
    elif function == "exp":
        exp = math.exp
        vals = [exp((a + (i + off) * h) / 4) for i in range(lo, hi)]
    else:
        raise ValueError(f"unknown function {function}")

    if not vals or method == "midpoint":
        return vals
    if method == "simpson":
        first, second = (4.0, 2.0) if lo % 2 else (2.0, 4.0)
        vals[0::2] = [v * first for v in vals[0::2]]
        vals[1::2] = [v * second for v in vals[1::2]]
    # Кінці (номери 0 і n) мають удвічі меншу вагу: 1 замість 2 у Сімпсона (n парне, тож номер n
    # парний) і 1/2 замість 1 у трапецій.
    if lo == 0:
        vals[0] /= 2
    if hi == n + 1:
        vals[-1] /= 2
    return vals


# --- сумування (Д2.4) ----------------------------------------------------------------------


def pairwise(values: list[float]) -> float:
    """Попарне сумування: дерево сум сусідніх пар, похибка росте як log2(n), а не як n."""
    level = list(values)
    if not level:
        return 0.0
    while len(level) > 1:
        paired = [x + y for x, y in zip(level[0::2], level[1::2], strict=False)]
        if len(level) % 2:
            paired.append(level[-1])
        level = paired
    return level[0]


class Accumulator:
    """Сума, до якої порціями додають значення в заданому порядку сумування."""

    def __init__(self, order: str) -> None:
        if order not in ORDERS:
            raise ValueError(f"unknown order {order}")
        self.order = order
        self.total = 0.0
        self.carry = 0.0  # компенсація Кехена
        self.stack: list[tuple[int, float]] = []  # попарне: (рівень, сума) - двійковий лічильник порцій

    def add(self, values: Iterable[float]) -> None:
        if self.order == "sequential":
            s = self.total
            for v in values:
                s += v
            self.total = s
        elif self.order == "kahan":
            s, c = self.total, self.carry
            for v in values:
                y = v - c
                t = s + y
                c = (t - s) - y
                s = t
            self.total, self.carry = s, c
        else:
            self._push(pairwise(list(values)))

    def _push(self, value: float) -> None:
        level = 0
        while self.stack and self.stack[-1][0] == level:
            _, left = self.stack.pop()
            value = left + value
            level += 1
        self.stack.append((level, value))

    def value(self) -> float:
        if self.order != "pairwise":
            return self.total
        return pairwise([v for _, v in self.stack])


def combine(values: list[float], order: str) -> float:
    """Об'єднання сум частин у порядку їхніх номерів - той самий порядок сумування, що й усередині."""
    acc = Accumulator(order)
    acc.add(values)
    return acc.value()


def part_sum(
    function: str,
    method: str,
    order: str,
    a: float,
    h: float,
    n: int,
    lo: int,
    hi: int,
    p0: float,
    p1: float,
    portion: int,
    on_portion: Callable[[list[float]], bool] | None = None,
) -> float | None:
    """Сума зважених значень частини [lo, hi), обчислена порціями по portion точок.

    Сума накопичується наскрізно в заданому порядку, тому розмір порції її не змінює.
    on_portion(значення порції) викликається після кожної порції: так режими none і lock (О2.4)
    додають порцію до спільної суми, а скасування (Д2.6) перевіряє сигнал. Якщо on_portion
    повертає False, обчислення припиняється й частина повертає None.
    """
    acc = Accumulator(order)
    for start in range(lo, hi, portion):
        vals = terms(function, method, a, h, n, start, min(start + portion, hi), p0, p1)
        acc.add(vals)
        if on_portion is not None and not on_portion(vals):
            return None
    return acc.value()


def sequential_integral(
    function: str, method: str, order: str, a: float, b: float, n: int, p0: float, p1: float, portion: int = 100_000
) -> float:
    """Розрахунок одним процесом без пулу - еталон для порівняння з паралельним."""
    h = (b - a) / n
    total = part_sum(function, method, order, a, h, n, 0, points(method, n), p0, p1, portion)
    assert total is not None
    return total * scale(method, h)
