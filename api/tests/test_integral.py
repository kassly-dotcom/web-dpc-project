"""ЛР2. Ядро розрахунку без процесів: еталон, поділ, методи, порядок сумування.

Запуск із кореня проєкту:  python -m pytest api/tests -q
"""

import itertools
import math

import pytest

from app import integral

P0, P1 = 3.0, 9.0


def test_reference_of_card_is_daily_energy():
    """Еталон через первісну: на [0; 16] sin(pi t / 8) дорівнює 0 на кінцях, тож (P0 + P1/2) * 16."""
    assert integral.reference("card", 0, 16, P0, P1) == pytest.approx((P0 + P1 / 2) * 16, rel=1e-15)


def test_antiderivative_matches_function():
    """Похідна первісної (центральна різниця) дорівнює P(t) - еталон узгоджений із функцією."""
    eps = 1e-6
    for t in (0.3, 4.0, 7.7, 12.5, 15.9):
        slope = (integral.card_antiderivative(t + eps, P0, P1) - integral.card_antiderivative(t - eps, P0, P1)) / (
            2 * eps
        )
        assert slope == pytest.approx(integral.card_value(t, P0, P1), rel=1e-7)


@pytest.mark.parametrize("total, parts", [(10, 1), (10, 3), (7, 7), (1_000_003, 4), (20_000_001, 8)])
def test_split_has_no_gaps_and_no_overlaps(total, parts):
    ranges = integral.split(total, parts)
    assert ranges[0][0] == 0 and ranges[-1][1] == total
    for (_, hi), (lo, _) in itertools.pairwise(ranges):
        assert hi == lo  # наступна частина починається там, де закінчилася попередня
    assert sum(hi - lo for lo, hi in ranges) == total
    assert max(hi - lo for lo, hi in ranges) - min(hi - lo for lo, hi in ranges) <= 1


@pytest.mark.parametrize("method", integral.METHODS)
def test_parts_do_not_change_the_set_of_terms(method):
    """Сума частин дорівнює сумі однієї частини: ваги залежать від глобального номера вузла."""
    n, a, b = 1000, 0.0, 5.0
    h = (b - a) / n
    total = integral.points(method, n)
    whole = math.fsum(integral.terms("card", method, a, h, n, 0, total, P0, P1))
    pieces = [integral.terms("card", method, a, h, n, lo, hi, P0, P1) for lo, hi in integral.split(total, 7)]
    assert math.fsum(v for piece in pieces for v in piece) == pytest.approx(whole, rel=1e-15)


@pytest.mark.parametrize("method", integral.METHODS)
@pytest.mark.parametrize("order", integral.ORDERS)
def test_full_period_of_card_is_integrated_exactly(method, order):
    """О2.2: на [0; 16] похибка методу дорівнює нулю, лишається тільки округлення."""
    value = integral.sequential_integral("card", method, order, 0, 16, 1000, P0, P1)
    assert abs(value - 120.0) / 120.0 < 1e-13


@pytest.mark.parametrize("method, ratio", [("midpoint", 4), ("trapezoid", 4), ("simpson", 16)])
def test_order_of_convergence_on_the_test_function(method, ratio):
    """О2.2: на exp(t/4) похибка для n удвічі більша за похибку для 2n у 2^p разів (p = 2 або 4)."""
    ref = integral.reference("exp", 0, 16, P0, P1)
    e_n = integral.sequential_integral("exp", method, "kahan", 0, 16, 200, P0, P1) - ref
    e_2n = integral.sequential_integral("exp", method, "kahan", 0, 16, 400, P0, P1) - ref
    assert e_n / e_2n == pytest.approx(ratio, rel=0.01)


def test_compensated_summation_beats_sequential():
    """Д2.4: мільйон однакових доданків 0.1 - послідовна сума накопичує помилку, Кехен і попарна - ні."""
    values = [0.1] * 1_000_000
    exact = math.fsum(values)
    errors = {}
    for order in integral.ORDERS:
        acc = integral.Accumulator(order)
        for start in range(0, len(values), 4096):  # порціями, як у частинах
            acc.add(values[start : start + 4096])
        errors[order] = abs(acc.value() - exact)
    assert errors["kahan"] <= 1e-9
    assert errors["pairwise"] < errors["sequential"]
    assert errors["sequential"] > 1e-7


def test_portion_size_does_not_change_the_sum():
    """Розмір порції (перевірка скасування) не змінює результату - сума накопичується наскрізно."""
    args = ("card", "trapezoid", "sequential", 0.0, 16.0, 10_000, P0, P1)
    assert integral.sequential_integral(*args, portion=97) == integral.sequential_integral(*args, portion=100_000)
