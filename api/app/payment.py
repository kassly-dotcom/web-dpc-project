"""О1.3. Повільний виклик із картки C27 - оплата циклу, 200-700 мс.

Це імітація зовнішнього платіжного сервісу. Очікування зроблено через `await asyncio.sleep`,
тому поки один обробник «чекає на оплату», цикл подій виконує інші корутини: приймає нові
запити й обслуговує інших обробників. Звичайний time.sleep тут заблокував би весь сервіс.

PAYMENT_FAIL_RATE > 0 вмикає випадкові збої оплати - так можна показати стан failed.
"""

import asyncio
import random

from . import config


class PaymentError(Exception):
    """Платіжний сервіс не відповів або повернув помилку: запит завершується станом failed."""


async def charge(job, rnd: random.Random | None = None) -> float:
    """Оплатити цикл. Повертає тривалість виклику в мілісекундах."""
    rnd = rnd or random
    delay_ms = rnd.uniform(config.PAYMENT_MIN_MS, config.PAYMENT_MAX_MS)
    await asyncio.sleep(delay_ms / 1000)
    if config.PAYMENT_FAIL_RATE > 0 and rnd.random() < config.PAYMENT_FAIL_RATE:
        raise PaymentError(f"payment for cycle {job.cycle_id} failed")
    return delay_ms
