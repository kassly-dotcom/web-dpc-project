"""О1.4. ЗАГЛУШКА для локальної перевірки О1.3 (повну версію з режимами locked/unprotected
і дослідом робить Ангеліна).

Предметна зміна - запуск циклу: виділити power_w на поверсі, якщо used_w + power_w <= limit_w.
Перевірка й зміна - одна атомарна інструкція UPDATE ... WHERE (рядок блокується базою),
тому два обробники не можуть разом перевищити ліміт.
"""

from . import db
from .workers import Job


async def start_cycle(job: Job) -> str | None:
    """None - потужність виділено (цикл запущено); рядок - причина відхилення."""
    async with db.connection() as conn:
        cur = await conn.execute(
            """UPDATE floor_power SET used_w = used_w + %s
               WHERE floor_id = %s AND used_w + %s <= limit_w""",
            (job.power_w, int(job.floor_id), job.power_w),
        )
        if cur.rowcount == 0:
            return f"floor {job.floor_id} power limit exceeded"
    return None
