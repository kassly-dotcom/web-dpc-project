"""О6.1. Програми прання й сушіння та прапорець, що відкриває нові програми.

Попередня версія (ЛР1-ЛР5) знала чотири програми, і цикл завжди споживав потужність машини.
Нова версія додає програми з власною потужністю. Поки прапорець program_power вимкнено, нові
програми для клієнта не існують: відповідь така сама, як у попередньої версії (422). Тому під час
оновлення не має значення, на який екземпляр потрапив запит.
"""

from typing import Annotated, Literal

from fastapi import APIRouter, Depends

from . import flags
from .auth import current_user_id
from .problems import ProblemError

FLAG = "program_power"

# power_w = None - потужність машини, як у попередній версії.
PROGRAMS = {
    "standard_wash": {"kind": "washer", "duration_min": 60, "price_kopecks": 5000, "power_w": None},
    "quick_wash": {"kind": "washer", "duration_min": 30, "price_kopecks": 3000, "power_w": None},
    "standard_dry": {"kind": "dryer", "duration_min": 45, "price_kopecks": 4000, "power_w": None},
    "quick_dry": {"kind": "dryer", "duration_min": 25, "price_kopecks": 2500, "power_w": None},
    # ЛР6: програми з власною потужністю.
    "eco_wash": {"kind": "washer", "duration_min": 90, "price_kopecks": 4000, "power_w": 1200},
    "delicate_wash": {"kind": "washer", "duration_min": 40, "price_kopecks": 4500, "power_w": 1500},
    "eco_dry": {"kind": "dryer", "duration_min": 70, "price_kopecks": 3000, "power_w": 1000},
}
Program = Literal["standard_wash", "quick_wash", "standard_dry", "quick_dry",
                  "eco_wash", "delicate_wash", "eco_dry"]

# Запит клієнта, який не знає про вибір програми, отримує попередні параметри циклу.
DEFAULT_PROGRAM = {"washer": "standard_wash", "dryer": "standard_dry"}


def is_new(program: str) -> bool:
    return PROGRAMS[program]["power_w"] is not None


def available() -> list[str]:
    enabled = flags.enabled(FLAG)
    return [name for name in PROGRAMS if enabled or not is_new(name)]


def require_available(program: str | None) -> None:
    """Нова програма за вимкненого прапорця - 422, як у попередньої версії."""
    if program is None or not is_new(program) or flags.enabled(FLAG):
        return
    allowed = ", ".join(f"'{name}'" for name in available())
    raise ProblemError(422, "validation_error", "Validation error", "1 field is invalid",
                       errors=[{"field": "body.program", "message": f"Input should be one of {allowed}"}])


def cycle_power(program: str, machine_power_w: int) -> int:
    """Скільки ват резервує цикл: за програмою, але не більше за потужність машини."""
    own = PROGRAMS[program]["power_w"]
    return machine_power_w if own is None else min(own, machine_power_w)


router = APIRouter(prefix="/v1/programs", tags=["cycles"])


@router.get("")
def list_programs(_user: Annotated[str, Depends(current_user_id)]):
    """Програми, які зараз можна обрати. Клієнт будує вибір за цим списком, а не за своїм."""
    return {"items": [{"id": name, "default": name in DEFAULT_PROGRAM.values(), "currency": "UAH",
                       **PROGRAMS[name]} for name in available()]}
