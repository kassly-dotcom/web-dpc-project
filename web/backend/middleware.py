"""О1.6. X-Request-ID у кожній відповіді й рядок журналу JSON на кожен запит.

Ідентифікатор запиту:
- якщо клієнт або nginx уже передав X-Request-ID у безпечному форматі, використовуємо його
  (тоді рядок журналу nginx і рядок журналу екземпляра мають той самий request_id);
- інакше генеруємо UUID.
Той самий ідентифікатор потрапляє в тіло Problem Details (problems.py читає request.state).

Рядок журналу: time, instance, request_id, method, route (ШАБЛОН маршруту, напр.
/v1/cycles/{cycle_id}, а не конкретна адреса), status, duration_ms.
Заголовки, тіло й query не журналюються.
"""

import asyncio
import os
import re
import time
import uuid

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from . import drain
from .jsonlog import INSTANCE, log
from .problems import problem_response

_SANE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")

# Д2.6. Бюджет запиту: скільки екземпляр максимум працює над одним запитом. Не менший за
# очікування з'єднання + очікування ключа + інструкції (розрахунок - README, Д2.6) і менший
# за proxy_read_timeout nginx (30 с), щоб відповідь 503 дійшла до клієнта раніше за 504 nginx.
REQUEST_BUDGET_S = float(os.getenv("REQUEST_BUDGET_S", "12"))


async def observe(request: Request, call_next: RequestResponseEndpoint) -> Response:
    incoming = request.headers.get("x-request-id", "")
    request_id = incoming if _SANE_ID.match(incoming) else str(uuid.uuid4())
    request.state.request_id = request_id

    started = time.perf_counter()
    status = 500
    try:
        try:
            response = await asyncio.wait_for(call_next(request), REQUEST_BUDGET_S)
        except TimeoutError:
            log("http.budget_exceeded", request_id=request_id, budget_s=REQUEST_BUDGET_S)
            response = problem_response(request, 503, "request_budget_exceeded", "Service overloaded",
                                        "Request took longer than its time budget",
                                        headers={"Retry-After": "1"})
        except Exception as exc:  # noqa: BLE001 - відповідь будуємо тут, щоб вона теж мала заголовки
            log("http.unhandled_error", request_id=request_id, error=type(exc).__name__)
            response = problem_response(request, 500, "internal_error", "Internal server error")
        status = response.status_code
    finally:
        elapsed_ms = (time.perf_counter() - started) * 1000
        route = getattr(request.scope.get("route"), "path", "unmatched")
        log(
            "http.request",
            request_id=request_id,
            method=request.method,
            route=route,
            status=status,
            duration_ms=round(elapsed_ms, 1),
        )

    response.headers["X-Request-ID"] = request_id
    response.headers["X-Instance"] = INSTANCE
    if drain.draining():
        # О6.3. Наступний запит nginx має надіслати новим з'єднанням, а не в те, що зникне.
        response.headers["Connection"] = "close"
    return response


def install(app: FastAPI) -> None:
    app.middleware("http")(observe)
