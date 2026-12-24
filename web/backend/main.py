import os
import threading
import asyncio

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from . import auth, db, drain, flags, idempotency, middleware, ratelimit, staff
from .cycles import router as cycles_router
from .operations import router as operations_router
from .jsonlog import INSTANCE, log
from .ws_tickets import router as ws_tickets_router
from .ws import router as ws_router
from .ws_consumer import consume_notifications
from .machines import router as machines_router
from .problems import install_problem_handlers
from .programs import router as programs_router
from .notifications import router as notifications_router

PURGE_EVERY_S = float(os.getenv("PURGE_EVERY_S", "60"))


def _purge_loop(stop: threading.Event) -> None:
    """О2.2. Прострочені ключі прибираються порціями окремою регулярною задачею
    (і лічильники Д2.1 старші за годину). Працює на кожному екземплярі: DELETE за ctid
    із LIMIT безпечний для одночасного запуску."""
    while not stop.wait(PURGE_EVERY_S):
        try:
            with db.engine.connect() as conn:
                keys = idempotency.purge_expired(conn)
                windows = ratelimit.purge_old_windows(conn)
            if keys or windows:
                log("purge.done", idempotency_keys=keys, rate_windows=windows)
        except Exception as exc:  # noqa: BLE001 - прибирання не має зупиняти сервер
            log("purge.failed", error=type(exc).__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    stop = threading.Event()

    purge_thread = threading.Thread(
        target=_purge_loop,
        args=(stop,),
        daemon=True,
        name="purge",
    )

    purge_thread.start()

    if flags.FLAGS_URL:
        threading.Thread(target=flags.poll, args=(stop,), daemon=True, name="flags").start()

    consumer_thread = None

    if os.getenv("KAFKA_BOOTSTRAP"):
        loop = asyncio.get_running_loop()

        consumer_thread = threading.Thread(
            target=consume_notifications,
            args=(stop, loop),
            daemon=True,
            name="ws-consumer",
        )

        consumer_thread.start()

    try:
        yield

    finally:
        stop.set()

        if consumer_thread is not None:
            await asyncio.to_thread(
                consumer_thread.join, 10
            )

        db.engine.dispose()


app = FastAPI(
    title="Dormitory Laundry API",
    version="6.0.0",
    lifespan=lifespan,
)

install_problem_handlers(app)
app.include_router(auth.router)
app.add_api_route("/v1/me", auth.me, methods=["GET"], tags=["auth"])
app.include_router(staff.router)
app.include_router(machines_router)
app.include_router(programs_router)
app.include_router(cycles_router)
app.include_router(operations_router)
app.include_router(ws_tickets_router)
app.include_router(ws_router)
app.include_router(notifications_router)

# Клієнт О1.7 — окрема вебсторінка на іншому походженні (http://localhost:8083),
# тому браузеру потрібен дозвіл CORS. Лише перелічені походження, без "*".
# Повне налаштування захисту браузерних запитів — пункт О3.3.
CORS_ORIGINS = [
    o.strip()
    for o in os.getenv("CORS_ORIGINS", "http://localhost:8083,http://127.0.0.1:8083").split(",")
    if o.strip()
]
app.state.ws_origins = set(CORS_ORIGINS)
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "PATCH"],
    allow_headers=["Content-Type", "Authorization", "X-Request-ID", "Idempotency-Key", "If-Match"],
    expose_headers=["Location", "X-Request-ID", "X-Instance", "ETag", "Retry-After",
                    "Idempotent-Replayed"],
)

# О1.6. Додається останнім, тому стоїть зовні: X-Request-ID і рядок журналу
# отримує кожна відповідь, зокрема помилки й відповіді CORS.
middleware.install(app)


@app.get("/")
def root():
    return {"message": "Welcome to Dormitory Laundry"}


@app.get("/health")
def health():
    """О1.6. Живучість процесу: без звернення до бази, лише назва екземпляра."""
    return {"status": "ok", "instance": INSTANCE}


@app.get("/ready")
def ready():
    """О6.3. Готовність приймати запити: процес не завершується і база відповідає. На відміну від
    /health, відмова тут означає «не надсилай сюди роботу», а не «процес завис»."""
    if drain.draining():
        reason = "draining"
    else:
        try:
            with db.engine.connect() as conn:
                conn.exec_driver_sql("SELECT 1")
            return {"status": "ready", "instance": INSTANCE}
        except SQLAlchemyError:
            reason = "database_unavailable"
    return JSONResponse({"status": "not_ready", "reason": reason, "instance": INSTANCE},
                        status_code=503, headers={"Retry-After": "1"})
