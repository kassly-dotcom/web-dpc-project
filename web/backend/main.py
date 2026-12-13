import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import middleware
from .cycles import router as cycles_router
from .jsonlog import INSTANCE
from .machines import router as machines_router
from .problems import install_problem_handlers

app = FastAPI(
    title="Dormitory Laundry API",
    version="0.1.0"
)

install_problem_handlers(app)
app.include_router(machines_router)
app.include_router(cycles_router)

# Клієнт О1.7 — окрема вебсторінка на іншому походженні (http://localhost:8083),
# тому браузеру потрібен дозвіл CORS. Лише перелічені походження, без "*".
# Повне налаштування захисту браузерних запитів — пункт О3.3.
CORS_ORIGINS = [
    o.strip()
    for o in os.getenv("CORS_ORIGINS", "http://localhost:8083,http://127.0.0.1:8083").split(",")
    if o.strip()
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type", "X-User-Id", "X-Request-ID"],
    expose_headers=["Location", "X-Request-ID", "X-Instance"],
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
