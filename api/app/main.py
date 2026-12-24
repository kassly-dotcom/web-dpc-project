"""The `api` process: `uvicorn app.main:app --host 0.0.0.0 --port 8000`.

Where each lab plugs in (item numbers of the guide):
  TODO (O1.1-O1.5, D1.4) the receiver route of your card (202), the bounded queue and
                    the worker pool started in `lifespan`, the shared resource and its lock, the
                    time log; metrics.gauge("queue_length", ...) for /metrics (O1.5)
  O2.1-O2.4, D2.4, D2.6  POST /v1/compute and its state (compute.py), the parallel computation
                    (parallel.py, integral.py), cancel; TODO (D2.5) the histogram
  TODO (O3.1-O3.4, D3.3, D3.4)  Ray tasks (this image also runs ray-head and ray-worker), the effect
                    table and fault("after_effect_before_ack")
  TODO (O4.2)       POST /v1/reports/main/refresh calls the given Spark runner (RUNNER_URL)
  O5.1-O5.5         GET /v1/panel (windows of spark/jobs/stream.py in PostgreSQL), GET /v1/panel/batch
                    and POST /v1/panel/batch/refresh (spark/jobs/panel_batch.py) - panel.py
  O6.1-O6.3         GET /v1/coordinator, POST /v1/coordinator/generations, POST /v1/permits, GET /v1/history,
                    GET /v1/history/check - coordination.py; coordinators are separate processes (coordinator/)
Protect your /v1 routers with `dependencies=[Depends(auth.require_token)]`.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import compute, config, cycle_starts, db, metrics, middleware, parallel, problems, resource, service, timing
from . import coordination, panel, reports
from .jsonlog import log
from .workers import WorkerPool

# О3.1. Вибір локального або розподіленого виконання.
if config.EXECUTION == "ray":
    from . import ray_tasks

    pool = WorkerPool(
        cycle_starts.queue,
        cycle_starts.STORE,
        ray_tasks.execute,
        size=config.IN_FLIGHT_LIMIT,
        pay=None,
    )
else:
    pool = WorkerPool(
        cycle_starts.queue,
        cycle_starts.STORE,
        resource.start_cycle,
        size=config.WORKERS,
    )


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    if config.EXECUTION == "ray":
        ray_tasks.connect()
    pool.start()
    log("api.started", workers=pool.size, queue_capacity=config.QUEUE_CAPACITY)

    yield

    await pool.stop()
    if config.EXECUTION == "ray":
        ray_tasks.disconnect()
    parallel.shutdown_warm_pools()  # ЛР2: процеси теплого пулу розрахунку
    # TODO (D1.4): stop accepting, process what was accepted, then stop the workers
    await db.close_pool()
    log("api.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[config.CLIENT_ORIGIN],
    allow_methods=["*"],
    allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
    expose_headers=["Location", "Retry-After", "X-Request-ID"],
)
problems.install(app)
app.include_router(service.router)
app.include_router(cycle_starts.router)
app.include_router(reports.router)
app.include_router(compute.router)  # ЛР2
app.include_router(panel.router)  # ЛР5
app.include_router(coordination.router)  # ЛР6
if config.EXECUTION == "ray":
    app.include_router(ray_tasks.router)

# O1.5: values of /metrics that only the service knows
metrics.gauge("queue_length", cycle_starts.queue.qsize)
metrics.gauge("queue_capacity", lambda: config.QUEUE_CAPACITY)
metrics.gauge("queue", cycle_starts.ADMISSION.snapshot)  # O1.2: reserved, max_depth, accepted
metrics.gauge("workers", lambda: pool.running)
metrics.gauge("processing", lambda: pool.busy)
metrics.gauge("rejected_429", lambda: cycle_starts.ADMISSION.refused)
metrics.gauge("finished", lambda: dict(pool.finished))
metrics.gauge("stages_ms", timing.summary)
metrics.gauge("compute_running", compute.running)  # ЛР2: розрахунки, що зараз виконуються

# О3.2. Моніторинг кількості незавершених задач Ray.
if config.EXECUTION == "ray":
    metrics.gauge("ray_in_flight", lambda: ray_tasks.in_flight)
    metrics.gauge("ray_in_flight_peak", lambda: ray_tasks.peak_in_flight)
    metrics.gauge("ray_in_flight_limit", lambda: config.IN_FLIGHT_LIMIT)
