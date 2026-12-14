"""ЛР2. Маршрути розрахунку: POST /v1/compute, GET і DELETE /v1/compute/{id}.

POST без "async" чекає завершення й повертає 200 з результатом (О2.1). З "async": true повертає
одразу 202 і Location, розрахунок триває у фоні: GET показує стан і кількість активних частин,
DELETE скасовує (Д2.6). Сам розрахунок виконується в окремому потоці (asyncio.to_thread), тож
цикл подій api і далі приймає запити, а /health відповідає під час розрахунку.

Стани: running -> done | cancelled | failed. Розрахунки зберігаються лише в пам'яті процесу api
(останні COMPUTE_JOBS_KEPT завершених).
"""

import asyncio
import time
import uuid
from collections import OrderedDict
from typing import Any, Literal

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from . import auth, config, parallel
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)], tags=["compute"])


class ComputeIn(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    a: float = 0.0
    b: float = 16.0
    n: int = Field(ge=1)
    workers: int = Field(ge=1)
    method: Literal["midpoint", "trapezoid", "simpson"] = "midpoint"
    order: Literal["sequential", "pairwise", "kahan"] = "sequential"
    mode: Literal["local", "lock", "none"] = "local"
    function: Literal["card", "exp"] = "card"
    parts: int | None = Field(default=None, ge=1)
    batch: int = Field(default=1000, ge=1)
    pool: Literal["fresh", "warm"] = "fresh"
    profile: bool = False
    run_async: bool = Field(default=False, alias="async")


class Job:
    def __init__(self, body: ComputeIn, run: parallel.Run) -> None:
        self.id = uuid.uuid4().hex
        self.body = body
        self.run = run
        self.state = "running"
        self.result: dict[str, Any] | None = None
        self.error: str | None = None
        self.started = time.time()
        self.finished: float | None = None

    def view(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "state": self.state,
            "active_parts": self.run.active_parts() if self.state == "running" else 0,
            "cancel_requested": self.run.cancelled,
            "request": self.body.model_dump(by_alias=True),
            "result": self.result,
            "error": self.error,
        }


JOBS: OrderedDict[str, Job] = OrderedDict()
_tasks: set[asyncio.Task] = set()


def running() -> int:
    return sum(1 for job in JOBS.values() if job.state == "running")


def _remember(job: Job) -> None:
    JOBS[job.id] = job
    finished = [key for key, j in JOBS.items() if j.state != "running"]
    for key in finished[: max(0, len(finished) - config.COMPUTE_JOBS_KEPT)]:
        del JOBS[key]


async def _execute(job: Job) -> None:
    try:
        outcome = await asyncio.to_thread(job.run.execute)
    except Exception as exc:  # noqa: BLE001 - стан failed замість обірваного розрахунку
        job.state, job.error = "failed", type(exc).__name__
        log("compute.failed", id=job.id, error=type(exc).__name__)
    else:
        if outcome["cancelled"]:
            job.state = "cancelled"
        else:
            outcome.pop("cancelled")
            job.state, job.result = "done", outcome
    job.finished = time.time()
    log("compute.finished", id=job.id, state=job.state, wall_s=round(job.result["wall_s"], 4) if job.result else None)


def _task(body: ComputeIn) -> parallel.Task:
    task = parallel.Task(
        a=body.a,
        b=body.b,
        n=body.n,
        workers=body.workers,
        method=body.method,
        order=body.order,
        mode=body.mode,
        function=body.function,
        parts=body.parts,
        batch=body.batch,
        pool=body.pool,
        profile=body.profile,
    )
    try:
        task.validate()
    except ValueError as exc:
        raise Problem(400, "invalid-compute", "Invalid computation parameters", str(exc)) from exc
    return task


@router.post("/compute")
async def start_compute(body: ComputeIn) -> JSONResponse:
    task = _task(body)
    if body.run_async and body.pool == "warm":
        raise Problem(400, "invalid-compute", "Invalid computation parameters", "async works only with pool=fresh")
    job = Job(body, parallel.Run(task))
    _remember(job)
    log(
        "compute.started",
        id=job.id,
        n=task.n,
        workers=task.workers,
        method=task.method,
        mode=task.mode,
        asynchronous=body.run_async,
    )
    headers = {"Location": f"/v1/compute/{job.id}"}

    if body.run_async:
        background = asyncio.create_task(_execute(job))
        _tasks.add(background)
        background.add_done_callback(_tasks.discard)
        return JSONResponse(job.view(), status_code=202, headers=headers)

    await _execute(job)
    return JSONResponse(job.view(), status_code=200, headers=headers)


def _find(job_id: str) -> Job:
    job = JOBS.get(job_id)
    if job is None:
        raise Problem(404, "not-found", "Computation not found", f"no computation {job_id}")
    return job


@router.get("/compute/{job_id}")
async def get_compute(job_id: str) -> dict[str, Any]:
    return _find(job_id).view()


@router.delete("/compute/{job_id}", status_code=202)
async def cancel_compute(job_id: str) -> dict[str, Any]:
    job = _find(job_id)
    if job.state == "running":
        job.run.cancel()
        log("compute.cancel", id=job.id, active_parts=job.run.active_parts())
    return job.view()
