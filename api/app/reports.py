"""ЛР4: запуск звіту Spark, стан операції та незалежний еталон."""

import json
import os
from pathlib import Path
from typing import Literal

import httpx
from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from . import auth, config
from .problems import Problem

router = APIRouter(
    prefix="/v1/reports/main",
    dependencies=[Depends(auth.require_token)],
    tags=["reports"],
)

ROOT = Path(os.getenv("REPORT_DATA_DIR", "/data/lr4"))
Dataset = Literal["small", "large"]


class RefreshIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset: Dataset = "small"

    mode: Literal[
        "baseline", "salt", "aqe", "broadcast", "shuffle"
    ] = "baseline"

    partitions: int = Field(default=16, ge=2, le=128)
    fault_delay_s: int = Field(default=0, ge=0, le=10)


def read_json(path):
    if not path.exists():
        return None

    return json.loads(path.read_text())


def current():
    return read_json(ROOT / "reports" / "current.json")


async def runner(method, path, **kwargs):
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.request(
                method,
                config.RUNNER_URL.rstrip("/") + path,
                **kwargs,
            )
    except httpx.RequestError as exc:
        raise Problem(
            503, "spark-unavailable", "Spark runner unavailable"
        ) from exc

    if response.status_code == 409:
        raise Problem(
            409, "report-running", "Report is already running"
        )

    if response.is_error:
        raise Problem(
            503, "spark-error", "Spark runner request failed"
        )

    return response.json()


@router.post("/refresh", status_code=202)
async def refresh(body: RefreshIn | None = None):
    body = body or RefreshIn()
    dataset = ROOT / body.dataset

    if not (dataset / "reference.json").exists():
        raise Problem(
            404, "dataset-not-found", "Report dataset not found"
        )

    job = await runner(
        "POST",
        "/jobs",
        json={
            "script": "report.py",
            "args": [
                "--facts", str(dataset / "history"),
                "--dim", str(dataset / "dorms"),
                "--dataset", body.dataset,
                "--mode", body.mode,
                "--partitions", str(body.partitions),
                "--fault-delay-s", str(body.fault_delay_s),
                "--out", str(ROOT / "reports" / "runs" / "{run}"),
                "--pointer", str(ROOT / "reports" / "current.json"),
            ],
        },
    )

    return JSONResponse(
        {"run": job["run"], "state": job["state"], "job": job},
        status_code=202,
        headers={
            "Location": "/v1/reports/main",
            "Retry-After": "1",
        },
    )


@router.get("")
async def get_report():
    try:
        jobs = await runner("GET", "/jobs")
        job = next(
            (j for j in jobs["jobs"] if j["script"] == "report.py"),
            {"state": "idle"},
        )
    except Problem:
        job = {"state": "unavailable"}

    pointer = current()

    if pointer is None:
        return {"job": job, "rows": [], "report": None}

    result = read_json(
        ROOT / "reports" / "runs" / pointer["run"] / "report.json"
    )

    rows = result.pop("rows")

    return {
        "job": job,
        "report": result,
        "rows": rows,
    }


@router.get("/reference")
async def get_reference(dataset: Dataset | None = None):
    if dataset is None:
        pointer = current()
        dataset = pointer["dataset"] if pointer else "small"

    result = read_json(ROOT / dataset / "reference.json")

    if result is None:
        raise Problem(
            404, "reference-not-found", "Reference not found"
        )

    return result
