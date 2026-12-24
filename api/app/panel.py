"""ЛР5: GET /v1/panel - фіналізовані вікна потокової задачі; GET /v1/panel/batch - ті самі вікна
пакетним розрахунком; POST /v1/panel/batch/refresh - запустити пакетний розрахунок у Spark.

Вікно: floor_id, window_start, window_end (UTC, ISO 8601 з Z), avg_power_w - середня сумарна
потужність поверху за хвилину, moments - скільки 10-секундних моментів увійшло, events - скільки
різних подій. До кожного вікна додано ліміт поверху з floor_power, поріг 90 % ліміту (картка C27)
і ознаку over_threshold (середня потужність не менша за поріг).
"""

import json
from pathlib import Path
from typing import Any

import httpx
from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from . import auth, config, db
from .problems import Problem

router = APIRouter(prefix="/v1/panel", dependencies=[Depends(auth.require_token)], tags=["panel"])

THRESHOLD = 0.9
ISO = 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'
BATCH_SCRIPT = "panel_batch.py"


def _root() -> Path:
    return Path(config.PANEL_DATA_DIR)


def with_threshold(window: dict[str, Any], limits: dict[int, int]) -> dict[str, Any]:
    limit = limits.get(window["floor_id"])
    threshold = THRESHOLD * limit if limit is not None else None
    return {
        **window,
        "limit_w": limit,
        "threshold_w": threshold,
        "over_threshold": threshold is not None and window["avg_power_w"] >= threshold,
    }


async def _limits() -> dict[int, int]:
    async with db.connection() as conn:
        rows = await (await conn.execute("SELECT floor_id, limit_w FROM floor_power")).fetchall()
    return {row["floor_id"]: row["limit_w"] for row in rows}


@router.get("")
async def get_panel() -> dict[str, Any]:
    async with db.connection() as conn:
        rows = await (
            await conn.execute(
                f"""SELECT w.floor_id, to_char(w.window_start AT TIME ZONE 'UTC', '{ISO}') AS window_start,
                           to_char(w.window_end AT TIME ZONE 'UTC', '{ISO}') AS window_end,
                           w.avg_power_w, w.moments, w.events, w.batch_id,
                           to_char(w.written_at AT TIME ZONE 'UTC', '{ISO}') AS written_at, f.limit_w
                    FROM panel_windows w LEFT JOIN floor_power f USING (floor_id)
                    ORDER BY w.floor_id, w.window_start"""
            )
        ).fetchall()
        stream = await (
            await conn.execute(
                f"""SELECT p.stream AS name, p.watermark_s, p.dedup, max(p.batch_id) AS last_batch_id,
                           to_char(max(p.watermark) AT TIME ZONE 'UTC', '{ISO}') AS watermark,
                           sum(p.input_rows)::bigint AS input_rows, sum(p.dropped_events)::bigint AS dropped_events,
                           (SELECT count(*) FROM stream_batches b WHERE b.stream = p.stream) AS written_batches,
                           (SELECT coalesce(sum(replays), 0) FROM stream_batches b WHERE b.stream = p.stream)
                             AS replayed_batches
                    FROM stream_progress p
                    WHERE p.stream = (SELECT stream FROM stream_progress ORDER BY recorded_at DESC LIMIT 1)
                    GROUP BY p.stream, p.watermark_s, p.dedup"""
            )
        ).fetchone()
    limits = {row["floor_id"]: row["limit_w"] for row in rows if row["limit_w"] is not None}
    windows = [with_threshold({k: v for k, v in row.items() if k != "limit_w"}, limits) for row in rows]
    return {"windows": windows, "stream": stream}


async def _runner(method: str, path: str, **kwargs: Any) -> Any:
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.request(method, config.RUNNER_URL.rstrip("/") + path, **kwargs)
    except httpx.RequestError as exc:
        raise Problem(503, "spark-unavailable", "Spark runner unavailable") from exc
    if response.status_code == 409:
        raise Problem(409, "panel-batch-running", "Panel batch is already running")
    if response.is_error:
        raise Problem(503, "spark-error", "Spark runner request failed", response.text[:300])
    return response.json()


@router.post("/batch/refresh", status_code=202)
async def refresh_batch() -> JSONResponse:
    root = _root()
    job = await _runner(
        "POST",
        "/jobs",
        json={
            "script": BATCH_SCRIPT,
            "py_files": ["panel_rules.py"],
            "args": ["--topic", config.EVENTS_TOPIC, "--out", str(root / "batch" / "runs" / "{run}"),
                     "--pointer", str(root / "batch" / "current.json")],
        },
    )
    return JSONResponse({"run": job["run"], "state": job["state"], "job": job}, status_code=202,
                        headers={"Location": "/v1/panel/batch", "Retry-After": "2"})


@router.get("/batch")
async def get_batch() -> dict[str, Any]:
    try:
        jobs = await _runner("GET", "/jobs")
        job = next((j for j in jobs["jobs"] if j["script"] == BATCH_SCRIPT), {"state": "idle"})
    except Problem:
        job = {"state": "unavailable"}
    pointer = _root() / "batch" / "current.json"
    if not pointer.exists():
        return {"windows": [], "batch": None, "job": job}
    result = json.loads(Path(json.loads(pointer.read_text())["path"]).read_text())
    limits = await _limits()
    windows = [with_threshold(window, limits) for window in result.pop("windows")]
    return {"windows": windows, "batch": result, "job": job}
