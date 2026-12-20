"""О3.1–О3.4. Розподілене виконання задач і приймання ефектів."""

import asyncio
import hmac
import random
import secrets
from dataclasses import dataclass

import httpx
import ray
from fastapi import APIRouter, Header

from . import config, db, payment, resource
from .faults import fault
from .jsonlog import log
from .problems import Problem
from .workers import Job


@dataclass
class PendingEffect:
    job: Job
    token: str
    lock: asyncio.Lock


_pending: dict[str, PendingEffect] = {}

in_flight = 0
peak_in_flight = 0

router = APIRouter(prefix="/internal", include_in_schema=False)


def connect() -> None:
    ray.init(address=config.RAY_ADDRESS)


def disconnect() -> None:
    ray.shutdown()


@router.post("/cycle-effects/{job_id}")
async def receive_effect(
    job_id: str,
    x_effect_token: str = Header(default="")
):
    """Приймання результату від виконавця поточної задачі."""

    pending = _pending.get(job_id)

    if pending is None or not hmac.compare_digest(
        x_effect_token.encode(), pending.token.encode()
    ):
        raise Problem(403, "forbidden", "Invalid effect token")

    async with pending.lock:
        if _pending.get(job_id) is not pending:
            raise Problem(403, "forbidden", "Effect is no longer pending")

        # Д3.4. Імітація повільного приймача ефектів.
        if config.RECEIVER_DELAY_MS > 0:
            await asyncio.sleep(config.RECEIVER_DELAY_MS / 1000)
        reason = await resource.accept_effect(pending.job)
        decision = "done" if reason is None else "rejected"

        log(
            "effect.received",
            cycle_id=pending.job.cycle_id,
            decision=decision,
        )

        return {"reason": reason}


@ray.remote(max_retries=3, retry_exceptions=False)
def process_cycle(job: Job, token: str) -> dict:

    log("ray.task.started", cycle_id=job.cycle_id)

    asyncio.run(
        payment.charge(job, rnd=random.Random(job.cycle_id))
    )

    # Передаємо результат приймачу ефекту.
    response = httpx.post(
        f"http://api:8000/internal/cycle-effects/{job.id}",
        headers={"X-Effect-Token": token},
        timeout=30.0,
        trust_env=False,
    )

    response.raise_for_status()
    reason = response.json()["reason"]

    # О3.4. Ефект уже зафіксовано, але задачу Ray ще не завершено.
    fault("after_effect_before_ack")

    log(
        "ray.task.finished",
        cycle_id=job.cycle_id,
        node_id=ray.get_runtime_context().get_node_id(),
    )

    return {"cycle_id": job.cycle_id, "reason": reason}


async def execute(job: Job) -> str | None:
    """Подання задачі Ray та очікування її завершення."""

    global in_flight, peak_in_flight

    pending = PendingEffect(
        job,
        secrets.token_urlsafe(32),
        asyncio.Lock(),
    )

    _pending[job.id] = pending

    def run_task():
        return ray.get(
            process_cycle.remote(job, pending.token)
        )

    in_flight += 1
    peak_in_flight = max(peak_in_flight, in_flight)

    try:
        result = await asyncio.to_thread(run_task)

        if result["cycle_id"] != job.cycle_id:
            raise RuntimeError("Invalid effect key")

        return result["reason"]

    except Exception:
        # Якщо підтвердження втрачено остаточно, читаємо збережене рішення.
        async with pending.lock:
            _pending.pop(job.id, None)

            async with db.connection() as conn:
                saved = await (
                    await conn.execute(
                        """
                        SELECT reason FROM cycle_start_effect
                        WHERE cycle_id = %s AND job_id = %s
                        """,
                        (job.cycle_id, int(job.id)),
                    )
                ).fetchone()

        if saved is not None:
            log("effect.recovered", cycle_id=job.cycle_id)
            return saved["reason"]

        raise

    finally:
        _pending.pop(job.id, None)
        in_flight -= 1