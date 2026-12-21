"""Зовнішній симулятор контролера машини з оплатою."""

import hashlib
import json
import os
import random
import sqlite3
import time
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field

DB_PATH = os.getenv("SIMULATOR_DB_PATH", "/data/simulator.sqlite3")
MIN_DELAY_S = float(os.getenv("SIMULATOR_MIN_DELAY_S", "2"))
MAX_DELAY_S = float(os.getenv("SIMULATOR_MAX_DELAY_S", "5"))
FAIL_RATE = float(os.getenv("PAYMENT_FAIL_RATE", "0.1"))

app = FastAPI(title="Laundry Payment Simulator")


class StartRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    operation_id: str
    cycle_id: str
    machine_id: str
    program: str
    duration_min: int = Field(gt=0)
    price_kopecks: int = Field(gt=0)
    power_w: int = Field(gt=0)


def connect():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row

    conn.executescript("""
        CREATE TABLE IF NOT EXISTS simulator_requests (
            operation_id TEXT PRIMARY KEY,
            request_hash TEXT NOT NULL,
            response_json TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        );

        CREATE TABLE IF NOT EXISTS external_effects (
            effect_id TEXT PRIMARY KEY,
            operation_id TEXT NOT NULL UNIQUE,
            cycle_id TEXT NOT NULL,
            machine_id TEXT NOT NULL,
            payment_id TEXT NOT NULL,
            amount_kopecks INTEGER NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
    """)

    return conn


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/start")
def start(
    body: StartRequest,
    idempotency_key: str = Header(alias="Idempotency-Key"),
):
    if idempotency_key != body.operation_id:
        raise HTTPException(422, "Idempotency-Key must equal operation_id")

    data = body.model_dump()
    request_hash = hashlib.sha256(
        json.dumps(data, sort_keys=True).encode()
    ).hexdigest()

    conn = connect()

    try:
        # Серіалізуємо запити з однаковим ключем.
        conn.execute("BEGIN IMMEDIATE")

        existing = conn.execute(
            """
            SELECT request_hash, response_json
            FROM simulator_requests
            WHERE operation_id = ?
            """,
            (body.operation_id,),
        ).fetchone()

        if existing:
            if existing["request_hash"] != request_hash:
                raise HTTPException(
                    409, "Idempotency key reused with different request"
                )

            result = json.loads(existing["response_json"])
            conn.commit()

            from fastapi.responses import JSONResponse
            return JSONResponse(
                result,
                headers={"Idempotent-Replayed": "true"},
            )

        # Імітація роботи зовнішнього контролера.
        time.sleep(random.uniform(MIN_DELAY_S, MAX_DELAY_S))

        if random.random() < FAIL_RATE:
            result = {
                "operation_id": body.operation_id,
                "outcome": "declined",
                "reason": "payment_declined",
                "started": False,
            }
        else:
            payment_id = str(uuid4())
            effect_id = str(uuid4())

            result = {
                "operation_id": body.operation_id,
                "outcome": "succeeded",
                "payment_id": payment_id,
                "effect_id": effect_id,
                "started": True,
            }

        response_json = json.dumps(result)

        conn.execute(
            """
            INSERT INTO simulator_requests
                (operation_id, request_hash, response_json)
            VALUES (?, ?, ?)
            """,
            (body.operation_id, request_hash, response_json),
        )

        if result["outcome"] == "succeeded":
            conn.execute(
                """
                INSERT INTO external_effects
                    (effect_id, operation_id, cycle_id,
                     machine_id, payment_id, amount_kopecks)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    result["effect_id"],
                    body.operation_id,
                    body.cycle_id,
                    body.machine_id,
                    result["payment_id"],
                    body.price_kopecks,
                ),
            )

        conn.commit()
        return result

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


@app.get("/effects")
def get_effects(operation_id: str | None = None):
    conn = connect()

    try:
        if operation_id:
            rows = conn.execute(
                """
                SELECT * FROM external_effects
                WHERE operation_id = ?
                ORDER BY created_at
                """,
                (operation_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM external_effects ORDER BY created_at"
            ).fetchall()

        items = [dict(row) for row in rows]
        return {"count": len(items), "items": items}

    finally:
        conn.close()
