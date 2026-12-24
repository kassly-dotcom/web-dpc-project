"""ЛР6: ресурс координованої ролі картки C27 «балансувальник потужності поверху».

Захищений запис - дозвіл старту циклу (start_permit). Його пише лише власник ролі, і ресурс
перевіряє покоління сам, в одній транзакції з предметною зміною та записом історії (О6.2):

  POST /v1/coordinator/generations   новий власник реєструє своє покоління (create_revision ключа
                                     ролі в etcd); приймається лише покоління, більше за зареєстроване
  POST /v1/permits                   дозвіл старту циклу з поколінням; приймається лише для поточного
                                     зареєстрованого покоління, застаріле й незареєстроване - 409
  GET  /v1/coordinator               власник і покоління з etcd та зареєстроване покоління (О6.1)
  GET  /v1/history                   історія операцій ресурсу (О6.3)
  GET  /v1/history/check             одна перевірка: інваріант поверхів і відсутність прийнятих
                                     записів старого покоління після реєстрації нового (О6.3)
  POST /v1/permit-requests,          цикли, що чекають на дозвіл (у спільному проєкті - від Web),
  GET  /v1/permit-requests           і бюджет поверхів, з якого балансувальник ухвалює рішення

FENCING=off (лише для досліду на окремих тестових даних) вимикає перевірку покоління: дозвіл
приймається з будь-яким поколінням, а в історії лишається, з яким саме.
"""

import base64
from datetime import datetime
from typing import Any

import httpx
from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from . import auth, config, db
from .jsonlog import log
from .problems import Problem

ROLE = "floor-balancer"
ROLE_KEY = f"/roles/{ROLE}"
ISO = 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)], tags=["coordination"])


class Generation(BaseModel):
    owner: str = Field(min_length=1, max_length=100)
    generation: int = Field(gt=0)


class PermitRequest(BaseModel):
    cycle_id: int = Field(gt=0)
    machine_id: int = Field(gt=0)
    floor_id: int = Field(gt=0)
    power_w: int = Field(gt=0)
    slot_start: datetime


class Permit(BaseModel):
    cycle_id: int = Field(gt=0)
    owner: str = Field(min_length=1, max_length=100)
    generation: int = Field(gt=0)


def decide(current: dict[str, Any] | None, generation: int, fencing: bool) -> str | None:
    """Чи приймає ресурс запис з цим поколінням; повертає причину відхилення або None.

    Приймається лише поточне зареєстроване покоління. Менше - старий власник (stale-generation),
    більше - власник, який ще не зареєстрував покоління (unregistered-generation).
    """
    if not fencing:
        return None
    if current is None:
        return "no-registered-generation"
    if generation < current["generation"]:
        return "stale-generation"
    if generation > current["generation"]:
        return "unregistered-generation"
    return None


async def _history(conn: Any, op: str, owner: str, generation: int, current: int | None, accepted: bool,
                   reason: str | None, permit: dict[str, Any] | None = None) -> int:
    permit = permit or {}
    row = await (await conn.execute(
        "INSERT INTO coordination_log (op, role, owner, generation, current_generation, cycle_id, floor_id, "
        "power_w, accepted, reason, fencing) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING seq",
        (op, ROLE, owner, generation, current, permit.get("cycle_id"), permit.get("floor_id"),
         permit.get("power_w"), accepted, reason, config.FENCING),
    )).fetchone()
    return row["seq"]


@router.post("/coordinator/generations")
async def register_generation(body: Generation) -> JSONResponse:
    """О6.2: новий власник реєструє покоління. Рядок ролі блокується (FOR UPDATE), тож реєстрація
    й дозволи впорядковані: дозвіл бачить або старе покоління, або вже нове."""
    async with db.connection() as conn, conn.transaction():
        current = await (await conn.execute(
            "SELECT generation, owner FROM role_generation WHERE role = %s FOR UPDATE", (ROLE,))).fetchone()
        current_gen = current["generation"] if current else None

        if current and body.generation == current_gen and body.owner == current["owner"]:
            return JSONResponse({"role": ROLE, "owner": body.owner, "generation": body.generation,
                                 "registered": True, "repeated": True})
        if current and body.generation <= current_gen:
            seq = await _history(conn, "register", body.owner, body.generation, current_gen, False,
                                 "stale-generation")
            log("generation.rejected", owner=body.owner, generation=body.generation, current=current_gen, seq=seq)
            raise Problem(409, "stale-generation", "Generation is not newer than the registered one",
                          f"registered {current_gen}, got {body.generation}", current_generation=current_gen)

        await conn.execute(
            "INSERT INTO role_generation (role, generation, owner) VALUES (%s, %s, %s) "
            "ON CONFLICT (role) DO UPDATE SET generation = EXCLUDED.generation, owner = EXCLUDED.owner, "
            "registered_at = now()",
            (ROLE, body.generation, body.owner),
        )
        seq = await _history(conn, "register", body.owner, body.generation, current_gen, True, None)

    log("generation.registered", owner=body.owner, generation=body.generation, previous=current_gen, seq=seq)
    return JSONResponse({"role": ROLE, "owner": body.owner, "generation": body.generation, "registered": True,
                         "previous_generation": current_gen, "seq": seq}, status_code=201)


@router.post("/permits")
async def grant_permit(body: Permit) -> JSONResponse:
    """О6.2: дозвіл старту циклу. Перевірка покоління, сам дозвіл і запис історії - одна транзакція."""
    async with db.connection() as conn, conn.transaction():
        current = await (await conn.execute(
            "SELECT generation, owner FROM role_generation WHERE role = %s FOR UPDATE", (ROLE,))).fetchone()
        current_gen = current["generation"] if current else None
        request = await (await conn.execute(
            "SELECT cycle_id, floor_id, power_w FROM permit_request WHERE cycle_id = %s", (body.cycle_id,))).fetchone()
        if request is None:
            raise Problem(404, "permit-request-not-found", "No such waiting cycle", f"cycle {body.cycle_id}")

        reason = decide(current, body.generation, config.FENCING)
        if reason is None:
            existing = await (await conn.execute(
                "SELECT owner, generation FROM start_permit WHERE cycle_id = %s", (body.cycle_id,))).fetchone()
            if existing is not None:
                if existing["generation"] == body.generation and existing["owner"] == body.owner:
                    return JSONResponse({"cycle_id": body.cycle_id, "accepted": True, "repeated": True})
                reason = "already-permitted"

        if reason is not None:
            seq = await _history(conn, "permit", body.owner, body.generation, current_gen, False, reason, request)
        else:
            await conn.execute(
                "INSERT INTO start_permit (cycle_id, floor_id, power_w, role, owner, generation) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                (body.cycle_id, request["floor_id"], request["power_w"], ROLE, body.owner, body.generation),
            )
            seq = await _history(conn, "permit", body.owner, body.generation, current_gen, True, None, request)

    if reason is not None:
        log("permit.rejected", owner=body.owner, generation=body.generation, current=current_gen,
            cycle_id=body.cycle_id, reason=reason, seq=seq)
        raise Problem(409, reason, "Start permit rejected",
                      f"generation {body.generation}, registered {current_gen}", current_generation=current_gen,
                      seq=seq)

    log("permit.accepted", owner=body.owner, generation=body.generation, cycle_id=body.cycle_id,
        floor_id=request["floor_id"], power_w=request["power_w"], fencing=config.FENCING, seq=seq)
    return JSONResponse({"cycle_id": body.cycle_id, "floor_id": request["floor_id"], "power_w": request["power_w"],
                         "owner": body.owner, "generation": body.generation, "accepted": True, "seq": seq},
                        status_code=201)


@router.post("/permit-requests", status_code=201)
async def add_permit_request(body: PermitRequest) -> dict[str, Any]:
    async with db.connection() as conn:
        floor = await (await conn.execute("SELECT 1 FROM floor_power WHERE floor_id = %s", (body.floor_id,))).fetchone()
        if floor is None:
            raise Problem(404, "floor-not-found", "No such floor", f"floor {body.floor_id}")
        row = await (await conn.execute(
            "INSERT INTO permit_request (cycle_id, machine_id, floor_id, power_w, slot_start) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (cycle_id) DO NOTHING RETURNING cycle_id",
            (body.cycle_id, body.machine_id, body.floor_id, body.power_w, body.slot_start),
        )).fetchone()
    if row is None:
        raise Problem(409, "permit-request-exists", "Cycle is already waiting", f"cycle {body.cycle_id}")
    return {"cycle_id": body.cycle_id, "state": "waiting"}


async def _floors(conn: Any) -> list[dict[str, Any]]:
    rows = await (await conn.execute(
        "SELECT f.floor_id, f.limit_w, COALESCE(SUM(p.power_w), 0)::bigint AS permitted_w "
        "FROM floor_power f LEFT JOIN start_permit p ON p.floor_id = f.floor_id "
        "GROUP BY f.floor_id, f.limit_w ORDER BY f.floor_id")).fetchall()
    return [{**r, "free_w": r["limit_w"] - r["permitted_w"], "invariant_ok": r["permitted_w"] <= r["limit_w"]}
            for r in rows]


@router.get("/permit-requests")
async def list_permit_requests(state: str = Query("waiting", pattern="^(waiting|permitted|all)$")) -> dict[str, Any]:
    """Цикли в порядку пріоритету (початок заброньованого слоту) і бюджет поверхів."""
    where = {"waiting": "WHERE p.cycle_id IS NULL", "permitted": "WHERE p.cycle_id IS NOT NULL", "all": ""}[state]
    async with db.connection() as conn:
        rows = await (await conn.execute(
            f"SELECT r.cycle_id, r.machine_id, r.floor_id, r.power_w, to_char(r.slot_start AT TIME ZONE 'UTC', "
            f"'{ISO}') AS slot_start, p.owner AS permitted_by, p.generation "
            f"FROM permit_request r LEFT JOIN start_permit p ON p.cycle_id = r.cycle_id {where} "
            f"ORDER BY r.slot_start, r.cycle_id")).fetchall()
        floors = await _floors(conn)
    return {"requests": rows, "floors": floors}


async def owner_from_etcd() -> dict[str, Any]:
    """Власник ролі й покоління (create_revision ключа) з etcd; поза etcd - owner null і причина."""
    key = base64.b64encode(ROLE_KEY.encode()).decode()
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            reply = await client.post(f"{config.ETCD_URL}/v3/kv/range", json={"key": key})
            reply.raise_for_status()
            kvs = reply.json().get("kvs", [])
            if not kvs:
                return {"owner": None, "generation": None, "lease": None, "lease_ttl_s": None}
            kv = kvs[0]
            lease = kv.get("lease")
            ttl = None
            if lease:
                ttl = (await client.post(f"{config.ETCD_URL}/v3/lease/timetolive", json={"ID": lease})).json().get("TTL")
            return {"owner": base64.b64decode(kv["value"]).decode(), "generation": int(kv["create_revision"]),
                    "lease": lease, "lease_ttl_s": int(ttl) if ttl is not None else None}
    except (httpx.HTTPError, ValueError) as exc:
        return {"owner": None, "generation": None, "lease": None, "lease_ttl_s": None, "etcd_error": str(exc)}


@router.get("/coordinator")
async def get_coordinator() -> dict[str, Any]:
    """О6.1: власник ролі й покоління (з etcd) і покоління, зареєстроване на ресурсі."""
    holder = await owner_from_etcd()
    async with db.connection() as conn:
        registered = await (await conn.execute(
            f"SELECT generation, owner, to_char(registered_at AT TIME ZONE 'UTC', '{ISO}') AS registered_at "
            "FROM role_generation WHERE role = %s", (ROLE,))).fetchone()
    return {"role": ROLE, "key": ROLE_KEY, **holder, "registered": registered, "fencing": config.FENCING}


def check_history(entries: list[dict[str, Any]], floors: list[dict[str, Any]]) -> dict[str, Any]:
    """О6.3: прийнятих дозволів старого покоління після реєстрації нового бути не може, а сума
    дозволів поверху не перевищує його ліміту. Історія - у порядку seq (порядок фіксації транзакцій
    гарантує блокування рядка ролі)."""
    newest = 0
    registered_at: dict[int, int] = {}
    stale = []
    for e in sorted(entries, key=lambda x: x["seq"]):
        if e["op"] == "register" and e["accepted"]:
            newest = max(newest, e["generation"])
            registered_at.setdefault(e["generation"], e["seq"])
        elif e["op"] == "permit" and e["accepted"] and e["generation"] != newest:
            stale.append({"seq": e["seq"], "owner": e["owner"], "generation": e["generation"],
                          "registered_generation": newest, "registered_seq": registered_at.get(newest),
                          "cycle_id": e["cycle_id"], "floor_id": e["floor_id"]})
    broken = [f for f in floors if not f["invariant_ok"]]
    return {
        "ok": not stale and not broken,
        "invariant_ok": not broken,
        "stale_accepted": stale,
        "floors_over_limit": broken,
        "operations": len(entries),
        "accepted_permits": sum(1 for e in entries if e["op"] == "permit" and e["accepted"]),
        "rejected_permits": sum(1 for e in entries if e["op"] == "permit" and not e["accepted"]),
        "generations": sorted(registered_at),
    }


async def _entries(conn: Any, after: int = 0, limit: int | None = None) -> list[dict[str, Any]]:
    sql = (f"SELECT seq, to_char(at AT TIME ZONE 'UTC', '{ISO}') AS at, op, owner, generation, current_generation, "
           "cycle_id, floor_id, power_w, accepted, reason, fencing FROM coordination_log WHERE seq > %s ORDER BY seq")
    args: tuple[Any, ...] = (after,)
    if limit is not None:
        sql += " LIMIT %s"
        args += (limit,)
    return await (await conn.execute(sql, args)).fetchall()


@router.get("/history")
async def get_history(after: int = Query(0, ge=0), limit: int = Query(1000, ge=1, le=10000)) -> dict[str, Any]:
    async with db.connection() as conn:
        entries = await _entries(conn, after, limit)
    return {"role": ROLE, "operations": entries}


@router.get("/history/check")
async def get_history_check() -> dict[str, Any]:
    async with db.connection() as conn, conn.transaction():
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        entries = await _entries(conn)
        floors = await _floors(conn)
    return {"role": ROLE, "fencing": config.FENCING, **check_history(entries, floors), "floors": floors}
