"""GET /v1/machines — машини поверху з поточним станом (контракт О1.3).

Потрібен клієнту О1.7, щоб показати, які машини можна забронювати.
Перелік невеликий (10 машин за О1.1), тому без пагінації.
"""

from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy import Connection

from .auth import current_user_id
from .db import get_connection

router = APIRouter(prefix="/v1/machines", tags=["machines"])


@router.get("")
def list_machines(
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
):
    rows = conn.exec_driver_sql(
        """SELECT m.id, m.floor_id, m.kind, m.power_w,
        CASE
            WHEN m.status = 'out_of_service' THEN 'out_of_service'
            WHEN m.status = 'running' THEN 'running'
            WHEN EXISTS (
                SELECT 1
                FROM cycle c
                WHERE c.machine_id = m.id
                  AND (c.status = 'running' OR (c.status = 'held' AND (c.expires_at > now() OR c.start_pending))))
                  THEN 'reserved'
            ELSE 'available'
        END AS status
    FROM machine m
    ORDER BY m.id"""
    ).all()
    return {
        "items": [
            {
                "id": str(r.id),
                "floor_id": str(r.floor_id),
                "kind": r.kind,
                "power_w": r.power_w,
                "status": r.status,
            }
            for r in rows
        ]
    }
