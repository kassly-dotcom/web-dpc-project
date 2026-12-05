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
        "SELECT id, floor_id, kind, power_w, status FROM machine ORDER BY id"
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
