
from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy import Connection

from .auth import current_user
from .db import get_connection
from .problems import ProblemError

router = APIRouter(prefix="/v1/staff", tags=["staff"])


def require_staff(user: Annotated[dict, Depends(current_user)]) -> dict:
    if user["role"] != "staff":
        raise ProblemError(403, "forbidden", "Forbidden")
    return user


@router.get("/cycles")
def list_all_cycles(
    conn: Annotated[Connection, Depends(get_connection)],
    _staff: Annotated[dict, Depends(require_staff)],
):
    rows = conn.exec_driver_sql(
        """
        SELECT id, user_id, machine_id, status
        FROM cycle
        ORDER BY id DESC
        LIMIT 50
        """
    ).mappings().all()

    return {
        "items": [
            {
                "id": str(row["id"]),
                "user_id": str(row["user_id"]),
                "machine_id": str(row["machine_id"]),
                "status": row["status"],
            }
            for row in rows
        ]
    }
