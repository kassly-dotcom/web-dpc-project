"""О5.3. Стрічка сповіщень користувача та її межа."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy import Connection

from .auth import current_user_id
from .db import get_connection


router = APIRouter(
    prefix="/v1/me/notifications",
    tags=["notifications"],
)


@router.get("/head")
def get_head(
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
):
    head = conn.exec_driver_sql(
        """
        SELECT last_position
        FROM notification_head
        WHERE user_id = %s
        """,
        (int(user_id),),
    ).scalar_one_or_none()

    return {"head": head or 0}


@router.get("")
def get_notifications(
    user_id: Annotated[str, Depends(current_user_id)],
    conn: Annotated[Connection, Depends(get_connection)],
    after: Annotated[int, Query(ge=0)] = 0,
    until: Annotated[int | None, Query(ge=0)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
):
    rows = conn.exec_driver_sql(
        """
        SELECT id, position, user_id, operation_id,
               event_id, event_type, payload, created_at
        FROM notification
        WHERE user_id = %(user_id)s
          AND position > %(after)s
          AND (
              %(until)s::bigint IS NULL
              OR position <= %(until)s::bigint
          )
        ORDER BY position
        LIMIT %(limit)s
        """,
        {
            "user_id": int(user_id),
            "after": after,
            "until": until,
            "limit": limit + 1,
        },
    ).mappings().all()

    items = [
        {
            "type": "notification",
            "id": str(row["id"]),
            "position": row["position"],
            "user_id": str(row["user_id"]),
            "event_id": str(row["event_id"]),
            "event_type": row["event_type"],
            "operation_id": (
                str(row["operation_id"])
                if row["operation_id"] is not None
                else None
            ),
            "payload": row["payload"],
            "created_at": row["created_at"].isoformat(),
        }
        for row in rows[:limit]
    ]

    return {
        "items": items,
        "next_after": items[-1]["position"] if items else after,
        "has_more": len(rows) > limit,
    }