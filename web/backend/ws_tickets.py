import hashlib
import secrets
from typing import Annotated

from fastapi import APIRouter, Depends
from fastapi.security import HTTPAuthorizationCredentials
from sqlalchemy import Connection

from .auth import _current_user, bearer
from .db import get_connection

router = APIRouter(prefix="/v1", tags=["websocket"])

TICKET_TTL_SECONDS = 30


def hash_ticket(ticket: str) -> str:
    return hashlib.sha256(ticket.encode("utf-8")).hexdigest()


@router.post("/ws-tickets")
def create_ws_ticket(
    conn: Annotated[Connection, Depends(get_connection)],
    credentials: Annotated[
        HTTPAuthorizationCredentials | None,
        Depends(bearer),
    ],
):
    user, _, payload = _current_user(conn, credentials)

    ticket = secrets.token_urlsafe(32)

    conn.exec_driver_sql(
        """
        INSERT INTO ws_tickets (
            ticket_hash,
            user_id,
            jti,
            expires_at,
            session_expires_at
        )
        VALUES (
            %(ticket_hash)s,
            %(user_id)s,
            %(jti)s,
            NOW() + %(ttl)s * INTERVAL '1 second',
            to_timestamp(%(exp)s)
        )
        """,
        {
            "ticket_hash": hash_ticket(ticket),
            "user_id": int(user["id"]),
            "jti": payload["jti"],
            "ttl": TICKET_TTL_SECONDS,
            "exp": payload["exp"],
        },
    )

    conn.commit()

    return {
        "ticket": ticket,
        "expires_in": TICKET_TTL_SECONDS,
    }

def consume_ws_ticket(conn: Connection, ticket: str) -> dict | None:
    row = conn.exec_driver_sql(
        """
        DELETE FROM ws_tickets AS t
        WHERE t.ticket_hash = %(ticket_hash)s
          AND t.expires_at > clock_timestamp()
          AND t.session_expires_at > clock_timestamp()
          AND NOT EXISTS (
              SELECT 1
              FROM revoked_tokens AS r
              WHERE r.jti = t.jti
          )
        RETURNING user_id, jti, session_expires_at
        """,
        {"ticket_hash": hash_ticket(ticket)},
    ).first()

    conn.commit()

    if row is None:
        return None

    return {
        "user_id": str(row.user_id),
        "jti": row.jti,
        "session_expires_at": row.session_expires_at,
    }