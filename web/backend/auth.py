import os
import secrets
from datetime import datetime, timedelta, timezone
from typing import Annotated

import jwt
from fastapi import APIRouter, Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel
from sqlalchemy import Connection

from .db import get_connection
from .problems import ProblemError

router = APIRouter(prefix="/v1/auth", tags=["auth"])
bearer = HTTPBearer(auto_error=False)

JWT_SECRET = os.environ["JWT_SECRET"]
JWT_TTL_MINUTES = int(os.getenv("JWT_TTL_MINUTES", "30"))
JWT_ALGORITHM = "HS256"


class LoginRequest(BaseModel):
    name: str
    password: str


def _unauthorized() -> ProblemError:
    return ProblemError(401, "unauthorized", "Unauthorized")


def _current_user(
    conn: Connection,
    credentials: HTTPAuthorizationCredentials | None,
) -> tuple[dict, str, dict]:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise _unauthorized()

    token = credentials.credentials

    try:
        payload = jwt.decode(
            token,
            JWT_SECRET,
            algorithms=[JWT_ALGORITHM],
            options={"require": ["sub", "exp", "iat", "jti"]},
        )
        user_id = str(int(payload["sub"]))
        jti = payload["jti"]
        if not isinstance(jti, str) or not jti:
            raise ValueError("Invalid token ID")
    except (jwt.PyJWTError, ValueError, TypeError, KeyError) as exc:
        raise _unauthorized() from exc

    revoked = conn.exec_driver_sql(
        "SELECT 1 FROM revoked_tokens WHERE jti = %(jti)s",
        {"jti": jti},
    ).first()
    if revoked:
        raise _unauthorized()

    row = conn.exec_driver_sql(
        "SELECT id, name, role FROM users WHERE id = %(id)s",
        {"id": int(user_id)},
    ).first()
    if row is None:
        raise _unauthorized()

    return {"id": str(row.id), "name": row.name, "role": row.role}, token, payload


def current_user(
    conn: Annotated[Connection, Depends(get_connection)],
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> dict:
    user, _, _ = _current_user(conn, credentials)
    return user


def current_user_id(user: Annotated[dict, Depends(current_user)]) -> str:
    return user["id"]

# Д3.3. Обмеження невдалих спроб входу.
@router.post("/login")
def login(
    body: LoginRequest,
    conn: Annotated[Connection, Depends(get_connection)]
):
    now = datetime.now(timezone.utc)
    login_name = body.name.strip().lower()

    # Блокування на рівні PostgreSQL запобігає одночасним спробам входу через app-a та app-b.
    conn.exec_driver_sql(
        "SELECT pg_advisory_xact_lock(hashtextextended(%(name)s, 0))",
        {"name": login_name},
    )

    attempt = conn.exec_driver_sql(
        """SELECT attempts, first_failed_at, blocked_until
        FROM login_attempts
        WHERE login_name = %(name)s""",
        {"name": login_name},
    ).first()

    if attempt and attempt.blocked_until and attempt.blocked_until > now:
        conn.commit()
        raise ProblemError(
            429, "login_rate_limited", "Too Many Requests",
            "Too many login attempts. Try again later.",
        )

    row = conn.exec_driver_sql(
        """SELECT id, name, role FROM users
           WHERE name = %(name)s
             AND password_hash = crypt(%(password)s, password_hash)""",
        {"name": body.name, "password": body.password},
    ).first()

    if row is None:
        # Через 10 хвилин лічильник невдалих спроб починається заново.
        if (attempt and (attempt.blocked_until is None or attempt.blocked_until > now)
            and attempt.first_failed_at > now - timedelta(minutes=10)):
            attempts = attempt.attempts + 1
            first_failed_at = attempt.first_failed_at
        else:
            attempts = 1
            first_failed_at = now

        blocked_until = (
            now + timedelta(minutes=2) if attempts >= 5 else None
        )

        conn.exec_driver_sql(
            """INSERT INTO login_attempts
                (login_name, attempts, first_failed_at, blocked_until)
            VALUES
                (%(name)s, %(attempts)s, %(first)s, %(blocked)s)
            ON CONFLICT (login_name) DO UPDATE SET
                attempts = EXCLUDED.attempts,
                first_failed_at = EXCLUDED.first_failed_at,
                blocked_until = EXCLUDED.blocked_until""",
            {
                "name": login_name,
                "attempts": attempts,
                "first": first_failed_at,
                "blocked": blocked_until,
            },
        )

        conn.commit()

        if blocked_until:
            raise ProblemError(
                429, "login_rate_limited", "Too Many Requests",
                "Too many login attempts. Try again in 2 minutes.",
            )

        raise _unauthorized()

    # Успішний вхід скидає лічильник невдалих спроб.
    conn.exec_driver_sql(
        "DELETE FROM login_attempts WHERE login_name = %(name)s",
        {"name": login_name},
    )
    conn.commit()

    expires_at = now + timedelta(minutes=JWT_TTL_MINUTES)
    token = jwt.encode(
        {
            "sub": str(row.id),
            "iat": now,
            "exp": expires_at,
            "jti": secrets.token_urlsafe(32),
        },
        JWT_SECRET,
        algorithm=JWT_ALGORITHM,
    )

    return {"access_token": token, "token_type": "bearer",
            "expires_in": JWT_TTL_MINUTES * 60}


@router.post("/logout")
def logout(
    conn: Annotated[Connection, Depends(get_connection)],
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
):
    _, _, payload = _current_user(conn, credentials)

    conn.exec_driver_sql(
        """INSERT INTO revoked_tokens (jti, expires_at)
           VALUES (%(jti)s, to_timestamp(%(exp)s))
           ON CONFLICT (jti) DO NOTHING""",
        {"jti": payload["jti"], "exp": payload["exp"]},
    )
    conn.commit()
    return {"message": "Logged out"}

def me(user: Annotated[dict, Depends(current_user)]):
    return user