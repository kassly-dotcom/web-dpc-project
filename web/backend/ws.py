import asyncio
import random
import time
from datetime import datetime, timezone

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from . import db, drain
from .jsonlog import INSTANCE, log
from .ws_tickets import consume_ws_ticket
from .ws_connections import register, unregister

router = APIRouter(tags=["websocket"])

SESSION_CHECK_INTERVAL = 1.0


def authenticate_ticket(ticket: str) -> dict | None:
    with db.engine.connect() as conn:
        return consume_ws_ticket(conn, ticket)


def session_is_active(session: dict) -> bool:
    if session["session_expires_at"] <= datetime.now(timezone.utc):
        return False

    with db.engine.connect() as conn:
        revoked = conn.exec_driver_sql(
            """
            SELECT 1
            FROM revoked_tokens
            WHERE jti = %(jti)s
            """,
            {"jti": session["jti"]},
        ).first()

    return revoked is None


@router.websocket("/v1/ws")
async def websocket_endpoint(websocket: WebSocket):
    # О6.3. Шлюз завершується: відмова до використання квитка, тому nginx може передати те саме
    # підключення іншому шлюзу.
    if drain.draining():
        await websocket.send_denial_response(
            JSONResponse({"status": "not_ready", "reason": "draining"}, status_code=503)
        )
        return

    # О5.1. Перевірка дозволеного походження.
    origin = websocket.headers.get("origin")

    if origin not in websocket.app.state.ws_origins:
        await websocket.close(code=1008)
        return

    ticket = websocket.query_params.get("ticket")

    if not ticket:
        await websocket.close(code=1008)
        return

    # Одноразове використання квитка.
    session = await run_in_threadpool(authenticate_ticket, ticket)

    if session is None:
        await websocket.close(code=1008)
        return

    if not await run_in_threadpool(session_is_active, session):
        await websocket.close(code=1008)
        return

    await websocket.accept()

    user_id = session["user_id"]
    queue = register(user_id)

    receive_task = asyncio.create_task(
        websocket.receive()
    )

    notification_task = asyncio.create_task(
        queue.get()
    )

    try:
        await websocket.send_json({
            "type": "connected",
            "instance": INSTANCE,
        })

        close_at = None  # О6.3: коли закрити це з'єднання під час завершення шлюзу

        while True:
            timeout = SESSION_CHECK_INTERVAL

            if drain.draining():
                if close_at is None:
                    close_at = time.monotonic() + random.uniform(0, drain.WS_CLOSE_WINDOW_S)

                timeout = min(timeout, close_at - time.monotonic())

                if timeout <= 0:
                    await websocket.close(code=1012, reason="Service restart")
                    log("ws.closed_for_restart", user_id=user_id)
                    return

            active = await run_in_threadpool(
                session_is_active, session
            )

            if not active:
                await websocket.close(
                    code=1008,
                    reason="Session ended",
                )
                return

            done, _ = await asyncio.wait(
                [receive_task, notification_task],
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if receive_task in done:
                message = receive_task.result()

                if message["type"] == "websocket.disconnect":
                    return

                receive_task = asyncio.create_task(
                    websocket.receive()
                )

            if notification_task in done:
                notification = notification_task.result()

                if notification is None:
                    await websocket.close(
                        code=1013,
                        reason="Notification buffer full",
                    )
                    return

                if not await run_in_threadpool(
                        session_is_active, session
                ):
                    await websocket.close(
                        code=1008,
                        reason="Session ended",
                    )
                    return

                await websocket.send_json(notification)

                notification_task = asyncio.create_task(
                    queue.get()
                )

    except WebSocketDisconnect:
        pass

    finally:
        unregister(user_id, queue)

        receive_task.cancel()
        notification_task.cancel()

        await asyncio.gather(
            receive_task,
            notification_task,
            return_exceptions=True,
        )