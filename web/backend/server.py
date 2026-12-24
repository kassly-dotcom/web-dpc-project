"""О6.3. Запуск uvicorn з коректним завершенням.

    python -m web.backend.server

Після SIGTERM:
1. /ready відповідає 503, до кожної відповіді додається Connection: close, нові WebSocket отримують
   503, а відкриті поступово закриваються кодом 1012 (ws.py);
2. через DRAIN_DELAY_S закривається сокет, що слухає порт: нових з'єднань процес фізично не приймає,
   nginx одразу передає запит іншому екземпляру;
3. розпочаті запити завершуються, але не довше SHUTDOWN_TIMEOUT_S;
4. зупиняються фонові потоки, закривається пул з'єднань, код виходу 0.

Звичайний uvicorn за SIGTERM починає одразу з кроку 2 і закриває всі WebSocket водночас.
"""

import threading
import time

import uvicorn

from . import drain
from .jsonlog import log


class Server(uvicorn.Server):
    def handle_exit(self, sig, frame):
        # Тут лише найпростіше: обробник сигналу може перервати будь-який рядок програми.
        if drain.begin():
            threading.Thread(target=self._close_listener_later, name="drain").start()

    def _close_listener_later(self):
        log("shutdown.draining", delay_s=drain.DRAIN_DELAY_S)
        time.sleep(drain.DRAIN_DELAY_S)
        log("shutdown.listener_closed", inflight=len(self.server_state.tasks))
        self.should_exit = True


def main():
    # Д5.5. Heartbeat WebSocket: ping кожні 10 с, очікування pong - 5 с (nginx чекає 60 с).
    config = uvicorn.Config(
        "web.backend.main:app", host="0.0.0.0", port=8000, access_log=False,
        ws="websockets", ws_ping_interval=10, ws_ping_timeout=5,
        timeout_keep_alive=75,  # довше за nginx (60 с): незайняте з'єднання закриває він, а не сервер
        timeout_graceful_shutdown=drain.SHUTDOWN_TIMEOUT_S,
    )
    server = Server(config)
    server.run()
    if not server.started:
        raise SystemExit(3)  # не вдалося стартувати
    log("shutdown.done")


if __name__ == "__main__":
    main()
