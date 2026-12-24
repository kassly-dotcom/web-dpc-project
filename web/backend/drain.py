"""О6.3. Коректне завершення: спільний стан «процес завершується».

Сервер (server.py) вмикає його за SIGTERM, а читають /ready, middleware і WebSocket. Фонові
процеси (обробник, публікатори) беруть звідси stop_on_signal().
"""

import os
import signal
import threading

# Скільки сервер ще приймає з'єднання після SIGTERM: за цей час балансувальник бачить 503 від
# /ready, а запити, що вже в дорозі, не отримують відмови.
DRAIN_DELAY_S = float(os.getenv("DRAIN_DELAY_S", "5"))
# Скільки після цього чекати розпочаті запити. Більше за бюджет запиту (Д2.6, 12 с).
SHUTDOWN_TIMEOUT_S = int(os.getenv("SHUTDOWN_TIMEOUT_S", "15"))
# WebSocket закриваються не всі разом, а у випадковий момент цього вікна (менше за DRAIN_DELAY_S).
WS_CLOSE_WINDOW_S = float(os.getenv("WS_CLOSE_WINDOW_S", "3"))

_draining = threading.Event()


def begin() -> bool:
    """True - завершення почав саме цей виклик; повторний сигнал нічого не змінює."""
    if _draining.is_set():
        return False
    _draining.set()
    return True


def draining() -> bool:
    return _draining.is_set()


def stop_on_signal() -> threading.Event:
    """Для фонових процесів. Без власного обробника процес із PID 1 у контейнері ігнорує SIGTERM,
    і через stop_grace_period Docker вбиває його посеред роботи."""
    stop = threading.Event()

    def handler(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)
    return stop
