"""О5.2. Локальний реєстр WebSocket-з'єднань шлюзу."""

import asyncio

connections: dict[str, set[asyncio.Queue]] = {}

def register(user_id: str) -> asyncio.Queue:
    queue = asyncio.Queue(maxsize=100)

    connections.setdefault(user_id, set()).add(queue)

    return queue

def unregister(user_id: str, queue: asyncio.Queue) -> None:
    queues = connections.get(user_id)

    if queues is None:
        return

    queues.discard(queue)

    if not queues:
        connections.pop(user_id, None)

async def dispatch_notification(notification: dict) -> int:
    user_id = str(notification["user_id"])

    delivered = 0

    for queue in list(connections.get(user_id, set())):
        try:
            queue.put_nowait(notification)
            delivered += 1

        except asyncio.QueueFull:
            unregister(user_id, queue)

            while not queue.empty():
                queue.get_nowait()

            queue.put_nowait(None)

    return delivered