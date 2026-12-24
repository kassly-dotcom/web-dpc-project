# О1.6. Образ Web-сервера. Один образ для обох екземплярів (app-a, app-b);
# відрізняються вони лише змінною INSTANCE у web/compose.yaml.
FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/srv
WORKDIR /srv

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Пакет копіюється за тим самим шляхом, що й у репозиторії: web.backend.main:app
COPY backend ./web/backend

EXPOSE 8000
# Власний журнал JSON пише middleware (О1.6), тому стандартний access log uvicorn вимкнено.
# Д5.5. Heartbeat WebSocket: ping кожні 10 с,
# очікування pong — 5 с, proxy_read_timeout nginx — 60 с.
CMD ["uvicorn", "web.backend.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log", "--ws", "websockets", "--ws-ping-interval", "10", "--ws-ping-timeout", "5"]
