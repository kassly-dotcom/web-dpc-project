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
# О6.3. Форма масиву: SIGTERM отримує сам процес Python, а не оболонка. Параметри uvicorn,
# зокрема heartbeat WebSocket (Д5.5), - у web/backend/server.py.
CMD ["python", "-m", "web.backend.server"]
