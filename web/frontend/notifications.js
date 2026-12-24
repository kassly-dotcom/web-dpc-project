// О5.3, О5.4. WebSocket, історія сповіщень, дедуплікація та відновлення після розриву.

// О6.4. Випадкова пауза перед повторним підключенням. Коли шлюз завершується (код 1012), усі його
// клієнти розриваються майже одночасно; без випадковості вони й підключалися б разом.
export function reconnectDelay(attempt, random = Math.random) {
    const max = Math.min(2000 * 2 ** attempt, 15000);
    return max / 4 + random() * max * 3 / 4;
}

export function createNotificationClient({
    api,
    baseUrl,
    onNotification,
    onStatus,
    random = Math.random,
}) {
    let socket = null;
    let stopped = false;
    let lastPosition = 0;
    let reconnectTimer = null;
    let syncTimer = null;
    let connectTimer = null;
    let attempts = 0;

    function stop() {
        stopped = true;

        clearTimeout(reconnectTimer);
        clearTimeout(connectTimer);
        clearInterval(syncTimer);

        const previous = socket;
        socket = null;

        previous?.close();
    }

    function sessionEnded() {
        stop();
        onStatus("Сесію завершено", false);
    }

    function scheduleReconnect() {
        if (stopped) return;

        onStatus("З'єднання втрачено. Повторне підключення...", false);

        clearTimeout(reconnectTimer);
        reconnectTimer = setTimeout(connect, reconnectDelay(attempts, random));
        attempts += 1;
    }

    async function connect() {
        if (stopped) return;

        onStatus("Підключення...", false);

        try {
            // Для кожного підключення потрібний новий квиток.
            const {ticket} = await api.createWsTicket();

            if (stopped) return;

            const url = new URL("/v1/ws", baseUrl);

            url.protocol =
                url.protocol === "https:" ? "wss:" : "ws:";

            url.searchParams.set("ticket", ticket);

            const ws = new WebSocket(url);
            socket = ws;

            let subscribed = false;
            let syncing = false;

            // Сповіщення, отримані під час читання історії.
            const buffer = new Map();

            const isCurrent = () =>
                !stopped && socket === ws;

            function apply(notification) {
                if (notification.position <= lastPosition) {
                    return;
                }

                if (notification.position !== lastPosition + 1) {
                    throw new Error("Пропущено позицію сповіщення");
                }

                onNotification(notification);

                lastPosition = notification.position;
                buffer.delete(lastPosition);
            }

            function drainBuffer() {
                while (buffer.has(lastPosition + 1)) {
                    const notification = buffer.get(lastPosition + 1);

                    apply(notification);
                }
            }

            // Дочитування історії без пропусків.
            async function synchronize() {
                if (!isCurrent() || !subscribed || syncing) {
                    return;
                }

                syncing = true;

                try {
                    const {head} = await api.notificationHead();

                    if (!isCurrent()) return;

                    while (lastPosition < head) {
                        const page = await api.listNotifications(
                            lastPosition,
                            head,
                            100,
                        );

                        if (!isCurrent()) return;

                        if (!page.items.length) {
                            throw new Error("Неповна історія сповіщень");
                        }

                        for (const notification of page.items) {
                            apply(notification);
                        }
                    }

                    // Видаляємо дублікати, які вже є в історії.
                    for (const position of buffer.keys()) {
                        if (position <= lastPosition) {
                            buffer.delete(position);
                        }
                    }

                    // Застосовуємо нові сповіщення після історії.
                    drainBuffer();

                    onStatus("Підключено · історію синхронізовано", true);

                } catch (error) {
                    if (!isCurrent()) return;

                    if (error.status === 401) {
                        sessionEnded();
                    } else {
                        console.error("Notification sync:", error);
                        ws.close(4000, "Synchronization failed");
                    }
                } finally {
                    syncing = false;
                }
            }

            // Очікуємо підтвердження реєстрації на шлюзі.
            connectTimer = setTimeout(() => {
                if (isCurrent() && !subscribed) {
                    ws.close();
                }
            }, 10000);

            ws.onmessage = (event) => {
                if (!isCurrent()) return;

                const message = JSON.parse(event.data);

                if (message.type === "connected") {
                    if (subscribed) return;

                    subscribed = true;
                    attempts = 0;
                    clearTimeout(connectTimer);

                    onStatus(
                        `Підключено до ${message.instance} · синхронізація...`,
                        true,
                    );

                    synchronize();

                    // Додаткова перевірка пропущених сповіщень.
                    syncTimer = setInterval(synchronize, 5000);

                    return;
                }

                if (message.type !== "notification") return;

                const position = message.position;

                if (!Number.isSafeInteger(position)) return;

                // Дедуплікація за позицією.
                if (position <= lastPosition) return;

                buffer.set(position, message);

                if (subscribed && !syncing) {
                    drainBuffer();

                    // Якщо є пропуск, дочитуємо історію.
                    if (buffer.size > 0) {
                        synchronize();
                    }
                }
            };

            ws.onclose = (event) => {
                if (!isCurrent()) return;

                socket = null;

                clearTimeout(connectTimer);
                clearInterval(syncTimer);

                if (event.code === 1008) {
                    sessionEnded();
                    return;
                }

                scheduleReconnect();
            };

            ws.onerror = () => {
                if (isCurrent()) {
                    ws.close();
                }
            };

        } catch (error) {
            if (stopped) return;

            if (error.status === 401) {
                sessionEnded();
            } else {
                console.error("WebSocket connection:", error);
                scheduleReconnect();
            }
        }
    }

    connect();

    return {stop};
}