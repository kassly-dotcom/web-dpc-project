import test from "node:test";
import assert from "node:assert/strict";

import {createNotificationClient} from "../notifications.js";

const sockets = [];

class MockWebSocket {
    constructor(url) {
        this.url = url;
        sockets.push(this);
    }

    emit(message) {
        this.onmessage?.({
            data: JSON.stringify(message),
        });
    }

    close(code = 1000) {
        this.onclose?.({code});
    }
}

function notification(position) {
    return {
        type: "notification",
        id: String(position),
        position,
        event_type: "cycle.started",
    };
}

async function waitFor(condition, timeout = 5000) {
    const start = Date.now();

    while (!condition()) {
        if (Date.now() - start > timeout) {
            throw new Error("Timeout");
        }

        await new Promise(resolve => setTimeout(resolve, 20));
    }
}

test("O5.3: history, buffering, deduplication and recovery", async () => {
    const originalWebSocket = globalThis.WebSocket;
    globalThis.WebSocket = MockWebSocket;

    const received = [];
    const history = [
        notification(1),
        notification(2),
    ];

    let ticketCount = 0;
    let headCount = 0;
    let resolveHead;

    const firstHead = new Promise(resolve => {
        resolveHead = resolve;
    });

    const api = {
        async createWsTicket() {
            ticketCount++;

            return {
                ticket: `ticket-${ticketCount}`,
            };
        },

        async notificationHead() {
            headCount++;

            if (headCount === 1) {
                return firstHead;
            }

            return {head: history.length};
        },

        async listNotifications(after, until) {
            const items = history.filter(
                n => n.position > after &&
                     n.position <= until,
            );

            return {
                items,
                next_after:
                    items.at(-1)?.position ?? after,
                has_more: false,
            };
        },
    };

    const client = createNotificationClient({
        api,
        baseUrl: "http://localhost:8080",

        onNotification: message => {
            received.push(message.position);
        },

        onStatus: () => {},
    });

    try {
        await waitFor(() => sockets.length === 1);

        const first = sockets[0];

        first.emit({
            type: "connected",
            instance: "app-a",
        });

        // Повідомлення під час завантаження історії.
        history.push(notification(3));

        first.emit(notification(2));
        first.emit(notification(3));

        assert.deepEqual(received, []);

        resolveHead({head: 3});

        await waitFor(() => received.length === 3);

        assert.deepEqual(received, [1, 2, 3]);

        console.log("PASS: History and live buffering");

        // Повторна доставка.
        first.emit(notification(2));
        first.emit(notification(3));

        assert.deepEqual(received, [1, 2, 3]);

        console.log("PASS: Duplicate notifications ignored");

        // Розрив з'єднання.
        first.close(1006);

        history.push(notification(4));

        await waitFor(() => sockets.length === 2);

        const second = sockets[1];

        second.emit({
            type: "connected",
            instance: "app-b",
        });

        await waitFor(() => received.length === 4);

        assert.deepEqual(received, [1, 2, 3, 4]);
        assert.equal(ticketCount, 2);

        console.log("PASS: Reconnect with a new ticket");
        console.log("PASS: Missed notification recovered");

        // Отримання позиції з пропуском.
        history.push(notification(5));
        history.push(notification(6));

        second.emit(notification(6));

        await waitFor(() => received.length === 6);

        assert.deepEqual(
            received,
            [1, 2, 3, 4, 5, 6],
        );

        console.log("PASS: Missing position recovered");

    } finally {
        client.stop();
        globalThis.WebSocket = originalWebSocket;
    }
});