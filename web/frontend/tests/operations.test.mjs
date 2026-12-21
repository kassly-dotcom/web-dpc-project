// О4.5. Перевірка клієнта асинхронної операції.

import assert from "node:assert/strict";
import {test} from "node:test";

import {createApi} from "../api.js";

const operation = {
    id: "op-42",
    cycle_id: "42",
    state: "pending",
    version: 1,
    result: null,
};

function reply(status, body, headers = {}) {
    return new Response(JSON.stringify(body), {
        status,
        headers: {
            "content-type": "application/json",
            ...headers,
        },
    });
}

function accepted() {
    return reply(202, operation, {
        location: "/v1/operations/op-42",
        "retry-after": "2",
    });
}

function harness(responses) {
    const calls = [];
    const sleeps = [];
    let clock = 0;

    const api = createApi({
        token: "test-token",
        fetchImpl: async (url, init) => {
            calls.push({url, init});

            const response = responses.shift();

            if (response instanceof Error) throw response;
            if (!response) throw new Error("Unexpected request");

            return response();
        },
        sleep: async (ms) => {
            sleeps.push(ms);
            clock += ms;
        },
        now: () => clock,
        random: () => 0.5,
    });

    return {api, calls, sleeps};
}


test("запуск надсилає JWT та Idempotency-Key", async () => {
    const {api, calls} = harness([accepted]);

    const result = await api.startCycle("42", {
        key: "start-key",
    });

    assert.equal(result.status, 202);
    assert.equal(result.data.id, "op-42");
    assert.equal(result.retryAfter, 2);

    assert.equal(
        new URL(calls[0].url).pathname,
        "/v1/cycles/42/starts",
    );

    assert.equal(calls[0].init.method, "POST");
    assert.equal(
        calls[0].init.headers["Idempotency-Key"],
        "start-key",
    );
    assert.equal(
        calls[0].init.headers.Authorization,
        "Bearer test-token",
    );
});


test("повтор запуску зберігає той самий ключ", async () => {
    const {api, calls} = harness([
        new TypeError("Connection lost"),
        accepted,
    ]);

    await api.startCycle("42", {key: "same-key"});

    assert.equal(calls.length, 2);

    assert.ok(calls.every(call =>
        call.init.headers["Idempotency-Key"] === "same-key",
    ));
});


test("опитування дотримується Retry-After до succeeded", async () => {
    const {api, calls, sleeps} = harness([
        accepted,
        () => reply(200, {
            ...operation,
            state: "running",
            version: 2,
        }, {"retry-after": "3"}),
        () => reply(200, {
            ...operation,
            state: "succeeded",
            version: 3,
            result: {started: true},
        }),
    ]);

    const first = await api.startCycle("42");
    const states = [];

    const result = await api.waitOperation(first, {
        onUpdate: op => states.push(op.state),
    });

    assert.equal(result.state, "succeeded");

    assert.deepEqual(states, [
        "pending", "running", "succeeded",
    ]);

    assert.deepEqual(sleeps, [2000, 3000]);
    assert.equal(calls.length, 3);

    assert.equal(calls[1].init.method, "GET");
});


test("відхилена операція повертає причину без нового запуску", async () => {
    const {api, calls} = harness([
        accepted,
        () => reply(200, {
            ...operation,
            state: "failed",
            version: 3,
            result: {
                reason: "payment_declined",
            },
        }),
    ]);

    const first = await api.startCycle("42");
    const result = await api.waitOperation(first);

    assert.equal(result.state, "failed");
    assert.equal(result.result.reason, "payment_declined");
    assert.equal(calls.length, 2);
});


test("тимчасовий 503 не припиняє опитування", async () => {
    const {api, calls, sleeps} = harness([
        accepted,
        () => reply(503, {
            code: "service_unavailable",
        }, {"retry-after": "4"}),
        () => reply(200, {
            ...operation,
            state: "succeeded",
            version: 3,
        }),
    ]);

    const first = await api.startCycle("42");
    const result = await api.waitOperation(first);

    assert.equal(result.state, "succeeded");
    assert.equal(calls.length, 3);
    assert.deepEqual(sleeps, [2000, 4000]);
});
