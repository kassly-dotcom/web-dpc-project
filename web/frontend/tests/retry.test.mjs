// ЛР2, О2.4. Повторні спроби бронювання в клієнті - без сервера й без справжніх пауз.
// Запуск із кореня репозиторію:  node --test web/frontend/tests/api.test.mjs web/frontend/tests/retry.test.mjs

import assert from "node:assert/strict";
import {test} from "node:test";

import {backoffMs, createApi, isRetryable, NetworkError, Problem, UnknownResultError} from "../api.js";

const json = (status, body, headers = {}) => new Response(JSON.stringify(body), {
    status,
    headers: {"content-type": status >= 400 ? "application/problem+json" : "application/json", ...headers},
});

const cycle = {id: "42", machine_id: "1", program: "standard_wash", status: "held", version: 1};

/** Клієнт із підміненими fetch, sleep і годинником: паузи лише записуються. */
function harness(replies, {retry} = {}) {
    const calls = [];
    const sleeps = [];
    let clock = 0;
    const api = createApi({
        baseUrl: "http://nginx:8080",
        token: "test-jwt-token",
        fetchImpl: async (url, init) => {
            calls.push(init);
            const next = replies[Math.min(calls.length - 1, replies.length - 1)];
            if (next instanceof Error) throw next;
            return next();
        },
        sleep: async (ms) => { sleeps.push(ms); clock += ms; },
        now: () => clock,
        random: () => 0.5,
        retry,
    });
    return {api, calls, sleeps};
}

test("усі спроби одного бронювання мають той самий Idempotency-Key", async () => {
    const {api, calls} = harness([
        new TypeError("connection reset"),
        () => json(503, {code: "db_pool_exhausted", status: 503}, {"retry-after": "1"}),
        () => json(201, cycle, {location: "/v1/cycles/42"}),
    ]);
    const result = await api.createCycle("1", "standard_wash");

    assert.equal(result.cycle.id, "42");
    assert.equal(calls.length, 3);
    const keys = calls.map((init) => init.headers["Idempotency-Key"]);
    assert.ok(keys[0]);
    assert.deepEqual(new Set(keys), new Set([keys[0]]));
    assert.equal(result.key, keys[0]);
});

test("новий намір (нове натискання) отримує новий ключ", async () => {
    const {api, calls} = harness([() => json(201, cycle)]);
    await api.createCycle("1", "standard_wash");
    await api.createCycle("1", "standard_wash");
    assert.notEqual(calls[0].headers["Idempotency-Key"], calls[1].headers["Idempotency-Key"]);
});

test("пауза не менша за Retry-After і росте експоненційно", async () => {
    const {api, sleeps} = harness([
        () => json(429, {code: "rate_limited", status: 429}, {"retry-after": "3"}),
        () => json(502, {status: 502}),
        () => json(502, {status: 502}),
        () => json(201, cycle),
    ]);
    await api.createCycle("1", "standard_wash");
    assert.equal(sleeps[0], 3000);          // Retry-After: 3 важливіший за коротку паузу
    assert.equal(sleeps[1], 300);           // random 0.5 · min(5000, 300·2^1)
    assert.equal(sleeps[2], 600);           // random 0.5 · min(5000, 300·2^2)
});

test("backoffMs: full jitter у межах стелі, стеля обмежена capMs", () => {
    for (let attempt = 1; attempt <= 10; attempt += 1) {
        const high = backoffMs(attempt, null, {random: () => 0.999});
        assert.ok(high < Math.min(5000, 300 * 2 ** (attempt - 1)));
        assert.equal(backoffMs(attempt, null, {random: () => 0}), 0);
    }
    assert.equal(backoffMs(1, 2, {random: () => 0}), 2000);
});

test("вичерпано спроби - результат невідомий, з ключем для ручного повтору", async () => {
    const {api, calls} = harness([new TypeError("network down")], {retry: {maxAttempts: 4, totalMs: 60000, baseMs: 100, capMs: 1000}});
    await assert.rejects(api.createCycle("1", "standard_wash"), (error) => {
        assert.ok(error instanceof UnknownResultError);
        assert.equal(error.attempts, 4);
        assert.ok(error.lastError instanceof NetworkError);
        assert.equal(error.key, calls[0].headers["Idempotency-Key"]);
        return true;
    });
    assert.equal(calls.length, 4);
});

test("загальний час очікування обмежений", async () => {
    const {api, calls, sleeps} = harness(
        [() => json(503, {status: 503}, {"retry-after": "4"})],
        {retry: {maxAttempts: 10, totalMs: 9000, baseMs: 100, capMs: 1000}},
    );
    await assert.rejects(api.createCycle("1", "standard_wash"), UnknownResultError);
    assert.equal(sleeps.reduce((a, b) => a + b, 0), 8000); // третя пауза вийшла б за 9 с
    assert.equal(calls.length, 3);
});

test("остаточна відповідь сервера не повторюється", async () => {
    const {api, calls} = harness([() => json(409, {code: "machine_busy", status: 409})]);
    await assert.rejects(api.createCycle("1", "standard_wash"), (error) => error instanceof Problem && error.code === "machine_busy");
    assert.equal(calls.length, 1);
});

test("409 «ключ ще обробляється» повторюється тим самим ключем", async () => {
    const {api, calls} = harness([
        () => json(409, {code: "idempotency_in_progress", status: 409}, {"retry-after": "1"}),
        () => json(201, cycle, {"idempotent-replayed": "true"}),
    ]);
    const result = await api.createCycle("1", "standard_wash");
    assert.equal(calls.length, 2);
    assert.equal(result.replayed, true);
});

test("явно переданий ключ використовується для повтору після «результат невідомий»", async () => {
    const {api, calls} = harness([() => json(201, cycle)]);
    await api.createCycle("1", "standard_wash", {key: "intent-7"});
    assert.equal(calls[0].headers["Idempotency-Key"], "intent-7");
});

test("isRetryable", () => {
    assert.equal(isRetryable(new NetworkError("x")), true);
    assert.equal(isRetryable(new Problem(503, {})), true);
    assert.equal(isRetryable(new Problem(422, {code: "validation_error"})), false);
    assert.equal(isRetryable(new Problem(422, {code: "idempotency_key_reused"})), false);
    assert.equal(isRetryable(new Problem(412, {code: "precondition_failed"})), false);
});

test("PATCH надсилає If-Match, скасування - POST .../cancel", async () => {
    const {api, calls} = harness([
        () => json(200, {...cycle, program: "quick_wash", version: 2}, {etag: '"2"'}),
        () => json(200, {...cycle, status: "cancelled", version: 3}),
    ]);
    const changed = await api.changeProgram("42", "quick_wash", '"1"');
    assert.equal(calls[0].method, "PATCH");
    assert.equal(calls[0].headers["If-Match"], '"1"');
    assert.equal(changed.etag, '"2"');
    const cancelled = await api.cancelCycle("42");
    assert.equal(calls[1].method, "POST");
    assert.equal(cancelled.status, "cancelled");
});
