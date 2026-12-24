// ЛР6. Клієнт і сервер різних версій: node --test web/frontend/tests/versions.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import {BASIC_PROGRAMS, createApi} from "../api.js";
import {reconnectDelay} from "../notifications.js";

const reply = (status, body) => async () => new Response(JSON.stringify(body), {
    status, headers: {"Content-Type": status < 400 ? "application/json" : "application/problem+json"},
});

test("О6.2: новий клієнт і попередній сервер без /v1/programs - базові програми", async () => {
    const api = createApi({token: "t", fetchImpl: reply(404, {type: "x", title: "Not Found", status: 404, code: "not_found"})});
    assert.deepEqual(await api.listPrograms(), BASIC_PROGRAMS);
});

test("О6.1: список програм береться з відповіді, невідомі поля ігноруються", async () => {
    const eco = {id: "eco_wash", kind: "washer", duration_min: 90, price_kopecks: 4000, currency: "UAH", power_w: 1200};
    const api = createApi({token: "t", fetchImpl: reply(200, {items: [{...eco, added_later: 1}]})});
    assert.deepEqual(await api.listPrograms(), [eco]);
});

test("О6.1: інша помилка не маскується базовими програмами", async () => {
    const api = createApi({token: "t", fetchImpl: reply(401, {type: "x", title: "Unauthorized", status: 401, code: "unauthorized"})});
    await assert.rejects(api.listPrograms(), {status: 401});
});

test("О6.4: пауза перепідключення випадкова, зростає й має межу", () => {
    assert.equal(reconnectDelay(0, () => 0), 500);
    assert.equal(reconnectDelay(0, () => 1), 2000);
    assert.equal(reconnectDelay(1, () => 1), 4000);
    assert.equal(reconnectDelay(20, () => 1), 15000);
});
