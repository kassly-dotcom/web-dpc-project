// О1.7. Тести клієнтського модуля без браузера й сервера: fetch підміняється.
// Запуск із кореня репозиторію (Node.js 18+):  node --test web/frontend/tests/api.test.mjs

import assert from "node:assert/strict";
import {test} from "node:test";

import {createApi, describeProblem, NetworkError, Problem} from "../api.js";

function reply(status, body, headers = {}) {
    const isJson = typeof body === "object";
    return new Response(isJson ? JSON.stringify(body) : body, {
        status,
        headers: {"content-type": isJson ? (status >= 400 ? "application/problem+json" : "application/json") : "text/html", ...headers},
    });
}

function fakeFetch(handler) {
    const calls = [];
    const fn = async (url, init) => {
        calls.push({url, init});
        return handler(new URL(url), init, calls.length);
    };
    fn.calls = calls;
    return fn;
}

const cycle = (id, extra = {}) => ({
    id, machine_id: "1", program: "standard_wash", duration_min: 60, status: "held", version: 1,
    price_kopecks: 5000, currency: "UAH", created_at: "2026-11-18T18:05:00Z",
    expires_at: "2026-11-18T18:15:00Z", started_at: null, finished_at: null, ...extra,
});

test("бронювання надсилає JWT і тіло за контрактом", async () => {
    const fetch = fakeFetch(() => reply(201, cycle("42"), {location: "/v1/cycles/42", "x-request-id": "r1"}));
    const api = createApi({baseUrl: "http://nginx:8080/", token: "test-jwt-token", fetchImpl: fetch});
    const result = await api.createCycle(1, "standard_wash");

    const {url, init} = fetch.calls[0];
    assert.equal(url, "http://nginx:8080/v1/cycles");
    assert.equal(init.method, "POST");
    assert.equal(init.headers["Authorization"], "Bearer test-jwt-token");
    assert.equal("X-User-Id" in init.headers, false);
    assert.deepEqual(JSON.parse(init.body), {machine_id: "1", program: "standard_wash"});
    assert.equal(result.location, "/v1/cycles/42");
    assert.equal(result.requestId, "r1");
    assert.equal(result.cycle.id, "42");
});

test("невідоме додаткове поле відповіді не порушує роботу клієнта", async () => {
    const fetch = fakeFetch(() => reply(201, cycle("7", {floor_power_w: 4000, tariff: {night: true}})));
    const api = createApi({token: "test-jwt-token", fetchImpl: fetch});
    const {cycle: c} = await api.createCycle("1", "standard_wash");
    assert.equal(c.id, "7");
    assert.equal("floor_power_w" in c, false);
    assert.equal("tariff" in c, false);
});

test("Problem Details: status, code, errors і request_id доступні клієнту", async () => {
    const body = {
        type: "https://laundry.example.test/problems/machine-busy", title: "Machine is busy",
        status: 409, code: "machine_busy", detail: "Machine 1 already has an active cycle", request_id: "abc",
    };
    const api = createApi({token: "test-jwt-token", fetchImpl: fakeFetch(() => reply(409, body))});
    await assert.rejects(api.createCycle("1", "standard_wash"), (error) => {
        assert.ok(error instanceof Problem);
        assert.equal(error.status, 409);
        assert.equal(error.code, "machine_busy");
        assert.equal(error.requestId, "abc");
        assert.equal(describeProblem(error), "Машина вже зайнята іншим бронюванням.");
        return true;
    });
});

test("відповідь не у форматі Problem (502 від nginx) теж стає Problem", async () => {
    const api = createApi({token: "test-jwt-token", fetchImpl: fakeFetch(() => reply(502, "<html>Bad Gateway</html>", {"x-request-id": "n1"}))});
    await assert.rejects(api.listMachines(), (error) => {
        assert.ok(error instanceof Problem);
        assert.equal(error.status, 502);
        assert.equal(error.requestId, "n1");
        assert.equal(describeProblem(error), "HTTP 502");
        return true;
    });
});

test("недоступний сервер — NetworkError", async () => {
    const api = createApi({token: "test-jwt-token", fetchImpl: async () => { throw new TypeError("fetch failed"); }});
    await assert.rejects(api.health(), NetworkError);
});

test("клієнт читає всі сторінки списку за next_cursor", async () => {
    const pages = {
        "": {items: [cycle("5"), cycle("4")], next_cursor: "c1"},
        c1: {items: [cycle("3"), cycle("2")], next_cursor: "c2"},
        c2: {items: [cycle("1")], next_cursor: null},
    };
    const fetch = fakeFetch((url) => reply(200, pages[url.searchParams.get("cursor") ?? ""]));
    const api = createApi({token: "test-jwt-token", fetchImpl: fetch});
    const seen = [];
    const {items, pages: count} = await api.listAllCycles({limit: 2, onPage: (n) => seen.push(n)});

    assert.deepEqual(items.map((c) => c.id), ["5", "4", "3", "2", "1"]);
    assert.equal(count, 3);
    assert.deepEqual(seen, [1, 2, 3]);
    assert.ok(fetch.calls.every(({url}) => new URL(url).searchParams.get("limit") === "2"));
    assert.equal(new URL(fetch.calls[0].url).searchParams.has("cursor"), false);
});

test("повторений курсор не зациклює клієнта", async () => {
    const api = createApi({token: "test-jwt-token", fetchImpl: fakeFetch(() => reply(200, {items: [cycle("1")], next_cursor: "same"}))});
    await assert.rejects(api.listAllCycles({limit: 1}), /той самий курсор/);
});

test("вхід повертає JWT", async () => {
    const fetch = fakeFetch(() => reply(200, {
        access_token: "jwt-123",
        token_type: "bearer",
        expires_in: 1800,
    }));

    const api = createApi({fetchImpl: fetch});
    const result = await api.login("Student 1", "Student123!");

    assert.equal(new URL(fetch.calls[0].url).pathname, "/v1/auth/login");
    assert.equal(fetch.calls[0].init.method, "POST");
    assert.deepEqual(JSON.parse(fetch.calls[0].init.body), {
        name: "Student 1",
        password: "Student123!",
    });
    assert.equal(result.access_token, "jwt-123");
});

test("запит /v1/me передає JWT", async () => {
    const fetch = fakeFetch(() => reply(200, {
        id: "1", name: "Student 1", role: "user",
    }));

    const api = createApi({token: "jwt-123", fetchImpl: fetch});
    const user = await api.me();

    assert.equal(fetch.calls[0].init.headers["Authorization"], "Bearer jwt-123");
    assert.equal(user.role, "user");
});

test("вихід надсилає JWT", async () => {
    const fetch = fakeFetch(() => reply(200, {
        message: "Logged out",
    }));

    const api = createApi({token: "jwt-123", fetchImpl: fetch});
    await api.logout();

    assert.equal(new URL(fetch.calls[0].url).pathname, "/v1/auth/logout");
    assert.equal(fetch.calls[0].init.method, "POST");
    assert.equal(fetch.calls[0].init.headers["Authorization"], "Bearer jwt-123");
});