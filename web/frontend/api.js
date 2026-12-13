// О1.7. Звернення клієнта до Web API «Пральня гуртожитку» (контракт web/openapi.yaml).
// Модуль не працює з DOM, тому його перевіряють тести: node --test web/frontend/tests/api.test.mjs
//
// Домовленості контракту, яких дотримується клієнт:
// - користувач до ЛР3 — заголовок X-User-Id;
// - помилки — Problem Details (application/problem+json); рішення за status і code;
// - у відповідях можуть з'явитися нові поля — клієнт бере лише відомі (pickCycle, pickMachine);
// - список циклів читається сторінками за next_cursor, доки він не стане null.

export const DEFAULT_API = "http://localhost:8080"; // nginx із web/compose.yaml

export class Problem extends Error {
    constructor(status, body, requestId) {
        super(body?.title ?? `HTTP ${status}`);
        this.status = status;
        this.body = body ?? {};
        this.requestId = body?.request_id ?? requestId ?? null;
    }

    get code() {
        return this.body.code ?? null;
    }
}

export class NetworkError extends Error {}

const CYCLE_FIELDS = [
    "id", "machine_id", "program", "duration_min", "status", "version",
    "price_kopecks", "currency", "created_at", "expires_at", "started_at", "finished_at",
];
const MACHINE_FIELDS = ["id", "floor_id", "kind", "power_w", "status"];

const pick = (fields) => (obj) => Object.fromEntries(fields.map((f) => [f, obj?.[f] ?? null]));

/** Лише поля контракту: невідоме додаткове поле відповіді клієнт ігнорує. */
export const pickCycle = pick(CYCLE_FIELDS);
export const pickMachine = pick(MACHINE_FIELDS);

/** Програма за типом машини (навчальні параметри О1.4). */
export const PROGRAM_FOR_KIND = {washer: "standard_wash", dryer: "standard_dry"};

export function createApi({baseUrl = DEFAULT_API, userId, fetchImpl = globalThis.fetch} = {}) {
    const base = baseUrl.replace(/\/+$/, "");

    async function request(method, path, {json, rawBody} = {}) {
        const headers = {};
        if (userId) headers["X-User-Id"] = String(userId);
        let body;
        if (rawBody !== undefined) {
            headers["Content-Type"] = "application/json";
            body = rawBody; // для демонстрації 400: навмисно пошкоджений JSON
        } else if (json !== undefined) {
            headers["Content-Type"] = "application/json";
            body = JSON.stringify(json);
        }

        let reply;
        try {
            reply = await fetchImpl(base + path, {method, headers, body});
        } catch (error) {
            throw new NetworkError(`Сервер ${base} недоступний: ${error.message}`);
        }

        const requestId = reply.headers.get("x-request-id");
        const type = reply.headers.get("content-type") ?? "";
        const data = type.includes("json") ? await reply.json().catch(() => null) : await reply.text();

        if (!reply.ok) {
            // Відповідь не у форматі Problem Details (напр., 502 від nginx) теж показуємо як Problem.
            const problem = data && typeof data === "object"
                ? data
                : {title: `HTTP ${reply.status}`, status: reply.status, detail: String(data ?? "").slice(0, 200)};
            throw new Problem(reply.status, problem, requestId);
        }
        return {
            status: reply.status,
            data,
            location: reply.headers.get("location"),
            requestId,
            instance: reply.headers.get("x-instance"),
        };
    }

    return {
        request,

        health: () => request("GET", "/health"),

        async listMachines() {
            const reply = await request("GET", "/v1/machines");
            return (reply.data.items ?? []).map(pickMachine);
        },

        async createCycle(machineId, program) {
            const reply = await request("POST", "/v1/cycles", {json: {machine_id: String(machineId), program}});
            return {...reply, cycle: pickCycle(reply.data)};
        },

        async getCycle(id) {
            const reply = await request("GET", `/v1/cycles/${encodeURIComponent(id)}`);
            return pickCycle(reply.data);
        },

        async listCyclesPage({limit = 20, cursor} = {}) {
            const query = new URLSearchParams({limit: String(limit)});
            if (cursor) query.set("cursor", cursor);
            const reply = await request("GET", `/v1/cycles?${query}`);
            return {items: (reply.data.items ?? []).map(pickCycle), nextCursor: reply.data.next_cursor ?? null};
        },

        /** Читає ВСІ сторінки: передає next_cursor назад, доки він не стане null. */
        async listAllCycles({limit = 20, onPage, maxPages = 1000} = {}) {
            const all = [];
            const seen = new Set();
            let cursor = null;
            let pages = 0;
            do {
                const page = await this.listCyclesPage({limit, cursor});
                pages += 1;
                all.push(...page.items);
                onPage?.(pages, page.items.length);
                cursor = page.nextCursor;
                if (cursor && seen.has(cursor)) {
                    throw new Error("Сервер повторно повернув той самий курсор");
                }
                if (cursor) seen.add(cursor);
            } while (cursor && pages < maxPages);
            return {items: all, pages};
        },
    };
}

/** Зрозуміле повідомлення за машинним кодом помилки (не за текстом detail). */
export const MESSAGES = {
    machine_busy: "Машина вже зайнята іншим бронюванням.",
    machine_out_of_service: "Машину виведено з експлуатації.",
    program_machine_mismatch: "Ця програма не підходить до типу машини.",
    machine_not_found: "Такої машини немає.",
    cycle_not_found: "Цикл не знайдено.",
    validation_error: "Дані запиту некоректні.",
    malformed_json: "Тіло запиту не є коректним JSON.",
    invalid_cursor: "Курсор сторінки пошкоджено — почніть список спочатку.",
    unauthorized: "Користувача не вказано або не знайдено.",
};

export function describeProblem(problem) {
    return MESSAGES[problem.code] ?? problem.body.title ?? `Помилка HTTP ${problem.status}`;
}
