// О1.7. Звернення клієнта до Web API «Пральня гуртожитку» (контракт web/openapi.yaml).
// Модуль не працює з DOM, тому його перевіряють тести: node --test web/frontend/tests/api.test.mjs
//
// Домовленості контракту, яких дотримується клієнт:
// - О3.4. Авторизація через JWT у заголовку Authorization: Bearer <token>;
// - помилки — Problem Details (application/problem+json); рішення за status і code;
// - у відповідях можуть з'явитися нові поля — клієнт бере лише відомі (pickCycle, pickMachine);
// - список циклів читається сторінками за next_cursor, доки він не стане null.
//
// ЛР2, О2.4. Повторні спроби бронювання: ОДИН ключ Idempotency-Key на намір користувача
// (на одне натискання «Забронювати»), той самий у всіх спробах. Пауза росте експоненційно
// з випадковим розсіюванням (full jitter) і не менша за Retry-After; кількість спроб і загальний
// час обмежені. Якщо остаточної відповіді так і не отримано - UnknownResultError
// («результат невідомий»): бронювання могло відбутися, тож повторювати треба з тим самим ключем.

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

/** Остаточну відповідь не отримано: бронювання могло як відбутися, так і ні. */
export class UnknownResultError extends Error {
    constructor(key, attempts, lastError) {
        super("Результат невідомий");
        this.key = key;
        this.attempts = attempts;
        this.lastError = lastError;
    }
}

export const RETRY = {maxAttempts: 5, totalMs: 15000, baseMs: 300, capMs: 5000};

/** Чи можна повторити спробу з тим самим ключем: збій мережі, перевантаження, «ще обробляється». */
export function isRetryable(error) {
    if (error instanceof NetworkError) return true;
    if (!(error instanceof Problem)) return false;
    if ([429, 502, 503, 504].includes(error.status)) return true;
    return error.status === 409 && error.code === "idempotency_in_progress";
}

/** Пауза перед спробою attempt (1, 2, ...): full jitter у межах base·2^(attempt-1), не більше cap,
 * але не менше за Retry-After сервера. */
export function backoffMs(attempt, retryAfterS = null, {baseMs = RETRY.baseMs, capMs = RETRY.capMs, random = Math.random} = {}) {
    const ceiling = Math.min(capMs, baseMs * 2 ** (attempt - 1));
    const jittered = Math.floor(random() * ceiling);
    const serverMin = retryAfterS == null ? 0 : retryAfterS * 1000;
    return Math.max(jittered, serverMin);
}

const parseRetryAfter = (value) => {
    if (value == null || value.trim() === "") return null;
    const seconds = Number(value);
    return Number.isFinite(seconds) && seconds >= 0 ? seconds : null;
};

export const newKey = () => globalThis.crypto.randomUUID();

const CYCLE_FIELDS = [
    "id", "machine_id", "program", "duration_min", "power_w", "status", "version",
    "price_kopecks", "currency", "created_at", "expires_at", "started_at", "finished_at",
];
const MACHINE_FIELDS = ["id", "floor_id", "kind", "power_w", "status"];

const pick = (fields) => (obj) => Object.fromEntries(fields.map((f) => [f, obj?.[f] ?? null]));

/** Лише поля контракту: невідоме додаткове поле відповіді клієнт ігнорує. */
export const pickCycle = pick(CYCLE_FIELDS);
export const pickMachine = pick(MACHINE_FIELDS);

/** Програма за типом машини для кнопки «Забронювати». */
export const PROGRAM_FOR_KIND = {washer: "standard_wash", dryer: "standard_dry"};

/** О6.2. Програми попередньої версії сервера: вона не має маршруту GET /v1/programs. */
export const BASIC_PROGRAMS = [
    {id: "standard_wash", kind: "washer", duration_min: 60, price_kopecks: 5000, currency: "UAH", power_w: null},
    {id: "quick_wash", kind: "washer", duration_min: 30, price_kopecks: 3000, currency: "UAH", power_w: null},
    {id: "standard_dry", kind: "dryer", duration_min: 45, price_kopecks: 4000, currency: "UAH", power_w: null},
    {id: "quick_dry", kind: "dryer", duration_min: 25, price_kopecks: 2500, currency: "UAH", power_w: null},
];
const PROGRAM_FIELDS = ["id", "kind", "duration_min", "price_kopecks", "currency", "power_w"];

export function createApi({
    baseUrl = DEFAULT_API, token = null, fetchImpl = globalThis.fetch,
    sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    now = () => Date.now(), random = Math.random, retry = RETRY,
} = {}) {
    const base = baseUrl.replace(/\/+$/, "");

    async function request(method, path, {json, rawBody, headers: extra = {}} = {}) {
        const headers = {...extra};
        if (token) headers["Authorization"] = `Bearer ${token}`;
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
            const error = new Problem(reply.status, problem, requestId);
            error.retryAfter = parseRetryAfter(reply.headers.get("retry-after"));
            throw error;
        }
        return {
            status: reply.status,
            data,
            location: reply.headers.get("location"),
            retryAfter: parseRetryAfter(reply.headers.get("retry-after")),
            requestId,
            instance: reply.headers.get("x-instance"),
            etag: reply.headers.get("etag"),
            replayed: reply.headers.get("idempotent-replayed") === "true",
        };
    }

    /** Повторює один запит із тим самим ключем, доки не буде остаточної відповіді. */
    async function withRetries(send, key, onAttempt) {
        const started = now();
        let lastError = null;
        for (let attempt = 1; attempt <= retry.maxAttempts; attempt += 1) {
            onAttempt?.(attempt, key);
            try {
                return await send();
            } catch (error) {
                if (!isRetryable(error)) throw error; // остаточна відповідь сервера (201, 409 busy, 422...)
                lastError = error;
            }
            if (attempt === retry.maxAttempts) break;
            const wait = backoffMs(attempt, lastError.retryAfter ?? null,
                {baseMs: retry.baseMs, capMs: retry.capMs, random});
            if (now() - started + wait > retry.totalMs) break; // загальний час вичерпано
            await sleep(wait);
        }
        throw new UnknownResultError(key, retry.maxAttempts, lastError);
    }

    return {
        request,

        // О3.4. Вхід, вихід та перевірка поточного користувача.
        login: async (name, password) =>
            (await request("POST", "/v1/auth/login", {
                json: {name, password},
            })).data,

        logout: async () =>
            (await request("POST", "/v1/auth/logout")).data,

        me: async () =>
            (await request("GET", "/v1/me")).data,

        // О5.1. Отримання одноразового WebSocket-квитка.
        createWsTicket: async () => (await request("POST", "/v1/ws-tickets")).data,

        // О5.3. Поточна межа стрічки сповіщень.
        notificationHead: async () => (await request("GET", "/v1/me/notifications/head")).data,

        // О5.3. Читання історії сповіщень.
        async listNotifications(after = 0, until = null, limit = 100) {
            const params = new URLSearchParams({
                after: String(after), limit: String(limit),
            });

            if (until !== null) {
                params.set("until", String(until));
            }

            return (await request("GET", `/v1/me/notifications?${params}`)).data;
        },

        // О3.2, О3.4. Сервер перевіряє роль staff.
        listStaffCycles: async () =>
            (await request("GET", "/v1/staff/cycles")).data,

        health: () => request("GET", "/health"),

        async listMachines() {
            const reply = await request("GET", "/v1/machines");
            return (reply.data.items ?? []).map(pickMachine);
        },

        /** О6.1. Програми, які зараз приймає сервер: нові з'являються, коли ввімкнено прапорець. */
        async listPrograms() {
            try {
                const reply = await request("GET", "/v1/programs");
                return (reply.data.items ?? []).map(pick(PROGRAM_FIELDS));
            } catch (error) {
                if (error instanceof Problem && error.status === 404) return BASIC_PROGRAMS;
                throw error;
            }
        },

        /** Бронювання (О1.4) з ключем ідемпотентності й повторами (О2.4). Ключ можна передати,
         * щоб повторити той самий намір після «результат невідомий». */
        async createCycle(machineId, program, {key = newKey(), onAttempt} = {}) {
            const json = {machine_id: String(machineId), program};
            const reply = await withRetries(
                () => request("POST", "/v1/cycles", {json, headers: {"Idempotency-Key": key}}), key, onAttempt);
            return {...reply, key, cycle: pickCycle(reply.data)};
        },

        // О4.5. Асинхронний запуск із ключем ідемпотентності.
        async startCycle(id, {key = newKey()} = {}) {
            const reply = await withRetries(
                () => request(
                    "POST",
                    `/v1/cycles/${encodeURIComponent(id)}/starts`,
                    {headers: {"Idempotency-Key": key}},
                ),
                key,
            );

            if (reply.status !== 202 || !reply.data?.id) {
                throw new Error("Некоректна відповідь запуску");
            }

            return {...reply, key};
        },

        // Опитування стану з дотриманням Retry-After.
        async waitOperation(accepted, {
            onUpdate,
            maxWaitMs = 120000,
            shouldContinue = () => true,
        } = {}) {
            const id = accepted.data.id;
            const path = `/v1/operations/${encodeURIComponent(id)}`;

            if (accepted.location !== path) {
                throw new Error("Некоректний Location операції");
            }

            const deadline = now() + maxWaitMs;
            let current = accepted;
            let delay = Math.max(250, (current.retryAfter ?? 1) * 1000);

            onUpdate?.(current.data);

            while (true) {
                if (!shouldContinue()) {
                    throw new Error("Опитування припинено");
                }

                if (["succeeded", "failed"].includes(current.data.state)) {
                    return current.data;
                }

                if (!["pending", "running"].includes(current.data.state)) {
                    throw new Error("Невідомий стан операції");
                }

                if (now() + delay > deadline) {
                    throw new Error(
                        "Операція ще виконується. Перевірте її стан повторно.",
                    );
                }

                await sleep(delay);

                if (!shouldContinue()) {
                    throw new Error("Опитування припинено");
                }

                try {
                    const reply = await request("GET", path);

                    if (reply.data?.id !== id) {
                        throw new Error("Некоректний ідентифікатор операції");
                    }

                    current = reply;
                    delay = Math.max(250, (reply.retryAfter ?? 1) * 1000);
                    onUpdate?.(current.data);

                } catch (error) {
                    if (!isRetryable(error)) throw error;

                    delay = Math.max(
                        1000,
                        (error.retryAfter ?? 1) * 1000,
                    );
                }
            }
        },

        async getCycle(id) {
            const reply = await request("GET", `/v1/cycles/${encodeURIComponent(id)}`);
            return {...pickCycle(reply.data), etag: reply.etag};
        },

        /** Д2.4. Зміна програми з If-Match: застаріла версія - Problem 412. */
        async changeProgram(id, program, etag) {
            const reply = await request("PATCH", `/v1/cycles/${encodeURIComponent(id)}`,
                {json: {program}, headers: etag ? {"If-Match": etag} : {}});
            return {...pickCycle(reply.data), etag: reply.etag};
        },

        /** Д2.5. Скасування; повторне повертає вже зафіксований стан. */
        async cancelCycle(id) {
            const reply = await request("POST", `/v1/cycles/${encodeURIComponent(id)}/cancel`);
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
    unauthorized: "Потрібно увійти в обліковий запис.",
    idempotency_key_reused: "Цей ключ уже використано для іншого запиту.",
    idempotency_in_progress: "Запит ще обробляється — спробуйте за мить.",
    rate_limited: "Забагато змін за короткий час — зачекайте.",
    precondition_failed: "Цикл уже змінили — оновіть дані й спробуйте знову.",
    precondition_required: "Потрібна версія циклу (If-Match).",
    cycle_not_modifiable: "Змінити можна лише заброньований цикл.",
    cycle_not_cancellable: "Скасувати можна лише заброньований цикл.",
    db_pool_exhausted: "Сервер перевантажено — спробуйте пізніше.",
};

export function describeProblem(problem) {
    return MESSAGES[problem.code] ?? problem.body.title ?? `Помилка HTTP ${problem.status}`;
}
