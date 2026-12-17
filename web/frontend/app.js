// О1.7. Інтерфейс клієнта: машини, бронювання (головна операція О1.4), показ результату,
// помилки у форматі Problem Details і читання всіх сторінок списку (О1.5).

import {
    createApi, DEFAULT_API, describeProblem, NetworkError, Problem, PROGRAM_FOR_KIND, PROGRAMS_FOR_KIND,
    UnknownResultError,
} from "./api.js";

const $ = (id) => document.getElementById(id);
const store = {
    get: (key, fallback) => localStorage.getItem(key) ?? fallback,
    set: (key, value) => localStorage.setItem(key, value),
};

// Час у контракті — UTC; показуємо в зоні гуртожитку (floor.timezone, О1.2).
const ZONE = "Europe/Kyiv";
const timeFmt = new Intl.DateTimeFormat("uk-UA", {timeZone: ZONE, dateStyle: "short", timeStyle: "medium"});
const fmtTime = (iso) => (iso ? timeFmt.format(new Date(iso)) : "—");

// Гроші — цілі копійки; ділимо без float.
const fmtMoney = (kopecks, currency = "UAH") =>
    kopecks == null ? "—" : `${Math.trunc(kopecks / 100)},${String(kopecks % 100).padStart(2, "0")} ${currency === "UAH" ? "грн" : currency}`;

const KIND = {washer: "пральна", dryer: "сушильна"};
const STATUS = {
    available: "вільна", reserved: "заброньована", running: "працює", out_of_service: "не працює",
    held: "заброньовано", done: "завершено", expired: "прострочено", cancelled: "скасовано",
};

function el(tag, props = {}, ...children) {
    const node = Object.assign(document.createElement(tag), props);
    for (const child of children) node.append(child instanceof Node ? child : String(child ?? ""));
    return node;
}

const badge = (status) => el("span", {className: `badge ${status}`}, STATUS[status] ?? status);

// О3.4. JWT зберігається лише в пам'яті клієнта.
let accessToken = null;
let loggedInUser = null;

function api() {
    return createApi({baseUrl: $("api").value.trim() || DEFAULT_API, token: accessToken,});
}

function updateAuthInfo() {
    $("auth-info").textContent = loggedInUser ? `${loggedInUser.name} · роль: ${loggedInUser.role}` : "Вхід не виконано";

    $("logout").disabled = !accessToken;
}

function clearSession() {
    accessToken = null;
    loggedInUser = null;
    $("cycles").tBodies[0].replaceChildren();
    $("cycles-info").textContent = "";
    $("machines").tBodies[0].replaceChildren();
    $("auth-info").textContent = "Вхід не виконано";
    updateAuthInfo();
}

// ---------- показ результату й помилок ----------

function showResult(node) {
    $("result").replaceChildren(node);
    $("result-card").scrollIntoView({behavior: "smooth", block: "nearest"});
}

function details(pairs) {
    const dl = el("dl");
    for (const [k, v] of pairs) {
        if (v !== undefined && v !== null && v !== "") dl.append(el("dt", {}, k), el("dd", {}, v));
    }
    return dl;
}

function showError(error) {
    if (error instanceof Problem) {
        const b = error.body;
        const box = el("div", {className: "problem"},
            el("h3", {}, `${error.status} · ${describeProblem(error)}`),
            details([
                ["title", b.title], ["code", b.code], ["detail", b.detail],
                ["type", b.type], ["request_id", error.requestId],
            ]),
        );
        if (Array.isArray(b.errors) && b.errors.length) {
            box.append(el("p", {className: "muted"}, "Поля з помилками:"),
                el("ul", {}, ...b.errors.map((e) => el("li", {}, `${e.field}: ${e.message}`))));
        }
        showResult(box);
    } else if (error instanceof UnknownResultError) {
        showUnknown(error);
    } else if (error instanceof NetworkError) {
        showResult(el("div", {className: "problem"}, el("h3", {}, "Немає зв'язку"), el("p", {}, error.message)));
    } else {
        showResult(el("div", {className: "problem"}, el("h3", {}, "Помилка клієнта"), el("p", {}, String(error))));
    }
}

// О2.4. Остаточної відповіді немає: бронювання могло відбутися. Повторюємо ТОЙ САМИЙ намір
// тим самим ключем - сервер поверне збережений результат, а не створить другий цикл.
let unknownIntent = null;

function showUnknown(error) {
    const retry = el("button", {type: "button", textContent: "Повторити з тим самим ключем"});
    retry.onclick = () => withButton(retry, () => book(unknownIntent.machineId, unknownIntent.program, error.key));
    const last = error.lastError;
    showResult(el("div", {className: "problem"},
        el("h3", {}, "Результат невідомий"),
        el("p", {}, "Сервер не дав остаточної відповіді. Машину могло бути заброньовано — ",
            "перевірте «Мої цикли» або повторіть запит із тим самим ключем (другого бронювання не буде)."),
        details([
            ["Idempotency-Key", error.key], ["спроб", error.attempts],
            ["остання помилка", last instanceof Problem ? `${last.status} ${last.code ?? ""}` : last?.message],
        ]),
        retry,
    ));
}

function showBooked({cycle, location, requestId, instance, key, replayed}) {
    showResult(el("div", {className: "ok"},
        el("h3", {}, `Машину ${cycle.machine_id} заброньовано${replayed ? " (збережений результат повтору)" : ""}`),
        el("p", {}, "Бронювання діє 10 хвилин — до ", el("strong", {}, fmtTime(cycle.expires_at)), ` (${ZONE}).`),
        details([
            ["цикл", cycle.id], ["стан", STATUS[cycle.status] ?? cycle.status], ["програма", cycle.program],
            ["тривалість", `${cycle.duration_min} хв`], ["вартість", fmtMoney(cycle.price_kopecks, cycle.currency)],
            ["Location", location], ["екземпляр", instance], ["request_id", requestId], ["Idempotency-Key", key],
        ]),
    ));
}

// ---------- дії ----------

async function withButton(button, action) {
    button.disabled = true;
    try {
        await action();
    } catch (error) {
        showError(error);
    } finally {
        button.disabled = false;
    }
}

async function book(machineId, program, key) {
    unknownIntent = {machineId, program};
    const reply = await api().createCycle(machineId, program, {
        key,
        onAttempt: (n, k) => { if (n > 1) $("result").textContent = `Спроба ${n} з ключем ${k}…`; },
    });
    showBooked(reply);
    await Promise.allSettled([loadMachines(), loadCycles()]);
}

// Д2.4: зміна програми - спершу читаємо цикл (ETag), потім PATCH з If-Match.
async function changeProgram(cycle, program) {
    const current = await api().getCycle(cycle.id);
    const changed = await api().changeProgram(cycle.id, program, current.etag);
    showResult(el("div", {className: "ok"}, el("h3", {}, `Цикл ${changed.id}: програма ${changed.program}`),
        details([["тривалість", `${changed.duration_min} хв`], ["вартість", fmtMoney(changed.price_kopecks)],
            ["ETag", changed.etag]])));
    await loadCycles();
}

// Д2.5: скасування; повторне натискання поверне той самий стан cancelled.
async function cancel(cycle) {
    const cancelled = await api().cancelCycle(cycle.id);
    showResult(el("div", {className: "ok"}, el("h3", {}, `Цикл ${cancelled.id} скасовано`)));
    await Promise.allSettled([loadMachines(), loadCycles()]);
}

function cycleActions(c) {
    if (c.status !== "held") return "";
    const kind = c.program.endsWith("_dry") ? "dryer" : "washer";
    const other = PROGRAMS_FOR_KIND[kind].find((p) => p !== c.program);
    const change = el("button", {type: "button", className: "secondary", textContent: `→ ${other}`});
    change.onclick = () => withButton(change, () => changeProgram(c, other));
    const stop = el("button", {type: "button", className: "secondary", textContent: "Скасувати"});
    stop.onclick = () => withButton(stop, () => cancel(c));
    return el("span", {}, change, " ", stop);
}

async function loadMachines() {
    const machines = await api().listMachines();
    const rows = machines.map((m) => {
        const button = el("button", {type: "button", textContent: "Забронювати"});
        button.disabled = m.status !== "available";
        button.onclick = () => withButton(button, () => book(m.id, PROGRAM_FOR_KIND[m.kind]));
        return el("tr", {},
            el("td", {}, m.id), el("td", {}, KIND[m.kind] ?? m.kind), el("td", {}, `${m.power_w} Вт`),
            el("td", {}, badge(m.status)), el("td", {}, button));
    });
    $("machines").tBodies[0].replaceChildren(...(rows.length ? rows : [el("tr", {}, el("td", {colSpan: 5}, "Машин немає"))]));
}

async function loadCycles() {
    const limit = Number($("limit").value);
    const info = $("cycles-info");
    const {items, pages} = await api().listAllCycles({
        limit,
        onPage: (n, count) => (info.textContent = `Сторінка ${n}: ${count} записів…`),
    });
    info.textContent = `Прочитано ${pages} стор. по ${limit}: усього ${items.length} циклів.`;
    $("cycles").tBodies[0].replaceChildren(...items.map((c) => el("tr", {},
        el("td", {}, c.id), el("td", {}, c.machine_id), el("td", {}, c.program), el("td", {}, badge(c.status)),
        el("td", {}, fmtMoney(c.price_kopecks, c.currency)), el("td", {}, fmtTime(c.created_at)),
        el("td", {}, fmtTime(c.expires_at)), el("td", {}, cycleActions(c)),
    )));
}

// ---------- підключення обробників ----------

$("api").value = store.get("laundry.api", DEFAULT_API);
$("api").onchange = () => store.set("laundry.api", $("api").value.trim());

$("health").onclick = (event) => withButton(event.target, async () => {
    const reply = await api().health();
    $("health-out").textContent = `${reply.data.status} · екземпляр ${reply.data.instance} · request_id ${reply.requestId}`;
});

$("load-machines").onclick = (event) => withButton(event.target, loadMachines);
$("load-cycles").onclick = (event) => withButton(event.target, loadCycles);

$("book-form").onsubmit = (event) => {
    event.preventDefault();
    const form = new FormData(event.target);
    withButton(event.submitter, () => book(form.get("machine_id").trim(), form.get("program")));
};

$("bad-json").onclick = (event) => withButton(event.target, async () => {
    await api().request("POST", "/v1/cycles", {rawBody: '{"machine_id": "1", "program": '});
});

// О3.4. Вхід користувача та отримання JWT.
$("login-form").onsubmit = (event) => {
    event.preventDefault();

    withButton(event.submitter, async () => {
        const form = new FormData(event.target);

        accessToken = null;
        loggedInUser = null;
        updateAuthInfo();

        const result = await api().login(
            form.get("name").trim(),
            form.get("password")
        );

        accessToken = result.access_token;

        try {
            loggedInUser = await api().me();
        } catch (error) {
            clearSession();
            throw error;
        }

        updateAuthInfo();
        event.target.elements.password.value = "";

        showResult(el("div", {className: "ok"},
            el("h3", {}, `Вхід виконано: ${loggedInUser.name}`),
            el("p", {}, `Роль: ${loggedInUser.role}`)
        ));
    });
};

// О3.4, Д3.1. Вихід і відкликання JWT на сервері.
$("logout").onclick = (event) => withButton(event.target, async () => {
    try {
        await api().logout();
    } finally {
        clearSession();
    }

    showResult(el("div", {className: "ok"},
        el("h3", {}, "Вихід виконано")
    ));
});

// О3.4. Перевірка доступу до чужого циклу.
$("check-foreign").onclick = (event) =>
    withButton(event.target, async () => {
        const cycleId = $("check-cycle-id").value.trim();

        if (!cycleId) {
            throw new Error("Вкажіть ID циклу");
        }

        const cycle = await api().getCycle(cycleId);

        showResult(el("div", {className: "ok"},
            el("h3", {}, `Доступ до циклу ${cycle.id} дозволено`)
        ));
    });

// О3.4. Перевірка доступу до функції персоналу.
$("check-staff").onclick = (event) =>
    withButton(event.target, async () => {
        const data = await api().listStaffCycles();

        showResult(el("div", {className: "ok"},
            el("h3", {}, "Доступ персоналу дозволено"),
            el("p", {}, `Отримано циклів: ${data.items.length}`)
        ));
    });

updateAuthInfo();
