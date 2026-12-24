// О1.7. Інтерфейс клієнта: машини, бронювання (головна операція О1.4), показ результату,
// помилки у форматі Problem Details і читання всіх сторінок списку (О1.5).

import {
    createApi, DEFAULT_API, describeProblem, NetworkError, Problem, PROGRAM_FOR_KIND, BASIC_PROGRAMS,
    UnknownResultError, newKey,
} from "./api.js";

import {createNotificationClient} from "./notifications.js";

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
let notificationClient = null;

function api() {
    return createApi({baseUrl: $("api").value.trim() || DEFAULT_API, token: accessToken,});
}

// О5.4. Відображення сповіщень користувача.
function renderNotification(notification) {
    const titles = {
        "cycle.started": "Прання або сушіння розпочато",
        "cycle.finished": "Цикл завершено",
        "cycle.start_failed": "Не вдалося запустити цикл",
    };
    const payload = notification.payload ?? {};
    const item = el(
        "li",
        {className: "notification"},

        el(
            "strong",
            {},
            `#${notification.position} · ${
                titles[notification.event_type] ??
                notification.event_type
            }`,
        ),

        el(
            "div",
            {},
            `Машина №${payload.machine_id ?? "—"} · ` +
            `Цикл №${payload.cycle_id ?? "—"}`,
        ),

        el(
            "div",
            {className: "notification-time"},
            fmtTime(notification.created_at),
        ),
    );

    $("notification-list").prepend(item);
    $("notification-position").textContent =
        String(notification.position);
}

function stopNotifications() {
    notificationClient?.stop();
    notificationClient = null;

    $("notifications-card").hidden = true;
    $("notification-list").replaceChildren();
    $("notification-position").textContent = "0";

    $("ws-status").textContent = "Не підключено";
    $("ws-status").className = "muted";
}

function startNotifications() {
    stopNotifications();

    $("notifications-card").hidden = false;

    notificationClient = createNotificationClient({
        api: api(),

        baseUrl: $("api").value.trim() || DEFAULT_API,

        onNotification: renderNotification,

        onStatus: (message, connected) => {
            $("ws-status").textContent = message;

            $("ws-status").className = connected
                ? "ws-connected"
                : "ws-disconnected";
        },
    });
}

function updateAuthInfo() {
    $("auth-info").textContent = loggedInUser ? `${loggedInUser.name} · роль: ${loggedInUser.role}` : "Вхід не виконано";

    $("logout").disabled = !accessToken;
}

function clearSession() {
    stopNotifications();

    // Решта наявного коду залишається без змін.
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

// О4.5. Запуск циклу та показ результату операції.

const activeStarts = new Set();

const OPERATION_LABELS = {
    pending: "Очікування оброблення",
    running: "Виконується оплата й запуск",
    succeeded: "Оплата успішна. Машину запущено",
    failed: "Не вдалося запустити машину",
};

const FAILURE_LABELS = {
    payment_declined: "Оплату відхилено",
};

function startStorageKey(cycleId) {
    return "laundry.start." + JSON.stringify([
        $("api").value.trim() || DEFAULT_API,
        loggedInUser?.id,
        cycleId,
    ]);
}

function showOperation(operation) {
    const result = operation.result ?? {};
    const failed = operation.state === "failed";

    showResult(el("div", {
        className: failed ? "problem" :
            operation.state === "succeeded" ? "ok" : "muted",
    },
        el("h3", {},
            OPERATION_LABELS[operation.state] ?? operation.state),
        details([
            ["Операція", operation.id],
            ["Цикл", operation.cycle_id],
            ["Стан", operation.state],
            ["Версія", operation.version],
            ["Причина", FAILURE_LABELS[result.reason] ?? result.reason],
            ["Оплата", result.payment_id],
            ["Зовнішній ефект", result.effect_id],
        ]),
    ));
}

async function startAndWatch(cycle) {
    if (!loggedInUser) {
        throw new Error("Спочатку увійдіть в обліковий запис");
    }

    const slot = startStorageKey(cycle.id);

    if (activeStarts.has(slot)) return;

    // Ключ зберігається при повторі та перезавантаженні сторінки.
    let key = localStorage.getItem(slot);

    if (!key) {
        key = newKey();
        localStorage.setItem(slot, key);
    }

    const sessionToken = accessToken;
    const sessionApi = $("api").value.trim();
    const sameSession = () =>
        accessToken === sessionToken &&
        $("api").value.trim() === sessionApi;

    const service = api();
    activeStarts.add(slot);

    let completed = false;

    try {
        showResult(el("p", {}, "Надсилаємо запит на запуск…"));

        const accepted = await service.startCycle(cycle.id, {key});

        if (!sameSession()) return;

        let lastVersion = null;

        const operation = await service.waitOperation(accepted, {
            shouldContinue: sameSession,
            onUpdate: (current) => {
                if (sameSession() && current.version !== lastVersion) {
                    showOperation(current);
                    lastVersion = current.version;
                }
            },
        });

        if (!sameSession()) return;

        showOperation(operation);
        completed = true;

    } catch (error) {
        if (!sameSession()) return;

        if (error instanceof UnknownResultError ||
            error instanceof NetworkError) {
            showResult(el("div", {className: "problem"},
                el("h3", {}, "Результат запуску поки невідомий"),
                el("p", {},
                    "Натисніть «Перевірити запуск». ",
                    "Буде використано той самий ключ."),
            ));
        } else {
            showError(error);
        }
    } finally {
        activeStarts.delete(slot);
    }

    if (sameSession() && completed) {
        await Promise.allSettled([loadMachines(), loadCycles()]);
    }
}

function cycleActions(c) {
    const slot = startStorageKey(c.id);
    const previousKey = localStorage.getItem(slot);
    const start = el("button", {
        type: "button",
        textContent: previousKey ? "Перевірити запуск" : "Оплатити й запустити",
        disabled: activeStarts.has(slot),
    });

    start.onclick = () => withButton(start, async () => {
        await startAndWatch(c);

        if (localStorage.getItem(slot)) {
            start.textContent = "Перевірити запуск";
        }
    });

    if (c.status !== "held") return previousKey ? start : "";
    if (activeStarts.has(slot)) return start;
    const kind = c.program.endsWith("_dry") ? "dryer" : "washer";
    const others = programs.filter((p) => p.kind === kind && p.id !== c.program);
    const changes = others.flatMap((p) => {
        const change = el("button", {type: "button", className: "secondary", textContent: `→ ${p.id}`});
        change.onclick = () => withButton(change, () => changeProgram(c, p.id));
        return [change, " "];
    });
    const stop = el("button", {type: "button", className: "secondary", textContent: "Скасувати"});
    stop.onclick = () => withButton(stop, () => cancel(c));
    return el("span", {}, start, " ", ...changes, stop);
}

// О6.1. Вибір програми будується за відповіддю сервера.
let programs = BASIC_PROGRAMS;

function programLabel(p) {
    const work = p.kind === "dryer" ? "сушіння" : "прання";
    const power = p.power_w ? `, ${p.power_w} Вт` : "";
    return `${p.id} — ${work}, ${p.duration_min} хв${power}, ${fmtMoney(p.price_kopecks, p.currency)}`;
}

async function loadPrograms() {
    programs = await api().listPrograms();
    const select = $("book-form").elements.program;
    const chosen = select.value;
    select.replaceChildren(
        ...programs.map((p) => el("option", {value: p.id, textContent: programLabel(p)})),
        el("option", {value: "turbo_wash", textContent: "turbo_wash — немає в контракті (422)"}),
    );
    if ([...select.options].some((option) => option.value === chosen)) select.value = chosen;
}

async function loadMachines() {
    await loadPrograms();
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
        el("td", {}, c.id), el("td", {}, c.machine_id),
        el("td", {}, c.power_w ? `${c.program}, ${c.power_w} Вт` : c.program), el("td", {}, badge(c.status)),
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

        stopNotifications();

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
        startNotifications();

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
