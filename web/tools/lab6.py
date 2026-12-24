"""ЛР6. Досліди на окремому стенді (проєкт laundry-lab6, nginx на 127.0.0.1:18090).

    python web/tools/lab6.py images             # образи: попередня версія (коміт 87bb196) і нова
    python web/tools/lab6.py all                # усі досліди по черзі, з чистої бази
    python web/tools/lab6.py rolling            # О6.1 + О6.4: розширення й оновлення під навантаженням
    python web/tools/lab6.py rollback           # О6.1: повернення, прапорець, скорочення, межа
    python web/tools/lab6.py drain              # О6.3: SIGTERM для сервера, шлюзу й обробника
    python web/tools/lab6.py flags              # Д6.3: сервіс прапорців
    python web/tools/lab6.py canary             # Д6.2: справна й зіпсована канарка
    python web/tools/lab6.py capture            # О6.2: записати запити й події попередньої версії
    python web/tools/lab6.py down               # прибрати стенд разом із його даними

rolling і rollback починають із чистої бази, решта дослідів сама ставить стенд на нову версію. Результати - web/results/lab6/*.json.
"""

import asyncio
import json
import os
import random
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import httpx
import psycopg
import websockets
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "web" / "results" / "lab6"
OLD_COMMIT = "87bb196"
OLD, NEW = "laundry-web:lab5", "laundry-web:lab6"
BASE = "http://127.0.0.1:18090"
APP_A = "http://127.0.0.1:18001"
SIMULATOR = "http://127.0.0.1:18084"
DATABASE = "postgresql://app:app@127.0.0.1:5446/laundry_web"
ORIGIN = "http://localhost:8083"
PASSWORD = "Lab6-pass!"
USERS = 20
COMPOSE = ["docker", "compose", "-p", "laundry-lab6", "-f", "compose.yaml", "-f", "web/compose.lab6.yaml"]
WORKERS = ["cycle-consumer", "outbox-publisher", "notification-publisher"]

ENV = {**os.environ, "WEB_PORT": "18090", "KAFKA_HOST_PORT": "19095", "WEB_PAYMENT_FAIL_RATE": "0",
       "RATE_LIMIT": "0",  # частоту змін обмежує Д2.1, а тут вимірюється оновлення
       "JWT_SECRET": "lab6-stand-secret-only-for-local-experiments"}


# ---------- стенд ----------

def compose(*args, check=True, **env):
    ENV.update(env)
    done = subprocess.run([*COMPOSE, *args], cwd=ROOT, env=ENV, capture_output=True, text=True, encoding="utf-8")
    if check and done.returncode:
        raise RuntimeError(f"compose {' '.join(args)}: {done.stderr[-1500:]}")
    return done.stdout


def up(*services, **env):
    compose("up", "-d", "--no-build", *services, **env)


def replace(service, **env):
    """Замінити один сервіс: SIGTERM старому контейнеру, запуск нового. Повертає секунди зупинки."""
    started = time.monotonic()
    compose("stop", service)
    stopped = time.monotonic() - started
    compose("up", "-d", "--no-build", "--no-deps", "--wait", service, **env)
    return round(stopped, 1)


def migrate(to):
    return compose("run", "--rm", "--no-deps", "web-migrate", "sh", "/migrate/migrate.sh", "--to", to).split("\n")


def logs(service, event, since=None):
    args = ["logs", "--no-log-prefix", *(["--since", since] if since else []), service]
    lines = [line for line in compose(*args).splitlines() if line.startswith("{")]
    return [row for row in map(json.loads, lines) if row.get("event") == event]


def wait_for(check, what, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if result := check():
                return result
        except (httpx.HTTPError, psycopg.Error):
            pass
        time.sleep(0.2)
    raise TimeoutError(what)


def db(sql, *params):
    with psycopg.connect(DATABASE, row_factory=dict_row, autocommit=True) as conn:
        cursor = conn.execute(sql, params)
        return cursor.fetchall() if cursor.description else cursor.rowcount


def flag(value):
    compose("exec", "-T", "flags", "python", "-m", "web.backend.flags_server", "set", "program_power", value)


def start_stand(image, migrations):
    """База з потрібними міграціями, Kafka, обробники й два екземпляри вказаної версії."""
    ENV.update(LAB6_APP_A=image, LAB6_APP_B=image, LAB6_WORKERS=image, WEB_MIGRATE_TO=migrations)
    up("nginx", "flags", "simulator", *WORKERS)
    wait_for(lambda: httpx.get(BASE + "/health", timeout=2).status_code == 200, "nginx")
    seed()


def open_zone():
    """Часовий пояс, де зараз можна прати (після 23:00 запуск заборонено)."""
    return next(z for z in ("UTC", "Asia/Tokyo", "America/New_York", "Pacific/Honolulu")
                if 8 <= datetime.now(ZoneInfo(z)).hour <= 18)


def seed():
    """Користувачі Load 1..20 і 12 поверхів по 5 машин для навантаження."""
    if db("SELECT 1 FROM users WHERE name = 'Load 1'"):
        return
    db("""INSERT INTO users (name, role, password_hash)
          SELECT 'Load ' || n, 'user', crypt(%s, gen_salt('bf', 4)) FROM generate_series(1, %s) n""", PASSWORD, USERS)
    for _ in range(12):
        db("""WITH f AS (INSERT INTO floor (limit_w, timezone) VALUES (10000, %s) RETURNING id)
              INSERT INTO machine (floor_id, kind, power_w) SELECT f.id, 'washer', 2000 FROM f, generate_series(1, 5)""",
           open_zone())


def machines():
    return [row["id"] for row in db("""SELECT id FROM machine WHERE floor_id IN
        (SELECT floor_id FROM machine GROUP BY floor_id HAVING count(*) = 5) ORDER BY id""")]


def free_machine():
    """Нова машина на власному поверсі: потужність поверху залежить лише від її циклу."""
    return db("""WITH f AS (INSERT INTO floor (limit_w, timezone) VALUES (10000, %s) RETURNING id)
                 INSERT INTO machine (floor_id, kind, power_w) SELECT id, 'washer', 2000 FROM f RETURNING id""",
              open_zone())[0]["id"]


def login(n=1, base=BASE):
    reply = httpx.post(base + "/v1/auth/login", json={"name": f"Load {n}", "password": PASSWORD}, timeout=10)
    reply.raise_for_status()
    return {"Authorization": f"Bearer {reply.json()['access_token']}"}


def book(auth, machine, base=BASE, **body):
    return httpx.post(base + "/v1/cycles", json={"machine_id": str(machine), **body}, timeout=15,
                      headers={**auth, "Idempotency-Key": str(uuid4())})


def start(auth, cycle):
    reply = httpx.post(f"{BASE}/v1/cycles/{cycle}/starts", timeout=15, headers={**auth, "Idempotency-Key": str(uuid4())})
    reply.raise_for_status()
    return reply.json()["id"]


def finished(operation):
    return db("SELECT state FROM operation WHERE id = %s AND state IN ('succeeded', 'failed')", operation)


def used_w(machine):
    return db("SELECT f.used_w FROM floor f JOIN machine m ON m.floor_id = f.id WHERE m.id = %s", machine)[0]["used_w"]


def power_mismatch():
    """Поверхи, де used_w не дорівнює сумі потужностей активних запусків."""
    return db("""SELECT f.id, f.used_w, coalesce(sum(coalesce((to_jsonb(c)->>'program_power_w')::int, m.power_w)), 0) AS expected
                 FROM floor f LEFT JOIN machine m ON m.floor_id = f.id
                 LEFT JOIN cycle c ON c.machine_id = m.id AND (c.status = 'running' OR c.start_pending)
                 GROUP BY f.id, f.used_w
                 HAVING f.used_w <> coalesce(sum(coalesce((to_jsonb(c)->>'program_power_w')::int, m.power_w))
                                             FILTER (WHERE c.id IS NOT NULL), 0)""")


def save(name, result):
    RESULTS.mkdir(parents=True, exist_ok=True)
    result = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **result}
    (RESULTS / f"{name}.json").write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str) + "\n",
                                          encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))


def check(checks, name, ok):
    checks[name] = bool(ok)
    print(("PASS " if ok else "FAIL ") + name, flush=True)


# ---------- навантаження ----------

# Відмови за правилами пральні: система працює, тому технічними помилками вони не є.
DOMAIN = {"machine_busy", "floor_power_limit"}


class Load:
    """Запити клієнта ПОПЕРЕДНЬОЇ версії (завжди з program) у кілька потоків.

    Кожен HTTP-запит рахується один раз, повторів немає: клієнт О2.4 приховав би частину помилок.
    Технічна помилка - розрив, тайм-аут, 5xx, 429 або будь-який неочікуваний 4xx.
    """

    def __init__(self, threads=12, pause_s=0.15):
        self.stop, self.lock = threading.Event(), threading.Lock()
        self.rows, self.operations = [], []
        self.machines, self.pause_s = machines(), pause_s
        self.tokens = [login(n + 1) for n in range(threads)]
        self.threads = [threading.Thread(target=self.worker, args=(n,)) for n in range(threads)]
        self.phase = "before"

    def __enter__(self):
        self.started = time.monotonic()
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        for thread in self.threads:
            thread.join()
        self.seconds = time.monotonic() - self.started

    def call(self, client, method, path, allowed=(200,), **kwargs):
        phase, reply, error = self.phase, None, None
        began = time.monotonic()
        try:
            reply = client.request(method, path, **kwargs)
            if reply.status_code not in allowed:
                code = reply.json().get("code") if "json" in reply.headers.get("content-type", "") else None
                kind = "domain" if reply.status_code == 409 and code in DOMAIN else "error"
                error = (kind, f"{reply.status_code} {code}")
        except httpx.HTTPError as exc:
            error = ("error", type(exc).__name__)
        with self.lock:
            self.rows.append({"phase": phase, "kind": error[0] if error else "ok", "what": error and error[1],
                              "at_s": round(began - self.started, 1), "ms": (time.monotonic() - began) * 1000,
                              "instance": reply.headers.get("x-instance") if reply is not None else None,
                              "request": f"{method} {path.split('/')[2]}"})
        return reply if error is None else None

    def worker(self, n):
        rng, step = random.Random(n), 0
        with httpx.Client(base_url=BASE, headers=self.tokens[n], timeout=15) as client:
            while not self.stop.is_set():
                step += 1
                self.call(client, "GET", "/v1/machines")
                self.call(client, "GET", "/v1/cycles?limit=5")
                held = self.call(client, "POST", "/v1/cycles", (201,), headers={"Idempotency-Key": str(uuid4())},
                                 json={"machine_id": str(rng.choice(self.machines)), "program": "standard_wash"})
                if held is not None:
                    cycle = held.json()["id"]
                    self.call(client, "PATCH", f"/v1/cycles/{cycle}", json={"program": "quick_wash"},
                              headers={"If-Match": held.headers["etag"]})
                    # Перші чотири потоки час від часу запускають цикл: з'являються події й сповіщення.
                    if n < 4 and step % 25 == 5:
                        reply = self.call(client, "POST", f"/v1/cycles/{cycle}/starts", (202,),
                                          headers={"Idempotency-Key": str(uuid4())})
                        if reply is not None:
                            self.operations.append(reply.json()["id"])
                    else:
                        self.call(client, "POST", f"/v1/cycles/{cycle}/cancel")
                self.stop.wait(self.pause_s * rng.uniform(0.5, 1.5))

    def summary(self):
        times = sorted(row["ms"] for row in self.rows)
        errors = [row for row in self.rows if row["kind"] == "error"]
        return {
            "seconds": round(self.seconds, 1), "requests": len(self.rows), "technical_errors": len(errors),
            "error_percent": round(100 * len(errors) / len(self.rows), 3),
            "errors": dict(Counter(f"{row['phase']}: {row['request']} {row['what']}" for row in errors)),
            "domain_refusals": dict(Counter(row["what"] for row in self.rows if row["kind"] == "domain")),
            "by_phase": {phase: {"requests": sum(r["phase"] == phase for r in self.rows),
                                 "errors": sum(r["phase"] == phase for r in errors)}
                         for phase in dict.fromkeys(r["phase"] for r in self.rows)},
            "p50_ms": round(times[len(times) // 2], 1), "p95_ms": round(times[int(len(times) * 0.95)], 1),
            "max_ms": round(times[-1], 1),
        }


class Listeners:
    """WebSocket-клієнти О5.3 (по одному на користувача): квиток, підписка, після розриву -
    випадкова пауза, нове підключення й дочитування історії від останньої позиції."""

    def __init__(self, count):
        self.tokens = {n + 1: login(n + 1) for n in range(count)}
        self.positions = {n: [] for n in self.tokens}  # застосовані позиції в порядку застосування
        self.closes, self.gaps, self.online, self.stop = [], [], set(), False
        self.thread = threading.Thread(target=lambda: asyncio.run(self.main()))

    def __enter__(self):
        self.thread.start()
        wait_for(lambda: len(self.online) == len(self.tokens), "WebSocket-підключення")
        return self

    def __exit__(self, *_):
        self.stop = True
        self.thread.join()

    async def main(self):
        async with httpx.AsyncClient(base_url=BASE, timeout=15) as http:
            await asyncio.gather(*(self.listen(http, n) for n in self.tokens))

    async def catch_up(self, http, n):
        while True:
            seen = self.positions[n]
            reply = await http.get("/v1/me/notifications", headers=self.tokens[n],
                                   params={"after": seen[-1] if seen else 0, "limit": 100})
            reply.raise_for_status()
            items = reply.json()["items"]
            seen.extend(item["position"] for item in items)
            if len(items) < 100:
                return

    async def listen(self, http, n):
        lost_at = None
        while not self.stop:
            try:
                ticket = (await http.post("/v1/ws-tickets", headers=self.tokens[n])).raise_for_status().json()["ticket"]
                async with websockets.connect(f"{BASE.replace('http', 'ws')}/v1/ws?ticket={ticket}",
                                              origin=ORIGIN) as ws:
                    await ws.recv()  # connected
                    await self.catch_up(http, n)
                    self.online.add(n)
                    if lost_at:
                        self.gaps.append(time.monotonic() - lost_at)
                        lost_at = None
                    while not self.stop:
                        try:
                            message = json.loads(await asyncio.wait_for(ws.recv(), 0.5))
                        except TimeoutError:
                            continue
                        seen = self.positions[n]
                        last = seen[-1] if seen else 0
                        if message.get("type") == "notification" and message["position"] > last:
                            if message["position"] == last + 1:
                                seen.append(message["position"])
                            else:
                                await self.catch_up(http, n)
            except websockets.ConnectionClosed as exc:
                self.closes.append({"code": exc.rcvd.code if exc.rcvd else 1006, "at": time.monotonic()})
            except (httpx.HTTPError, OSError, websockets.WebSocketException) as exc:
                self.closes.append({"code": type(exc).__name__, "at": time.monotonic()})
            self.online.discard(n)
            if not self.stop:
                lost_at = lost_at or time.monotonic()
                await asyncio.sleep(random.uniform(0.5, 2))

    def verify(self):
        """Порівняння із базою: усі позиції, по порядку, без пропусків і дублів."""
        rows = db("""SELECT u.name, coalesce(max(n.position), 0) AS head FROM users u
                     LEFT JOIN notification n ON n.user_id = u.id WHERE u.name LIKE 'Load %%' GROUP BY u.name""")
        heads = {int(row["name"].split()[1]): row["head"] for row in rows}
        return {n: heads[n] for n in self.positions if self.positions[n] != list(range(1, heads[n] + 1))}


# ---------- О6.1 + О6.4 ----------

def rolling():
    compose("--profile", "canary", "down", "-v", "--remove-orphans")
    start_stand(OLD, "015")
    checks, timeline = {}, []

    # Дані попередньої версії: 20 000 завершених циклів, які доведеться дозаповнити.
    db("""INSERT INTO cycle (user_id, machine_id, program, duration_min, status, price_kopecks, created_at, expires_at)
          SELECT u.id, %s, 'standard_wash', 60, 'done', 5000, now() - interval '1 day' - n * interval '1 minute', now() - interval '1 day' - n * interval '1 minute' + interval '10 minutes'
          FROM generate_series(1, 20000) n, (SELECT id FROM users WHERE name = 'Load 20') u""", machines()[0])

    def step(name, action):
        load.phase = name
        began = time.monotonic()
        value = action()
        timeline.append({"step": name, "at_s": round(began - load.started, 1),
                         "took_s": round(time.monotonic() - began, 1), "result": value})
        print(f"  {name}: {timeline[-1]['took_s']} с", flush=True)
        load.phase = "between"
        time.sleep(3)
        return value

    with Listeners(8) as listeners, Load() as load:
        time.sleep(5)
        step("1 expand 016-017", lambda: [line for line in migrate("017") if line.startswith("applied")])
        # Обробник розуміє події обох версій, тому оновлюється раніше за тих, хто їх створює.
        step("2 workers", lambda: [compose("up", "-d", "--no-build", "--no-deps", *WORKERS, LAB6_WORKERS=NEW)] and NEW)
        step("3 app-a -> N+1", lambda: {"stop_s": replace("app-a", LAB6_APP_A=NEW)})
        step("4 app-b -> N+1", lambda: {"stop_s": replace("app-b", LAB6_APP_B=NEW)})
        # Повторна заміна вже нової версії: саме тут працює коректне завершення О6.3.
        step("5 app-a restart N+1", lambda: {"stop_s": replace("app-a")})
        filled = step("6 backfill", lambda: json.loads(compose(
            "exec", "-T", "app-b", "python", "-m", "web.backend.backfill", check=False).splitlines()[-1]))
        load.phase = "after"
        time.sleep(4)
        load.stop.set()
        wait_for(lambda: not db("SELECT 1 FROM operation WHERE state IN ('pending', 'running')"), "операції", 90)
        wait_for(lambda: not listeners.verify(), "сповіщення", 30)

    result = load.summary()
    check(checks, "технічних помилок не більше 0,5 %", result["error_percent"] <= 0.5)
    check(checks, "усі сповіщення отримано по порядку, без пропусків і дублів", not listeners.verify())
    check(checks, "кожна операція завершилась успішно", all(
        row["state"] == "succeeded" for row in db("SELECT state FROM operation")))
    effects = Counter(row["operation_id"] for row in httpx.get(SIMULATOR + "/effects", timeout=10).json()["items"])
    check(checks, "по одному зовнішньому ефекту на операцію",
          set(effects) == set(load.operations) and set(effects.values()) <= {1})
    check(checks, "після дозаповнення немає порожніх рядків", filled["missing"] == 0)
    check(checks, "used_w поверхів збігається з активними циклами", not power_mismatch())
    gaps = sorted(listeners.gaps)
    save("rolling", {
        "old": f"{OLD} ({OLD_COMMIT})", "new": NEW, "load": result, "timeline": timeline,
        "operations": len(load.operations),
        "notifications": {"clients": 8, "received": sum(map(len, listeners.positions.values())),
                          "closes": dict(Counter(str(row["code"]) for row in listeners.closes)),
                          "reconnect_max_s": round(gaps[-1], 1) if gaps else None},
        "checks": checks,
    })
    return checks


def rollback():
    compose("--profile", "canary", "down", "-v", "--remove-orphans")
    start_stand(NEW, "017")
    checks, notes = {}, {}
    auth = login()
    both = {"LAB6_APP_A": OLD, "LAB6_APP_B": OLD, "LAB6_WORKERS": OLD}

    def switch(**env):
        # Обробники N не реагують на SIGTERM; 12 с вистачає на один зовнішній виклик (до 8 с).
        if env.get("LAB6_WORKERS", ENV["LAB6_WORKERS"]) != ENV["LAB6_WORKERS"]:
            compose("stop", "-t", "12", *WORKERS)
        compose("up", "-d", "--no-build", "--no-deps", "--wait", "app-a", "app-b", *WORKERS, **env)

    # До ввімкнення прапорця: попередня версія повертається, база лишається розширеною.
    created = book(auth, free_machine()).json()
    check(checks, "N+1: запит без program дає попередні параметри",
          (created["program"], created["duration_min"], created["power_w"]) == ("standard_wash", 60, 2000))
    check(checks, "N+1, прапорець вимкнено: eco_wash - 422", book(auth, free_machine(), program="eco_wash").status_code == 422)
    switch(**both)
    listed = httpx.get(BASE + "/v1/cycles?limit=5", headers=auth, timeout=10)
    check(checks, "N після повернення читає цикл, створений N+1", created["id"] in [c["id"] for c in listed.json()["items"]])
    old_machine = free_machine()
    old_cycle = book(auth, old_machine, program="standard_wash")
    check(checks, "N після повернення бронює", old_cycle.status_code == 201)
    operation = start(auth, old_cycle.json()["id"])
    wait_for(lambda: finished(operation), "операція попередньої версії")
    check(checks, "N після повернення запускає цикл", finished(operation)[0]["state"] == "succeeded")
    notes["порожніх рядків після повернення N"] = db("SELECT count(*) AS n FROM cycle WHERE program_power_w IS NULL")[0]["n"]
    check(checks, "N створила рядки без program_power_w", notes["порожніх рядків після повернення N"] > 0)

    # Знову N+1. Скорочення передчасне: міграція мусить відмовити й нічого не змінити.
    switch(LAB6_APP_A=NEW, LAB6_APP_B=NEW, LAB6_WORKERS=NEW)
    try:
        migrate("018")
        refused = False
    except RuntimeError as exc:
        refused = "cycle_program_power_present" in str(exc)
    check(checks, "018 до другого дозаповнення відхилено й відкочено", refused and
          not db("SELECT 1 FROM schema_migrations WHERE version = '018'"))
    compose("exec", "-T", "app-a", "python", "-m", "web.backend.backfill")
    check(checks, "друге дозаповнення: порожніх рядків 0",
          db("SELECT count(*) AS n FROM cycle WHERE program_power_w IS NULL")[0]["n"] == 0)

    # Обробник N читає подію версії 2 (schema_version він не знає й пропускає).
    switch(LAB6_WORKERS=OLD)
    operation = start(auth, book(auth, free_machine()).json()["id"])
    wait_for(lambda: finished(operation), "обробник N, подія N+1")
    check(checks, "обробник N обробляє подію N+1, поки прапорець вимкнено", finished(operation)[0]["state"] == "succeeded")
    switch(LAB6_WORKERS=NEW)

    # Прапорець увімкнено: нова поведінка й облік потужності за програмою.
    flag("on")
    wait_for(lambda: len(httpx.get(APP_A + "/v1/programs", headers=auth, timeout=5).json()["items"]) == 7, "прапорець")
    time.sleep(1.5)
    machine = free_machine()
    eco = book(auth, machine, program="eco_wash")
    check(checks, "прапорець увімкнено: eco_wash 1200 Вт", eco.status_code == 201 and eco.json()["power_w"] == 1200)
    operation = start(auth, eco.json()["id"])
    wait_for(lambda: finished(operation), "запуск eco_wash")
    check(checks, "поверх резервує 1200 Вт", used_w(machine) == 1200)

    # Межа. Вимкнення прапорця не стирає вже створених циклів нової програми.
    flag("off")
    time.sleep(3)
    check(checks, "прапорець вимкнено: нового eco_wash не створити",
          book(auth, free_machine(), program="eco_wash").status_code == 422)
    active = db("SELECT status FROM cycle WHERE id = %s", int(eco.json()["id"]))[0]["status"]
    check(checks, "вимкнений прапорець не прибирає активний eco_wash", active == "running")
    # Що зробила б N: її код звільняє потужність машини (2000), а зарезервовано 1200.
    switch(LAB6_WORKERS=OLD)
    db("UPDATE cycle SET started_at = now() - interval '2 hours' WHERE id = %s", int(eco.json()["id"]))
    time.sleep(6)
    row = db("SELECT status FROM cycle WHERE id = %s", int(eco.json()["id"]))[0]
    notes["N завершує eco_wash"] = {"cycle": row["status"], "used_w": used_w(machine),
                                     "log": [r.get("error", "")[:160] for r in logs("cycle-consumer", "completion.error")[-1:]]}
    check(checks, "N не може правильно завершити eco_wash (межа повернення)",
          row["status"] == "running" or used_w(machine) != 0)
    switch(LAB6_WORKERS=NEW)
    wait_for(lambda: db("SELECT 1 FROM cycle WHERE id = %s AND status = 'done'", int(eco.json()["id"])), "завершення N+1", 30)
    check(checks, "N+1 завершує eco_wash і звільняє рівно 1200 Вт", used_w(machine) == 0)

    # Скорочення й остаточна межа.
    notes["018"] = [line for line in migrate("018") if line.startswith("applied")]
    check(checks, "018 застосовано", notes["018"])
    check(checks, "N+1 після 018 бронює", book(auth, free_machine()).status_code == 201)
    switch(LAB6_APP_A=OLD)
    # Причину N приховує: порушення NOT NULL вона видає за 409 machine_busy, хоча машина вільна.
    machine = free_machine()
    refused_old = book(login(), machine, base=APP_A, program="standard_wash")
    notes["N після 018, POST /v1/cycles на вільну машину"] = f"{refused_old.status_code} {refused_old.json().get('code')}"
    check(checks, "N після 018 не може бронювати", refused_old.status_code != 201 and
          not db("SELECT 1 FROM cycle WHERE machine_id = %s", machine))
    switch(LAB6_APP_A=NEW)
    check(checks, "used_w поверхів збігається з активними циклами", not power_mismatch())
    save("rollback", {"checks": checks, "notes": notes})
    return checks


# ---------- О6.3 ----------

def drain():
    start_stand(NEW, ENV.get("WEB_MIGRATE_TO", "017"))
    checks, probes = {}, []
    auth = login()
    machine = free_machine()

    # Повільний запит: рядок машини заблоковано, тому бронювання чекає всередині сервера.
    slow = {}

    def slow_booking():
        with psycopg.connect(DATABASE) as conn:
            conn.execute("SELECT 1 FROM machine WHERE id = %s FOR UPDATE", (machine,))
            thread = threading.Thread(target=lambda: slow.update(reply=book(auth, machine, base=APP_A),
                                                                 at=time.monotonic() - signal_at))
            thread.start()
            time.sleep(2.4)
        thread.join()

    def probe(path):
        try:
            return httpx.get(APP_A + path, timeout=2).status_code
        except httpx.HTTPError:
            return "немає з'єднання"

    with Listeners(12) as listeners:
        since = datetime.now(timezone.utc).isoformat()
        signal_at = time.monotonic()
        stopper = threading.Thread(target=lambda: compose("stop", "app-a"))
        stopper.start()
        booking = threading.Timer(3.8, slow_booking)
        booking.start()
        while time.monotonic() - signal_at < 8:
            probes.append({"at_s": round(time.monotonic() - signal_at, 1), "ready": probe("/ready"), "health": probe("/health")})
            time.sleep(0.4)
        booking.join()
        stopper.join()
        stop_s = time.monotonic() - signal_at
        wait_for(lambda: len(listeners.online) == 12, "повторне підключення")
        closes = [row for row in listeners.closes]
    events = {name: logs("app-a", name, since) for name in
              ("shutdown.draining", "shutdown.listener_closed", "shutdown.done", "ws.closed_for_restart")}
    container = compose("ps", "-a", "-q", "app-a").strip()
    exit_code = subprocess.check_output(["docker", "inspect", "-f", "{{.State.ExitCode}}", container], text=True).strip()
    closed_at = sorted(row["at"] - signal_at for row in closes)

    check(checks, "/ready відповідає 503, поки /health ще 200", any(p["ready"] == 503 and p["health"] == 200 for p in probes))
    check(checks, "після закриття сокета нових з'єднань немає", probes[-1]["ready"] == "немає з'єднання")
    check(checks, "розпочатий запит завершився 201 уже після закриття сокета",
          slow.get("reply") is not None and slow["reply"].status_code == 201 and events["shutdown.listener_closed"][0]["inflight"] >= 1)
    check(checks, "WebSocket закрито лише кодом 1012", closes and {row["code"] for row in closes} == {1012})
    check(checks, "WebSocket закриваються поступово", closed_at[-1] - closed_at[0] > 0.5)
    check(checks, "код виходу 0, без SIGKILL", exit_code == "0" and events["shutdown.done"])
    compose("up", "-d", "--no-build", "--no-deps", "--wait", "app-a")

    # Обробник: сигнал під час зовнішнього виклику (2-5 с).
    cycle = book(auth, free_machine()).json()["id"]
    operation = start(auth, cycle)
    wait_for(lambda: db("SELECT 1 FROM operation WHERE id = %s AND state = 'running'", operation), "початок оброблення")
    second = start(auth, book(auth, free_machine()).json()["id"])
    began = time.monotonic()
    compose("stop", "cycle-consumer")
    consumer_s = time.monotonic() - began
    states = [db("SELECT state FROM operation WHERE id = %s", op)[0]["state"] for op in (operation, second)]
    check(checks, "обробник завершив розпочату операцію до виходу", states[0] == "succeeded")
    check(checks, "нову операцію після сигналу не взято", states[1] == "pending")
    lag = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
                  "--describe", "--group", "laundry-cycle-start-handler")
    compose("up", "-d", "--no-build", "--no-deps", "cycle-consumer")
    wait_for(lambda: finished(second), "операція після перезапуску", 90)
    effects = httpx.get(SIMULATOR + "/effects", timeout=10).text
    check(checks, "по одному зовнішньому ефекту на операцію", effects.count(operation) == 1 and effects.count(second) == 1)
    check(checks, "по одному сповіщенню на операцію", all(
        db("SELECT count(*) AS n FROM notification WHERE operation_id = %s AND event_type = 'cycle.started'", op)[0]["n"] == 1
        for op in (operation, second)))
    save("drain", {
        "server": {"stop_s": round(stop_s, 1), "exit_code": exit_code, "probes": probes,
                   "slow_request": {"status": slow["reply"].status_code, "finished_at_s": round(slow["at"], 1)},
                   "inflight_when_listener_closed": events["shutdown.listener_closed"][0]["inflight"]},
        "websocket": {"clients": 12, "closed": len(closes), "codes": dict(Counter(str(r["code"]) for r in closes)),
                      "closed_at_s": [round(at, 2) for at in closed_at], "reconnect_max_s": round(max(listeners.gaps), 1)},
        "consumer": {"stop_s": round(consumer_s, 1), "states_after_stop": states,
                     "group_after_stop": [line for line in lag.splitlines() if "domain-events" in line]},
        "checks": checks,
    })
    return checks


# ---------- Д6.3 ----------

def flags():
    start_stand(NEW, ENV.get("WEB_MIGRATE_TO", "017"))
    checks, delays = {}, {}
    auth = login()

    def count():
        return len(httpx.get(BASE + "/v1/programs", headers=auth, timeout=5).json()["items"])

    def both(value):
        return all(count() == value for _ in range(6))

    started = {name: compose("ps", "-q", name).strip() for name in ("app-a", "app-b")}
    flag("off")
    wait_for(lambda: both(4), "початковий стан")
    for value, expected in (("on", 7), ("off", 4), ("on", 7)):
        flag(value)
        began = time.monotonic()
        wait_for(lambda: both(expected), value)
        delays[value] = round(time.monotonic() - began, 1)
    check(checks, "зміна діє на обох екземплярах без перезапуску",
          started == {name: compose("ps", "-q", name).strip() for name in started})
    compose("stop", "flags")
    time.sleep(3)
    check(checks, "сервіс зупинено: діє останнє значення (увімкнено)", both(7))
    check(checks, "сервіс зупинено: бронювання працює", book(auth, free_machine(), program="eco_wash").status_code == 201)
    compose("restart", "app-a")
    wait_for(lambda: httpx.get(APP_A + "/ready", timeout=2).status_code == 200, "app-a")
    time.sleep(2)
    fresh = len(httpx.get(APP_A + "/v1/programs", headers=auth, timeout=5).json()["items"])
    check(checks, "новий процес без сервісу: прапорець вимкнено (безпечне значення)", fresh == 4)
    up("flags")
    wait_for(lambda: both(7), "відновлення")
    check(checks, "сервіс повернувся: значення збереглося на томі", True)
    flag("off")
    save("flags", {"visible_on_both_after_s": delays, "checks": checks})
    return checks


# ---------- Д6.2 ----------

def route(name):
    compose("exec", "-T", "nginx", "sh", "-c", f"cp /routing/{name}.conf /etc/nginx/routing.conf && nginx -t -q && nginx -s reload")


def canary():
    start_stand(NEW, ENV.get("WEB_MIGRATE_TO", "017"))
    checks, result = {}, {}

    def trial(name, seconds=12, **env):
        """Порівняння канарки з основними екземплярами; рішення - за часткою помилок."""
        compose("--profile", "canary", "up", "-d", "--no-build", "--no-deps", "--force-recreate", "--wait", "app-canary", **env)
        wait_for(lambda: '"ready"' in compose("exec", "-T", "app-canary", "python", "-c",
                 "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8000/ready').read().decode())", check=False), "канарка")
        # 60 сесій: за малої кількості токенів у 10 % може не потрапити жоден.
        tokens = [login(n % USERS + 1) for n in range(60)]
        groups, broken = {"canary": Counter(), "stable": Counter()}, Counter()
        lock, stop = threading.Lock(), threading.Event()

        def worker(mine):
            with httpx.Client(base_url=BASE, timeout=15) as client:
                while not stop.is_set():
                    for token in mine:
                        try:
                            reply = client.get("/v1/cycles?limit=50", headers=token)
                        except httpx.HTTPError as exc:  # розрив: екземпляр невідомий
                            with lock:
                                broken[type(exc).__name__] += 1
                            continue
                        group = "canary" if reply.headers.get("x-instance") == "app-canary" else "stable"
                        with lock:
                            groups[group]["errors" if reply.status_code >= 500 else "ok"] += 1

        threads = [threading.Thread(target=worker, args=(tokens[n::6],)) for n in range(6)]
        route("canary")
        began = time.monotonic()
        for thread in threads:
            thread.start()
        decision = "promote"
        while time.monotonic() - began < seconds:
            time.sleep(0.5)
            with lock:
                seen, errors = groups["canary"].total(), groups["canary"]["errors"]
            if seen >= 50 and errors / seen > 0.01:  # умова зупинки
                decision = "stop"
                break
        route("stable")
        decided_s = time.monotonic() - began
        time.sleep(1)
        with lock:
            before = groups["canary"].total()
        time.sleep(2)
        after = groups["canary"].total()
        stop.set()
        for thread in threads:
            thread.join()
        total = groups["canary"].total() + groups["stable"].total()
        result[name] = {"decision": decision, "decided_s": round(decided_s, 1), "requests": total,
                        "broken_connections": dict(broken),
                        "canary": dict(groups["canary"]), "stable": dict(groups["stable"]),
                        "canary_percent": round(100 * groups["canary"].total() / total, 1),
                        "canary_requests_after_stop": after - before}
        return result[name]

    good = trial("good", LAB6_CANARY_STATEMENT_MS="3000")
    check(checks, "справна канарка: трафік іде на обидві версії, помилок немає",
          good["decision"] == "promote" and good["canary"].get("ok", 0) > 0 and not good["canary"].get("errors"))
    # Дефект, якого не бачать /health і /ready: тайм-аут інструкції 1 мс, а запит списку в неї не вкладається.
    bad = trial("bad", LAB6_CANARY_STATEMENT_MS="1")
    check(checks, "зіпсовану канарку зупинено автоматично", bad["decision"] == "stop")
    check(checks, "після зупинки канарка не отримує запитів", bad["canary_requests_after_stop"] == 0)
    check(checks, "основні екземпляри не постраждали", not bad["stable"].get("errors"))
    check(checks, "перемикання маршруту не розриває запитів",
          not good["broken_connections"] and not bad["broken_connections"])
    compose("--profile", "canary", "rm", "-sf", "app-canary")
    save("canary", {**result, "rule": "після 50 запитів канарки: помилок понад 1 % - stop", "checks": checks})
    return checks


# ---------- О6.2 ----------

def capture():
    """Справжні запити клієнта, відповіді сервера й повідомлення Kafka попередньої версії.
    web/tests/test_compat.py повторює їх на новій. Токени й паролі у файл не потрапляють."""
    compose("--profile", "canary", "down", "-v", "--remove-orphans")
    start_stand(OLD, "015")
    auth, saved, ids = login(), [], {}
    ids["machine"] = str(free_machine())

    def call(name, method, path, status, body=None, **headers):
        real = path
        for key, value in ids.items():
            real = real.replace("{%s}" % key, value)
        real_body = {**body, "machine_id": ids["machine"]} if body and "machine_id" in body else body
        reply = httpx.request(method, BASE + real, json=real_body, timeout=15,
                              headers={**auth, **{k.replace("_", "-"): v.format(**ids) for k, v in headers.items()}})
        assert reply.status_code == status, (name, reply.status_code, reply.text)
        saved.append({"name": name, "method": method, "path": path, "headers": headers, "body": body,
                      "response": {"status": status, "headers": sorted(
                          h for h in ("location", "etag", "retry-after", "idempotent-replayed") if h in reply.headers),
                          "body": reply.json()}})
        return reply

    key = {"Idempotency_Key": "compat-booking-1"}
    wash = {"machine_id": "{machine}", "program": "standard_wash"}
    call("me", "GET", "/v1/me", 200)
    call("machines", "GET", "/v1/machines", 200)
    held = call("book", "POST", "/v1/cycles", 201, wash, **key)
    ids.update(cycle=held.json()["id"], etag=held.headers["etag"])
    call("book again, same key", "POST", "/v1/cycles", 201, wash, **key)
    call("same key, other body", "POST", "/v1/cycles", 422, {**wash, "program": "quick_wash"}, **key)
    call("machine busy", "POST", "/v1/cycles", 409, wash, Idempotency_Key="compat-booking-2")
    call("no key", "POST", "/v1/cycles", 400, wash)
    call("unknown program", "POST", "/v1/cycles", 422, {**wash, "program": "turbo_wash"}, Idempotency_Key="compat-booking-3")
    call("one cycle", "GET", "/v1/cycles/{cycle}", 200)
    call("my cycles", "GET", "/v1/cycles?limit=2", 200)
    call("change without version", "PATCH", "/v1/cycles/{cycle}", 428, {"program": "quick_wash"})
    ids["etag"] = call("change", "PATCH", "/v1/cycles/{cycle}", 200, {"program": "quick_wash"}, If_Match="{etag}").headers["etag"]
    call("change, stale version", "PATCH", "/v1/cycles/{cycle}", 412, {"program": "standard_wash"}, If_Match='"1"')
    ids["operation"] = call("start", "POST", "/v1/cycles/{cycle}/starts", 202, Idempotency_Key="compat-start-1").json()["id"]
    wait_for(lambda: finished(ids["operation"]), "операція")
    call("operation", "GET", "/v1/operations/{operation}", 200)
    call("cancel running", "POST", "/v1/cycles/{cycle}/cancel", 409)
    call("notifications head", "GET", "/v1/me/notifications/head", 200)
    call("notifications", "GET", "/v1/me/notifications?after=0&limit=10", 200)
    ids["machine"] = str(free_machine())
    ids["cycle"] = call("book another", "POST", "/v1/cycles", 201, {**wash, "program": "quick_wash"},
                        Idempotency_Key="compat-booking-4").json()["id"]
    call("cancel", "POST", "/v1/cycles/{cycle}/cancel", 200)
    call("cancel again", "POST", "/v1/cycles/{cycle}/cancel", 200)
    call("logout", "POST", "/v1/auth/logout", 200)
    call("after logout", "GET", "/v1/me", 401)

    time.sleep(3)
    raw = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server",
                  "localhost:9092", "--topic", "domain-events", "--from-beginning", "--timeout-ms", "6000", check=False)
    events = {}
    for line in raw.splitlines():
        if line.startswith("{"):
            events.setdefault(json.loads(line)["type"], json.loads(line))
    folder = ROOT / "web" / "tests" / "fixtures" / "lab5"
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in (("requests", saved), ("events", list(events.values()))):
        text = json.dumps({"version": OLD_COMMIT, name: data}, ensure_ascii=False, indent=2)
        (folder / f"{name}.json").write_text(text + "\n", encoding="utf-8")
    print(f"запитів: {len(saved)}, подій: {sorted(events)}")


def images():
    archive = subprocess.run(["git", "archive", f"{OLD_COMMIT}:web"], cwd=ROOT, check=True, capture_output=True).stdout
    subprocess.run(["docker", "build", "-q", "-t", OLD, "-"], input=archive, check=True)
    subprocess.run(["docker", "build", "-q", "-t", NEW, "web"], cwd=ROOT, check=True)


def down():
    compose("--profile", "canary", "down", "-v", "--remove-orphans")


COMMANDS = {"rolling": rolling, "rollback": rollback, "drain": drain, "flags": flags, "canary": canary}


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    command = sys.argv[1] if len(sys.argv) == 2 else ""
    if command in ("images", "capture", "down"):
        return {"images": images, "capture": capture, "down": down}[command]()
    names = list(COMMANDS) if command == "all" else [command]
    if names[0] not in COMMANDS:
        raise SystemExit(__doc__)
    failed = []
    for name in names:
        print(f"== {name}", flush=True)
        failed += [f"{name}: {title}" for title, ok in COMMANDS[name]().items() if not ok]
    print("\nНЕ ПРОЙДЕНО:\n" + "\n".join(failed) if failed else "\nУсі перевірки пройдено")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
