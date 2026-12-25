"""ЛР2. Сценарії перевірки й досліди через nginx (обидва екземпляри app-a, app-b).

Стенд запущено з кореня: docker compose up -d --build. Одна команда - усі сценарії:

    python web/tools/lab2.py             # усе, крім Д2.2 і Д2.6 (вони перезапускають app-a/app-b)
    python web/tools/lab2.py --full      # усе, разом із Д2.2 і Д2.6 (~2 хв)
    python web/tools/lab2.py o21 o23     # вибрані сценарії

Лише стандартна бібліотека Python. Стан бази читається й скидається через
`docker compose exec web-postgres psql` (демодані 002_seed_data.sql: 10 машин поверху 1,
користувачі 1, 2 - студенти, 3 - комендант). Результати - web/results/lab2/<сценарій>.json.
Сценарії скидають бронювання демоданих: не запускайте їх на даних, які треба зберегти.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# 127.0.0.1, а не localhost: на Windows localhost спершу пробує IPv6 (~200 мс на запит).
BASE = os.getenv("WEB_BASE", "http://127.0.0.1:8080")
ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "web" / "results" / "lab2"
WASHERS = [1, 2, 3, 4, 5, 6]
DRYERS = [7, 8, 9, 10]


# ---------- HTTP і база ----------

# ЛР3: X-User-Id більше не діє, тож користувач входить із демопаролем (007_auth.sql).
LOGINS = {"1": ("Student 1", "Student123!"), "2": ("Student 2", "Student456!"), "3": ("Commandant", "Staff123!")}
_tokens = {}
_login_lock = threading.Lock()


def token(user):
    with _login_lock:
        if user not in _tokens:
            name, password = LOGINS[user]
            req = urllib.request.Request(BASE + "/v1/auth/login", method="POST",
                                         data=json.dumps({"name": name, "password": password}).encode(),
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=15) as reply:
                _tokens[user] = json.load(reply)["access_token"]
        return _tokens[user]


def call(method, path, user="1", body=None, headers=None, timeout=15):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method)
    if path != "/health":
        req.add_header("Authorization", f"Bearer {token(str(user))}")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    for name, value in (headers or {}).items():
        req.add_header(name, value)
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as reply:
            status, raw, hdrs = reply.status, reply.read(), reply.headers
    except urllib.error.HTTPError as err:
        status, raw, hdrs = err.code, err.read(), err.headers
    except (urllib.error.URLError, ConnectionError, TimeoutError) as err:
        return {"status": 0, "error": type(err).__name__, "ms": (time.perf_counter() - started) * 1000}
    try:
        payload = json.loads(raw) if raw else None
    except ValueError:
        payload = raw.decode(errors="replace")[:200]
    return {"status": status, "body": payload, "ms": (time.perf_counter() - started) * 1000,
            "instance": hdrs.get("X-Instance"), "retry_after": hdrs.get("Retry-After"),
            "replayed": hdrs.get("Idempotent-Replayed"), "etag": hdrs.get("ETag"),
            "location": hdrs.get("Location")}


def book(machine_id, user="1", key=None, program=None):
    program = program or ("standard_wash" if int(machine_id) in WASHERS else "standard_dry")
    return call("POST", "/v1/cycles", user, {"machine_id": str(machine_id), "program": program},
                {"Idempotency-Key": key or str(uuid.uuid4())})


def compose(*args, check=True):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=check,
                          capture_output=True, text=True, encoding="utf-8")


def sql(query):
    out = compose("exec", "-T", "web-postgres", "psql", "-U", "app", "-d", "laundry_web",
                  "-At", "-F", "|", "-c", query).stdout.strip()
    return [line.split("|") for line in out.splitlines() if line]


def reset():
    """Початковий стан демоданих: жодного активного циклу, усі машини вільні, лічильники порожні."""
    sql("UPDATE cycle SET status = 'cancelled', version = version + 1 WHERE status IN ('held', 'running');"
        "UPDATE machine SET status = 'available' WHERE status <> 'out_of_service';"
        "UPDATE floor SET used_w = 0;"
        "DELETE FROM rate_limit_window;")


def wait_healthy(timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        seen = {call("GET", "/health").get("instance") for _ in range(6)}
        if {"app-a", "app-b"} <= seen:
            return
        time.sleep(1)
    raise SystemExit("app-a і app-b не відповідають через nginx")


def restart_apps(**env):
    """Перезапуск app-a, app-b з іншими параметрами (порівняльні режими Д2.2, Д2.6)."""
    full_env = {**os.environ, **{k: str(v) for k, v in env.items()}}
    subprocess.run(["docker", "compose", "up", "-d", "--no-deps", "app-a", "app-b"],
                   cwd=ROOT, env=full_env, check=True, capture_output=True)
    time.sleep(2)
    wait_healthy()


def pct(values, q):
    values = sorted(values)
    return round(values[min(len(values) - 1, int(q * len(values)))], 1) if values else None


def save(name, result):
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / f"{name}.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    ok = result.get("ok")
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {result.get('summary', '')}")
    return ok


def active_per_machine():
    rows = sql("SELECT machine_id, count(*) FROM cycle WHERE status IN ('held', 'running') GROUP BY machine_id")
    return {int(m): int(c) for m, c in rows}


# ---------- О2.1. Одночасні бронювання через обидва екземпляри ----------

def concurrent_round(per_machine=5):
    """10 машин x per_machine одночасних запитів різних студентів із різними ключами."""
    reset()
    jobs = [(m, str(1 + i % 2)) for m in WASHERS + DRYERS for i in range(per_machine)]
    barrier = threading.Barrier(len(jobs))

    def one(job):
        barrier.wait()  # стартують одночасно
        return job[0], book(job[0], user=job[1])

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        replies = list(pool.map(one, jobs))
    elapsed = time.perf_counter() - started
    codes = Counter(r["status"] for _, r in replies)
    created = Counter(m for m, r in replies if r["status"] == 201)
    return {
        "requests": len(jobs), "codes": dict(codes),
        "instances": dict(Counter(r.get("instance") for _, r in replies)),
        "created_per_machine": dict(created), "active_per_machine_db": active_per_machine(),
        "reserved_machines_db": int(sql("SELECT count(*) FROM machine WHERE status = 'reserved'")[0][0]),
        "latency_ms": {"p50": pct([r["ms"] for _, r in replies], .5), "p95": pct([r["ms"] for _, r in replies], .95)},
        "throughput_rps": round(len(jobs) / elapsed, 1),
    }


def o21():
    r = concurrent_round()
    machines = len(WASHERS + DRYERS)
    ok = (r["codes"].get(201) == machines and r["codes"].get(409) == r["requests"] - machines
          and all(v == 1 for v in r["active_per_machine_db"].values())
          and len(r["active_per_machine_db"]) == machines and r["reserved_machines_db"] == machines
          and {"app-a", "app-b"} <= set(r["instances"]))
    r["ok"] = ok
    r["summary"] = (f"{r['requests']} запитів на {machines} машин: 201={r['codes'].get(201)}, "
                    f"409={r['codes'].get(409)}; у базі по 1 активному циклу на машину; екземпляри {r['instances']}")
    return save("o21-concurrent-booking", r)


# ---------- Д2.2. Порівняння двох способів ----------

def d22(rounds=3):
    result = {"rounds": rounds}
    for mode in ("lock", "conditional"):
        restart_apps(BOOKING_MODE=mode, RATE_LIMIT=0)
        runs = [concurrent_round() for _ in range(rounds)]
        result[mode] = {
            "correct": all(x["codes"].get(201) == 10 and x["codes"].get(409) == x["requests"] - 10
                           and max(x["active_per_machine_db"].values()) == 1 for x in runs),
            "p50_ms": round(statistics.median(x["latency_ms"]["p50"] for x in runs), 1),
            "p95_ms": round(statistics.median(x["latency_ms"]["p95"] for x in runs), 1),
            "throughput_rps": round(statistics.median(x["throughput_rps"] for x in runs), 1),
            "runs": runs,
        }
    restart_apps(BOOKING_MODE="lock", RATE_LIMIT=100)
    result["ok"] = result["lock"]["correct"] and result["conditional"]["correct"]
    result["summary"] = " | ".join(
        f"{m}: p50 {result[m]['p50_ms']} мс, p95 {result[m]['p95_ms']} мс, {result[m]['throughput_rps']} зап/с"
        for m in ("lock", "conditional"))
    return save("d22-two-ways", result)


# ---------- О2.2. Ключ ідемпотентності через nginx ----------

def o22():
    reset()
    key = str(uuid.uuid4())
    first = book(1, key=key)
    again = [book(1, key=key) for _ in range(4)]  # повтори йдуть на обидва екземпляри
    other_body = book(2, key=key)
    no_key = call("POST", "/v1/cycles", "1", {"machine_id": "3", "program": "standard_wash"})
    cycles_for_machine = int(sql("SELECT count(*) FROM cycle WHERE machine_id = 1 AND status = 'held'")[0][0])
    ok = (first["status"] == 201 and all(a["status"] == 201 and a["body"] == first["body"] and a["replayed"] == "true"
                                         for a in again)
          and other_body["status"] == 422 and no_key["status"] == 400 and cycles_for_machine == 1)
    return save("o22-idempotency", {
        "ok": ok, "first": first, "repeats": again, "same_key_other_body": other_body, "no_key": no_key,
        "repeat_instances": sorted({a["instance"] for a in again}), "held_cycles_machine_1": cycles_for_machine,
        "summary": f"повтор x4 -> той самий цикл {first['body'].get('id') if first['body'] else '?'} "
                   f"(екземпляри {sorted({a['instance'] for a in again})}); інше тіло -> {other_body['status']}; "
                   f"без ключа -> {no_key['status']}; циклів у базі: {cycles_for_machine}",
    })


# ---------- О2.3. Відмова після фіксації, до відповіді ----------

def o23():
    reset()
    key = str(uuid.uuid4())
    compose("exec", "-T", "app-a", "touch", "/faults/after_commit_before_response")
    lost = book(4, key=key)  # процес, що обробив запит, завершується до відповіді: nginx дає 502
    time.sleep(1)
    retries = []
    for _ in range(10):
        retry = book(4, key=key)
        retries.append(retry)
        if retry["status"] == 201:
            break
        time.sleep(1)
    count = int(sql(f"SELECT count(*) FROM cycle c JOIN idempotency_key k "
                    f"ON k.response_location = '/v1/cycles/' || c.id WHERE k.idem_key = '{key}'")[0][0])
    held = int(sql("SELECT count(*) FROM cycle WHERE machine_id = 4 AND status = 'held'")[0][0])
    logs = compose("logs", "--since", "2m", "app-a", "app-b").stdout
    hit = [line for line in logs.splitlines() if '"fault.hit"' in line]
    final = retries[-1]
    ok = lost["status"] in (0, 502) and final["status"] == 201 and final["replayed"] == "true" and held == 1 and hit
    return save("o23-lost-response", {
        "ok": bool(ok), "lost": lost, "retries": retries, "held_cycles_machine_4": held, "cycles_for_key": count,
        "fault_hit_log": hit[-1:] if hit else [], "retry_instance": final.get("instance"),
        "summary": f"перша спроба -> {lost['status'] or lost.get('error')}; повтор тим самим ключем через "
                   f"{final.get('instance')} -> {final['status']} (Idempotent-Replayed={final.get('replayed')}); "
                   f"циклів на машині 4: {held}; fault.hit у журналі: {bool(hit)}",
    })


# ---------- Д2.1. Ліміт частоти, спільний для екземплярів ----------

def d21(burst=130):
    wait_healthy()  # після О2.3 екземпляр щойно перезапустився
    reset()
    # Вікно фіксоване (10 с): починаємо на його початку, щоб сплеск не розділився між двома вікнами.
    time.sleep(10 - time.time() % 10 + 0.2)
    # Машина 999 не існує: запити нічого не змінюють, але кожен рахується лімітом.
    with ThreadPoolExecutor(max_workers=40) as pool:
        replies = list(pool.map(lambda _: book(999, user="3", program="standard_wash"), range(burst)))
    codes = Counter(r["status"] for r in replies)
    limited = [r for r in replies if r["status"] == 429]
    window = sql("SELECT hits FROM rate_limit_window WHERE user_id = 3 ORDER BY window_start DESC LIMIT 1")
    ok = bool(limited) and all(r["retry_after"] for r in limited)
    return save("d21-rate-limit", {
        "ok": ok, "burst": burst, "codes": dict(codes),
        "instances": dict(Counter(r.get("instance") for r in replies)),
        "retry_after_values": sorted({r["retry_after"] for r in limited}),
        "db_hits_last_window": int(window[0][0]) if window else None,
        "get_not_limited": call("GET", "/v1/cycles?limit=1", "3")["status"],
        "summary": f"{burst} змін користувача 3 через обидва екземпляри: {dict(codes)}; "
                   f"429 з Retry-After {sorted({r['retry_after'] for r in limited})}",
    })


# ---------- Д2.4. Умовна зміна ----------

def d24():
    reset()
    created = book(5)
    url = created["location"]
    got = call("GET", url)
    no_if = call("PATCH", url, body={"program": "quick_wash"})
    changed = call("PATCH", url, body={"program": "quick_wash"}, headers={"If-Match": got["etag"]})
    stale = call("PATCH", url, body={"program": "standard_wash"}, headers={"If-Match": got["etag"]})
    ok = (no_if["status"] == 428 and changed["status"] == 200 and stale["status"] == 412
          and changed["etag"] != got["etag"] and changed["body"]["duration_min"] == 30)
    return save("d24-if-match", {
        "ok": ok, "etag_before": got["etag"], "without_if_match": no_if["status"],
        "with_current_etag": {"status": changed["status"], "etag": changed["etag"], "program": changed["body"]["program"]},
        "with_stale_etag": {"status": stale["status"], "etag": stale["etag"]},
        "summary": f"без If-Match -> {no_if['status']}; If-Match {got['etag']} -> {changed['status']} "
                   f"(ETag {changed['etag']}); той самий застарілий -> {stale['status']}",
    })


# ---------- Д2.5. Повторне скасування ----------

def d25():
    reset()
    url = book(6, user="1")["location"]
    first = call("POST", f"{url}/cancel", "1")
    taken = book(6, user="2")  # машину забрав інший студент
    second = call("POST", f"{url}/cancel", "1")
    machine = sql("SELECT status FROM machine WHERE id = 6")[0][0]
    active = active_per_machine().get(6, 0)
    ok = (first["status"] == 200 and second["status"] == 200 and second["body"] == first["body"]
          and taken["status"] == 201 and machine == "reserved" and active == 1)
    return save("d25-repeat-cancel", {
        "ok": ok, "first_cancel": first["status"], "second_cancel": second["status"],
        "same_body": second["body"] == first["body"], "machine_6_after": machine, "active_cycles_machine_6": active,
        "summary": f"скасування -> {first['status']}, машину взяв інший -> {taken['status']}, повторне скасування -> "
                   f"{second['status']} без змін; машина 6 лишилась {machine}, активних циклів {active}",
    })


# ---------- Д2.6. Межі ресурсів ----------

def d26():
    """Пул по 1 з'єднанню на екземпляр, рядок машини 1 заблоковано на 6 с: перший запит кожного
    екземпляра чекає блокування й скасовується statement_timeout, решта не отримує з'єднання."""
    restart_apps(DB_POOL_SIZE=1, DB_POOL_TIMEOUT_S=1, DB_STATEMENT_TIMEOUT_MS=1500, RATE_LIMIT=0)
    reset()
    holder = threading.Thread(target=lambda: sql(
        "BEGIN; SELECT 1 FROM machine WHERE id = 1 FOR UPDATE; SELECT pg_sleep(6); COMMIT;"))
    holder.start()
    time.sleep(1)
    with ThreadPoolExecutor(max_workers=12) as pool:
        replies = list(pool.map(lambda _: book(1), range(12)))
    holder.join()
    restart_apps(DB_POOL_SIZE=10, DB_POOL_TIMEOUT_S=5, DB_STATEMENT_TIMEOUT_MS=3000, RATE_LIMIT=100)
    after = book(2)
    codes = Counter((r["status"], (r.get("body") or {}).get("code") if isinstance(r.get("body"), dict) else None)
                    for r in replies)
    unavailable = [r for r in replies if r["status"] == 503]
    ok = bool(unavailable) and all(r["retry_after"] for r in unavailable) and after["status"] == 201
    max_conn = int(sql("SHOW max_connections")[0][0])
    return save("d26-resource-limits", {
        "ok": ok, "codes": {f"{s} {c}": n for (s, c), n in codes.items()},
        "max_ms": round(max(r["ms"] for r in replies), 1), "max_connections": max_conn,
        "after_restore": after["status"],
        "summary": f"пул 1, блокування 6 с: {dict((f'{s} {c}', n) for (s, c), n in codes.items())}; "
                   f"найдовша відповідь {round(max(r['ms'] for r in replies))} мс; після відновлення -> {after['status']}",
    })


SCENARIOS = {"o21": o21, "o22": o22, "o23": o23, "d21": d21, "d24": d24, "d25": d25, "d22": d22, "d26": d26}
QUICK = ["o21", "o22", "o23", "d21", "d24", "d25"]


def main():
    sys.stdout.reconfigure(encoding="utf-8")  # консоль Windows (cp1252) не має кирилиці
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("names", nargs="*", help=f"сценарії: {', '.join(SCENARIOS)}")
    parser.add_argument("--full", action="store_true", help="разом із Д2.2 і Д2.6 (перезапуск app-a/app-b)")
    args = parser.parse_args()
    names = args.names or (list(SCENARIOS) if args.full else QUICK)
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        parser.error(f"невідомі сценарії: {unknown}")
    wait_healthy()
    results = [SCENARIOS[name]() for name in names]
    reset()
    print(f"\n{sum(bool(r) for r in results)}/{len(results)} сценаріїв пройдено; результати - {RESULTS}")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
