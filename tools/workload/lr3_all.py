"""ЛР3 (DPC): усі досліди однією командою, результати в results/lr3/.

Запуск із кореня репозиторію, коли стенд уже піднято (`docker compose up -d`):

    python3 -m venv .venv-lr3 && .venv-lr3/bin/pip install httpx
    .venv-lr3/bin/python tools/workload/lr3_all.py

Скрипт перезапускає лише api з умовами досліду (EXECUTION=ray, черга 10, ліміт задач
Ray 2, затримка приймача 0 або 1500 мс), а в кінці повертає api до значень із .env.
О3.2 і О3.4 виконує сам, Д3.3, О3.3 і Д3.4 - наявними сценаріями lr3_*.py.
"""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results" / "lr3"
BASE = "http://127.0.0.1:" + os.environ.get("API_PORT", "8000")
HEADERS = {"Authorization": "Bearer " + os.environ.get("API_TOKEN", "dev-token")}
CONDITIONS = {"EXECUTION": "ray", "QUEUE_CAPACITY": "10", "IN_FLIGHT_LIMIT": "2"}
FINAL = {"done", "rejected", "failed"}


def say(text):
    print(f"[{datetime.now():%H:%M:%S}] {text}", flush=True)


def run(cmd, env=None, stdin=None, check=True):
    full_env = None if env is None else {**os.environ, **env}
    result = subprocess.run(cmd, cwd=ROOT, env=full_env, stdin=stdin,
                            capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} -> {result.returncode}\n{result.stdout}\n{result.stderr}")
    return result


def http(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    headers = dict(HEADERS, **({"Content-Type": "application/json"} if data else {}))
    request = urllib.request.Request(BASE + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def sql(query):
    return run(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "app", "-d", "app",
                "-tAc", query]).stdout.strip()


def api_ready(timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            status, metrics = http("GET", "/metrics")
            if status == 200 and metrics.get("ray_in_flight_limit") == 2 \
                    and metrics.get("queue_capacity") == 10:
                time.sleep(2)
                return True
        except (urllib.error.URLError, ConnectionError, OSError, ValueError):
            pass
        time.sleep(1)
    return False


def restart_api(delay_ms, attempts=3):
    """api з умовами досліду; лічильники /metrics після перезапуску починаються з нуля.

    Новий клієнт Ray (api) на Docker Desktop не завжди може підключитися до ray-head, до якого
    вже підключався попередній api ("Starting Ray client server failed"), тому перед кожним api
    кластер перезапускається, а невдала спроба повторюється.
    """
    for attempt in range(1, attempts + 1):
        say(f"перезапуск Ray: ray-head, потім ray-worker (спроба {attempt} з {attempts})")
        run(["docker", "compose", "restart", "ray-head"])
        time.sleep(20)
        run(["docker", "compose", "restart", "ray-worker"])
        time.sleep(20)
        say(f"перезапуск api: EXECUTION=ray, QUEUE_CAPACITY=10, IN_FLIGHT_LIMIT=2, RECEIVER_DELAY_MS={delay_ms}")
        run(["docker", "compose", "up", "-d", "--force-recreate", "--no-deps", "api"],
            env={**CONDITIONS, "RECEIVER_DELAY_MS": str(delay_ms)})
        if api_ready(90):
            return
        say("api не підключився до Ray, пробую ще раз")
    logs = run(["docker", "compose", "logs", "--no-color", "--tail", "15", "api"], check=False).stdout
    raise RuntimeError(f"api не піднявся з EXECUTION=ray за {attempts} спроби. Останні рядки журналу api:\n{logs}")


def post_start(cycle_id, power_w=2000):
    machine_id = str(int(time.time() * 1000) % 10**12 * 1000 + hash(cycle_id) % 1000 + 1)
    return http("POST", "/v1/cycle-starts", {"cycle_id": cycle_id, "machine_id": machine_id,
                                             "floor_id": "3", "power_w": power_w})


def wait_final(ids, timeout=120):
    deadline = time.time() + timeout
    states = {}
    while time.time() < deadline:
        for start_id in ids:
            if states.get(start_id) not in FINAL:
                states[start_id] = http("GET", f"/v1/cycle-starts/{start_id}")[1].get("state")
        if all(state in FINAL for state in states.values()):
            break
        time.sleep(0.5)
    return states


def save(name, data):
    path = OUT / name
    if isinstance(data, str):
        path.write_text(data, encoding="utf-8")
    else:
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    say(f"збережено {path.relative_to(ROOT)}")


def script(name, out, args=(), env=None):
    say(f"сценарій {name}")
    result = run([sys.executable, f"tools/workload/{name}", *args], env=env, check=False)
    save(out, result.stdout + (f"\n--- stderr ---\n{result.stderr}" if result.returncode else ""))
    return result.returncode == 0


def o32():
    restart_api(0)
    stamp = int(time.time())
    statuses, ids = {}, []
    for i in range(10):
        status, body = post_start(f"lr3-o32-{stamp}-{i}")
        statuses[str(status)] = statuses.get(str(status), 0) + 1
        if status == 202:
            ids.append(body["id"])
    states = wait_final(ids)
    metrics = http("GET", "/metrics")[1]
    finals = {}
    for state in states.values():
        finals[state] = finals.get(state, 0) + 1
    checks = {
        "all_accepted": statuses.get("202") == 10,
        "all_done": finals.get("done") == 10,
        "peak_within_limit": metrics["ray_in_flight_peak"] <= metrics["ray_in_flight_limit"],
        "queue_empty_after": metrics["queue_length"] == 0 and metrics["ray_in_flight"] == 0,
    }
    save("o32-in-flight.json", {
        "requests": 10, "http": statuses, "final_states": finals,
        "ray_in_flight_limit": metrics["ray_in_flight_limit"],
        "ray_in_flight_peak": metrics["ray_in_flight_peak"],
        "queue_max_depth": metrics["queue"]["max_depth"],
        "queue_length_after": metrics["queue_length"],
        "ray_in_flight_after": metrics["ray_in_flight"],
        "checks": checks, "ok": all(checks.values()),
    })
    return all(checks.values())


def o33():
    cycle_id = sql("SELECT cycle_id FROM cycle_start WHERE state = 'done' ORDER BY id DESC LIMIT 1")
    say(f"сценарій lr3_effects.py для cycle_id {cycle_id}")
    with open(ROOT / "tools/workload/lr3_effects.py", encoding="utf-8") as source:
        result = run(["docker", "compose", "exec", "-T", "api", "python", "-", cycle_id],
                     stdin=source, check=False)
    save("o33-effects.txt", f"cycle_id: {cycle_id}\n" + result.stdout
         + (f"\n--- stderr ---\n{result.stderr}" if result.returncode else ""))
    return result.returncode == 0


def o34():
    restart_api(0)
    cycle_id = f"lr3-o34-{int(time.time())}"
    before = http("GET", "/v1/floor-power/3")[1]["used_w"]
    since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    run(["docker", "compose", "exec", "-T", "api", "touch", "/faults/after_effect_before_ack"])
    say("керовану відмову after_effect_before_ack увімкнено")
    status, body = post_start(cycle_id)
    state = wait_final([body["id"]], timeout=180)[body["id"]] if status == 202 else None
    time.sleep(2)
    after = http("GET", "/v1/floor-power/3")[1]["used_w"]
    effects = int(sql(f"SELECT count(*) FROM cycle_start_effect WHERE cycle_id = '{cycle_id}'"))
    allocations = int(sql(f"SELECT count(*) FROM machine_allocation WHERE cycle_id = '{cycle_id}'"))
    logs = run(["docker", "compose", "logs", "--no-color", "--since", since,
                "api", "ray-head", "ray-worker"], check=False).stdout
    lines = [line for line in logs.splitlines()
             if cycle_id in line or "fault.hit" in line or "after_effect_before_ack" in line]
    save("o34-logs.txt", "\n".join(lines) + "\n")
    checks = {
        "accepted": status == 202,
        "fault_hit_logged": any("fault.hit" in line for line in lines),
        "effect_replayed_or_recovered": any("effect.replayed" in line or "effect.recovered" in line
                                            for line in lines),
        "final_done": state == "done",
        "one_effect": effects == 1,
        "one_allocation": allocations == 1,
        "power_added_once": after - before == 2000,
        "fault_file_taken": run(["docker", "compose", "exec", "-T", "api", "test", "-e",
                                 "/faults/after_effect_before_ack"], check=False).returncode != 0,
    }
    save("o34-failure.json", {
        "cycle_id": cycle_id, "http": status, "final_state": state,
        "floor3_used_w_before": before, "floor3_used_w_after": after,
        "effects": effects, "allocations": allocations,
        "checks": checks, "ok": all(checks.values()),
    })
    return all(checks.values())


STEPS = ("o32", "d33", "o33", "o34", "d34")


def main():
    """Без аргументів - усі досліди; інакше лише названі, напр. `lr3_all.py d34`."""
    steps = sys.argv[1:] or list(STEPS)
    unknown = [step for step in steps if step not in STEPS]
    if unknown:
        sys.exit(f"невідомі кроки {unknown}; можливі: {' '.join(STEPS)}")
    OUT.mkdir(parents=True, exist_ok=True)
    summary_path = OUT / "summary.json"
    results = json.loads(summary_path.read_text(encoding="utf-8"))["results"] \
        if summary_path.exists() and sys.argv[1:] else {}
    say("Ray: docker compose up -d ray-head ray-worker")
    run(["docker", "compose", "up", "-d", "ray-head", "ray-worker"])
    try:
        if "o32" in steps:
            results["О3.2"] = o32()
        if "d33" in steps:
            results["Д3.3"] = script("lr3_idempotency.py", "d33-idempotency.txt")
        if "o33" in steps:
            results["О3.3"] = o33()
        if "o34" in steps:
            results["О3.4"] = o34()
        if "d34" in steps:
            for delay in (0, 1500):
                restart_api(delay)
                results[f"Д3.4 {delay} мс"] = script("lr3_backpressure.py", f"d34-delay-{delay}ms.txt")
    finally:
        say("повертаю api до значень із .env")
        run(["docker", "compose", "up", "-d", "--force-recreate", "--no-deps", "api"], check=False)
        save("summary.json", {"finished_at": datetime.now(UTC).isoformat(timespec="seconds"),
                              "results": results, "ok": bool(results) and all(results.values())})
    for name, ok in results.items():
        print(f"{name}: {'OK' if ok else 'FAIL'}")
    sys.exit(0 if all(results.values()) else 1)


if __name__ == "__main__":
    main()
