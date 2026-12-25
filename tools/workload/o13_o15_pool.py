"""О1.3, О1.5. Дослід «Пул обробників і час етапів».

Сценарій по черзі перезапускає api з WORKERS=1 і WORKERS=4 та для кожного значення робить
кілька прогонів. В одному прогоні:

  1. BURST запитів подаються одразу, ще LATE - по одному, поки всі обробники зайняті оплатою.
     Кожен запит має новий cycle_id і власну машину, поверх 3 має великий ліміт.
  2. Окремий потік постійно читає /metrics: скільки запитів в обробленні. Ще один вимірює /health.
  3. Кінець оброблення видно з лічильника finished у /metrics, стани запитів ще ніхто не читав.
     Тому позначок видачі не повинно бути жодної.
  4. Після паузи READ_DELAY кожен запит читається двічі. Позначку ставить лише перше читання.

Час етапів (queue_wait_ms, processing_ms, delivery_wait_ms) вимірює api монотонним годинником,
сценарій бере його з GET /v1/cycle-starts/{id}. Повне виконання в сервісі - сума перших двох.
Час відповіді на POST вимірює клієнт: це окремий інтервал.

Лише стандартна бібліотека. З кореня проєкту, коли стенд працює (до двох хвилин):

    python tools/workload/o13_o15_pool.py

Після досліду api повертається до налаштувань із compose.yaml і .env. Код виходу 0 - усі перевірки пройдено.
"""

import argparse
import csv
import json
import os
import platform
import statistics
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from o12_queue_full import Http, percentile

ROOT = Path(__file__).resolve().parents[2]
STAGES = ("queue_wait_ms", "processing_ms", "delivery_wait_ms", "service_ms")


def restart_api(base: str, workers: int | None) -> None:
    env = dict(os.environ)
    if workers is not None:
        env |= {"WORKERS": str(workers), "EXECUTION": "local", "PAYMENT_FAIL_RATE": "0"}
    subprocess.run(["docker", "compose", "up", "-d", "--no-deps", "api"], cwd=ROOT, env=env, check=True,
                   capture_output=True)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if Http(base).call("GET", "/health")[0] == 200:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise SystemExit("api не відповідає на /health протягом 60 с")


def metrics(conn: Http) -> dict:
    return json.loads(conn.call("GET", "/metrics")[2])


def one_run(args: argparse.Namespace, workers: int, run: int) -> tuple[dict, list[dict]]:
    conn = Http(args.base, args.token)
    before = metrics(conn)
    total = args.burst + args.late
    stop = threading.Event()
    busy: list[int] = []
    health: list[float] = []
    machines = time.time_ns() // 1_000_000  # нові номери машин у кожному прогоні
    local = threading.local()

    def submit(n: int) -> dict:
        if not hasattr(local, "conn"):
            local.conn = Http(args.base, args.token)
        body = {"cycle_id": str(uuid.uuid4()), "machine_id": str(machines + n), "floor_id": "3", "power_w": 2000}
        started = time.perf_counter()
        status, _h, payload = local.conn.call("POST", "/v1/cycle-starts", body)
        return {"workers": workers, "run": run, "n": n, "late": n >= args.burst, "status": status,
                "post_ms": round((time.perf_counter() - started) * 1000, 2), "id": json.loads(payload).get("id")}

    def sampler() -> None:
        own = Http(args.base)
        while not stop.is_set():
            busy.append(metrics(own)["processing"])
            stop.wait(0.02)

    def prober() -> None:
        own = Http(args.base)
        while not stop.is_set():
            started = time.perf_counter()
            own.call("GET", "/health")
            health.append((time.perf_counter() - started) * 1000)
            stop.wait(0.05)

    watchers = [threading.Thread(target=sampler), threading.Thread(target=prober)]
    for thread in watchers:
        thread.start()
    started = time.perf_counter()
    late_busy = []
    try:
        with ThreadPoolExecutor(8) as pool:
            rows = list(pool.map(submit, range(args.burst)))
        for n in range(args.burst, total):
            late_busy.append(metrics(conn)["processing"])
            rows.append(submit(n))
            time.sleep(0.05)
        expected = sum(before["finished"].values()) + total
        deadline = time.monotonic() + 120
        while sum((current := metrics(conn))["finished"].values()) < expected:
            if time.monotonic() > deadline:
                raise SystemExit("запити не завершилися за 120 с")
            time.sleep(0.02)
        makespan = time.perf_counter() - started
    finally:
        stop.set()
        for thread in watchers:
            thread.join()

    marks_before = before["stages_ms"]["delivery_wait_ms"]["count"]
    unread = metrics(conn)["stages_ms"]["delivery_wait_ms"]["count"] - marks_before
    time.sleep(args.read_delay)
    for row in rows:
        first = json.loads(conn.call("GET", f"/v1/cycle-starts/{row['id']}")[2])
        second = json.loads(conn.call("GET", f"/v1/cycle-starts/{row['id']}")[2])
        row |= {"state": first["state"], **first["timing"], "same_on_second_get": first["timing"] == second["timing"]}
        row["service_ms"] = round(row["queue_wait_ms"] + row["processing_ms"], 1)
    after = metrics(conn)
    return {
        "workers": workers, "run": run, "makespan_s": round(makespan, 3),
        "max_processing": max(busy), "samples": len(busy),
        "share_all_busy": round(sum(1 for b in busy if b == workers) / len(busy), 3),
        "average_parallelism": round(sum(r["processing_ms"] for r in rows) / 1000 / makespan, 2),
        "late_submitted_while_all_busy": sum(1 for b in late_busy if b == workers),
        "health_max_ms": round(max(health), 1),
        "marks_before_reading": unread,
        "marks_after_reading": after["stages_ms"]["delivery_wait_ms"]["count"] - marks_before,
        "order_errors": after["stages_ms"]["order_errors"],
        "workers_in_metrics": current["workers"],
    }, rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--token", default=os.environ.get("API_TOKEN", "dev-token"))
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--burst", type=int, default=20)
    parser.add_argument("--late", type=int, default=10)
    parser.add_argument("--read-delay", type=float, default=1.0)
    parser.add_argument("--out", type=Path, default=ROOT / "results" / "o13-o15-pool")
    args = parser.parse_args()

    runs, rows, service = [], [], {}
    try:
        for workers in args.workers:
            restart_api(args.base, workers)
            for run in range(1, args.runs + 1):
                summary, part = one_run(args, workers, run)
                runs.append(summary)
                rows += part
                print(f"WORKERS={workers}, прогін {run}: {summary['makespan_s']} с, "
                      f"одночасно не більше {summary['max_processing']}", flush=True)
            service[workers] = metrics(Http(args.base))["stages_ms"]  # вибірка: усі запити цього WORKERS
    finally:
        restart_api(args.base, None)

    table = {}
    for workers in args.workers:
        mine = [r for r in rows if r["workers"] == workers]
        table[workers] = {
            "makespan_median_s": statistics.median(r["makespan_s"] for r in runs if r["workers"] == workers),
            "sample": len(mine),
            **{name: {f"p{q}": percentile([r[name] for r in mine], q / 100) for q in (50, 95, 99)}
               for name in ("post_ms", *STAGES)},
        }
    checks = {
        "all_accepted_and_done": all(r["status"] == 202 and r["state"] == "done" for r in rows),
        "exactly_workers_busy": all(r["max_processing"] == r["workers"] == r["workers_in_metrics"] for r in runs),
        "accepted_while_all_workers_busy": all(r["late_submitted_while_all_busy"] > 0 for r in runs),
        "late_post_faster_than_shortest_payment": max(r["post_ms"] for r in rows if r["late"]) < 200,
        "processing_not_shorter_than_payment": min(r["processing_ms"] for r in rows) >= 199,  # точність таймера
        "no_delivery_mark_before_get": all(r["marks_before_reading"] == 0 for r in runs),
        "one_mark_per_request_after_get": all(r["marks_after_reading"] == args.burst + args.late for r in runs),
        "second_get_changes_nothing": all(r["same_on_second_get"] for r in rows),
        "delivery_wait_includes_pause": min(r["delivery_wait_ms"] for r in rows) >= args.read_delay * 1000,
        "marks_in_order": all(r["order_errors"] == 0 for r in runs),
        "metrics_sample_is_whole_run": all(service[w][s]["count"] == table[w]["sample"]
                                           for w in args.workers for s in STAGES),
    }
    summary = {
        "items": ["O1.3", "O1.5"],
        "conditions": {"burst": args.burst, "late": args.late, "runs": args.runs, "read_delay_s": args.read_delay,
                       "payment_ms": "200-700", "platform": platform.platform(), "cpu_count": os.cpu_count()},
        "intervals": {"post_ms": "client: POST sent -> 202 body read", "queue_wait_ms": "received -> started",
                      "processing_ms": "started -> finished", "delivery_wait_ms": "finished -> first GET with final state",
                      "service_ms": "received -> finished"},
        "by_workers": table, "runs": runs, "service_metrics": service, "checks": checks,
        "passed": all(checks.values()),
    }
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    with open(args.out / "requests.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    print("\n| WORKERS | усі запити, с | POST p95, мс | черга p50 / p95 | оброблення p50 / p95 | повне p50 / p95 / p99 |")
    print("|---|---|---|---|---|---|")
    for workers, t in table.items():
        q, p, s = t["queue_wait_ms"], t["processing_ms"], t["service_ms"]
        print(f"| {workers} | {t['makespan_median_s']} | {t['post_ms']['p95']} | {q['p50']} / {q['p95']} | "
              f"{p['p50']} / {p['p95']} | {s['p50']} / {s['p95']} / {s['p99']} |")
    print(json.dumps({"checks": checks, "passed": summary["passed"]}, indent=2))
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
