"""О1.2. Дослід «Заповнена черга»: під перевантаженням черга не росте понад місткість,
зайвим запитам одразу повертається 429 з Retry-After, а /health відповідає швидко.

Що робить сценарій (лише стандартна бібліотека Python 3.14):
  - CLIENTS потоків безперервно подають POST /v1/cycle-starts (кожен запит має новий cycle_id);
    на 429 клієнт чекає Retry-After секунд і подає наступний запит, як і має робити клієнт;
  - окремий потік кожні HEALTH_INTERVAL секунд вимірює час відповіді GET /health;
  - ще один потік кожні 0,5 с читає /metrics: довжину черги та лічильники О1.2.
Вимірюваний інтервал /health - час HTTP-відповіді (від надсилання запиту до прочитаного тіла)
на постійному з'єднанні; це не час виконання запиту області.

Результати: CSV кожного звернення, вибірки /metrics і summary.json з перевірками.
Код виходу 0 - усі перевірки О1.2 виконано, 1 - ні.

З кореня проєкту (api і postgres запущено, поверх 3 - тестовий із великим лімітом):

    python tools/workload/o12_queue_full.py --base http://localhost:8000 --token dev-token \\
        --clients 20 --seconds 30 --run 13 --out results/o12-queue-full
"""

import argparse
import csv
import http.client
import itertools
import json
import math
import os
import platform
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit


def percentile(values: list[float], q: float) -> float | None:
    """Перцентиль за найближчим рангом: елемент номер ceil(q * n) у впорядкованій вибірці."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(1, math.ceil(q * len(ordered))) - 1]


class Http:
    """Постійне HTTP/1.1-з'єднання одного потоку (без витрат на нове TCP-з'єднання щоразу)."""

    def __init__(self, base: str, token: str | None = None) -> None:
        parts = urlsplit(base)
        self.host, self.port = parts.hostname, parts.port or 80
        self.headers = {"Authorization": f"Bearer {token}"} if token else {}
        self.conn = http.client.HTTPConnection(self.host, self.port, timeout=10)

    def call(self, method: str, path: str, body: dict | None = None):
        data = None if body is None else json.dumps(body).encode()
        headers = dict(self.headers)
        if data is not None:
            headers["Content-Type"] = "application/json"
        for attempt in (1, 2):  # одна повторна спроба лише для обірваного з'єднання
            try:
                self.conn.request(method, path, body=data, headers=headers)
                response = self.conn.getresponse()
                payload = response.read()
                return response.status, {k.lower(): v for k, v in response.getheaders()}, payload
            except (ConnectionError, http.client.HTTPException, OSError):
                self.conn.close()
                self.conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
                if attempt == 2:
                    raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", default="http://localhost:8000")
    parser.add_argument("--token", default=os.environ.get("API_TOKEN", "dev-token"))
    parser.add_argument("--clients", type=int, default=20)
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--health-interval", type=float, default=0.1)
    parser.add_argument("--run", type=int, required=True, help="номер досліду: cycle_id = run * 1_000_000 + n")
    parser.add_argument("--floor", default="3")
    parser.add_argument("--power-w", type=int, default=2000)
    parser.add_argument("--out", type=Path, default=Path("results/o12-queue-full"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    numbers = itertools.count()
    lock = threading.Lock()
    submits: list[tuple] = []  # (t, client, cycle_id, status, retry_after, ms)
    health: list[tuple] = []  # (t, status, ms)
    samples: list[dict] = []  # вибірки /metrics
    stop = threading.Event()
    t0 = time.perf_counter()

    def metrics_now(conn: Http) -> dict:
        status, _h, payload = conn.call("GET", "/metrics")
        if status != 200:
            raise RuntimeError(f"/metrics -> {status}")
        return json.loads(payload)  # власні значення сервісу лежать на верхньому рівні

    before = metrics_now(Http(args.base))

    def client(n: int) -> None:
        conn = Http(args.base, args.token)
        while not stop.is_set():
            with lock:
                cycle_id = args.run * 1_000_000 + next(numbers)
            body = {"cycle_id": str(cycle_id), "machine_id": str(1 + cycle_id % 10),
                    "floor_id": args.floor, "power_w": args.power_w}
            started = time.perf_counter()
            status, headers, _payload = conn.call("POST", "/v1/cycle-starts", body)
            ms = (time.perf_counter() - started) * 1000
            retry = headers.get("retry-after")
            with lock:
                submits.append((round(started - t0, 3), n, cycle_id, status, retry, round(ms, 2)))
            if status == 429:
                stop.wait(float(retry or 1))  # клієнт поважає Retry-After

    def prober() -> None:
        conn = Http(args.base)
        while not stop.is_set():
            started = time.perf_counter()
            status, _h, _p = conn.call("GET", "/health")
            ms = (time.perf_counter() - started) * 1000
            health.append((round(started - t0, 3), status, round(ms, 3)))
            stop.wait(args.health_interval)

    def sampler() -> None:
        conn = Http(args.base)
        while not stop.is_set():
            g = metrics_now(conn)
            samples.append({"t": round(time.perf_counter() - t0, 3), "queue_length": g["queue_length"],
                            "queue": g["queue"], "processing": g.get("processing")})
            stop.wait(0.5)

    threads = [threading.Thread(target=prober), threading.Thread(target=sampler)]
    threads += [threading.Thread(target=client, args=(n,)) for n in range(args.clients)]
    for thread in threads:
        thread.start()
    time.sleep(args.seconds)
    stop.set()
    for thread in threads:
        thread.join()
    after = metrics_now(Http(args.base))

    # --- результати --------------------------------------------------------------------------
    capacity = after["queue"]["capacity"]
    ok_health = [ms for _t, status, ms in health if status == 200]
    accepted = [s for s in submits if s[3] == 202]
    refused = [s for s in submits if s[3] == 429]
    other = [s for s in submits if s[3] not in (202, 429)]
    max_seen = max((s["queue"]["length"] + s["queue"]["reserved"] for s in samples), default=0)
    full_share = sum(1 for s in samples if s["queue_length"] >= capacity) / len(samples) if samples else 0
    accepted_delta = after["queue"]["accepted"] - before["queue"]["accepted"]
    refused_delta = after["queue"]["refused_429"] - before["queue"]["refused_429"]
    p95 = percentile(ok_health, 0.95)

    checks = {
        "queue_never_above_capacity": max_seen <= capacity and after["queue"]["max_depth"] <= capacity,
        "queue_was_full_during_run": full_share > 0,
        "every_429_has_retry_after": all(s[4] for s in refused) and len(refused) > 0,
        "refused_not_accepted": accepted_delta == len(accepted) and refused_delta == len(refused),
        "health_p95_le_100ms": p95 is not None and p95 <= 100,
        "no_other_statuses": not other and all(status == 200 for _t, status, _ms in health),
    }
    summary = {
        "item": "O1.2",
        "conditions": {
            "queue_capacity": capacity, "workers": after.get("workers"), "clients": args.clients,
            "seconds": args.seconds, "health_interval_s": args.health_interval, "floor_id": args.floor,
            "run": args.run, "platform": platform.platform(), "cpu_count": os.cpu_count(),
        },
        "submits": {"total": len(submits), "accepted_202": len(accepted), "refused_429": len(refused),
                    "other": len(other)},
        "metrics_delta": {"accepted": accepted_delta, "refused_429": refused_delta},
        "queue": {"capacity": capacity, "max_length_seen": max_seen, "max_depth_counter": after["queue"]["max_depth"],
                  "share_of_samples_full": round(full_share, 3), "samples": len(samples)},
        "health": {
            "interval": "HTTP response time of GET /health (request sent -> body read), persistent connection",
            "sample": f"all GET /health of the run, every {args.health_interval} s", "count": len(ok_health),
            "p50_ms": percentile(ok_health, 0.50), "p95_ms": p95, "p99_ms": percentile(ok_health, 0.99),
            "max_ms": max(ok_health, default=None),
        },
        "checks": checks,
        "passed": all(checks.values()),
    }

    with open(args.out / "submits.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["t_s", "client", "cycle_id", "status", "retry_after", "ms"])
        writer.writerows(submits)
    with open(args.out / "health.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["t_s", "status", "ms"])
        writer.writerows(health)
    with open(args.out / "metrics.jsonl", "w") as f:
        f.writelines(json.dumps(s) + "\n" for s in samples)
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
