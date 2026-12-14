"""Досліди ЛР2 (DPC): точність, прискорення, спільна сума, скасування - через запущений api.

Лише стандартна бібліотека. Запуск із кореня проєкту, коли працює api
(`docker compose up -d --build postgres migrate api`):

    python3 tools/workload/lr2.py accuracy                     # О2.1, О2.2, Д2.4
    python3 tools/workload/lr2.py speedup --label baseline      # О2.3: 1, 2, 4 процеси, по 5 вимірювань
    python3 tools/workload/lr2.py speedup --label profile --profile --repeats 1   # профілювання частин
    python3 tools/workload/lr2.py speedup --label warm --pool warm               # гіпотеза: змінено один параметр
    python3 tools/workload/lr2.py shared-sum                   # О2.4: none, lock, local
    python3 tools/workload/lr2.py cancel                       # Д2.6

Результати - у results/lr2/<дослід>/: summary.json і CSV; таблиці для README друкуються в термінал.
Код виходу 0, лише якщо всі перевірки досліду виконано.
"""

import argparse
import csv
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
P0, P1 = 3.0, 9.0  # мають збігатися з COMPUTE_P0_KW і COMPUTE_P1_KW сервісу; сценарій звіряє їх з еталоном


class Api:
    def __init__(self, base: str, token: str) -> None:
        self.base = base.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def call(self, method: str, path: str, body: dict | None = None, timeout: float = 600) -> tuple[int, dict, dict]:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=self.headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, dict(resp.headers), json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as err:
            return err.code, dict(err.headers), json.loads(err.read() or b"{}")

    def compute(self, **body: Any) -> dict:
        status, _, job = self.call("POST", "/v1/compute", body)
        if status != 200 or job.get("state") != "done":
            raise SystemExit(f"POST /v1/compute {body} -> {status} {job}")
        return job["result"]


def host_info() -> dict[str, Any]:
    """Комп'ютер, на якому запущено дослід: логічні й фізичні ядра (на macOS - також ядра P і E)."""
    info: dict[str, Any] = {"platform": platform.platform(), "logical_cpus": os.cpu_count()}
    if sys.platform == "darwin":
        for key in ("hw.physicalcpu", "hw.perflevel0.physicalcpu", "hw.perflevel1.physicalcpu", "machdep.cpu.brand_string"):
            try:
                info[key] = subprocess.run(["sysctl", "-n", key], capture_output=True, text=True, check=True).stdout.strip()
            except (OSError, subprocess.CalledProcessError):
                pass
    elif sys.platform.startswith("linux"):
        try:
            out = subprocess.run(["lscpu", "-p=CORE,SOCKET"], capture_output=True, text=True, check=True).stdout
            info["physical_cores"] = len({line for line in out.splitlines() if not line.startswith("#")})
        except (OSError, subprocess.CalledProcessError):
            pass
    return info


def save(out: Path, name: str, rows: list[dict]) -> None:
    if not rows:
        return
    with (out / name).open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def finish(out: Path, summary: dict) -> None:
    summary["passed"] = all(summary["checks"].values())
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"checks": summary["checks"], "passed": summary["passed"]}, ensure_ascii=False, indent=2))
    print(f"\nРезультати: {out.relative_to(ROOT) if out.is_relative_to(ROOT) else out}")
    raise SystemExit(0 if summary["passed"] else 1)


def g(x: float) -> str:
    return f"{x:.3e}" if x else "0"


# --- О2.1, О2.2, Д2.4 ------------------------------------------------------------------------


def accuracy(api: Api, args: argparse.Namespace, out: Path) -> None:
    checks: dict[str, bool] = {}
    ref_card = (P0 + P1 / 2) * 16

    # О2.1: однакові параметри для 1, 2 і 4 процесів
    o21 = []
    for method in ("midpoint", "trapezoid", "simpson"):
        for workers in (1, 2, 4):
            r = api.compute(a=0, b=16, n=args.n, workers=workers, method=method)
            o21.append({"method": method, "workers": workers, "n": args.n, "value": r["value"], "reference": r["reference"],
                        "error": r["error"], "rel_error": r["rel_error"], "within_tolerance": r["within_tolerance"],
                        "wall_s": round(r["wall_s"], 4), "pids": r["pids"]})
    tolerance = r["tolerance"]
    checks["reference_matches_card_parameters"] = abs(o21[0]["reference"] - ref_card) < 1e-9
    checks["all_within_tolerance_for_1_2_4"] = all(row["within_tolerance"] for row in o21)
    checks["each_part_in_its_own_process"] = all(row["pids"] == row["workers"] for row in o21)
    save(out, "o21.csv", o21)

    # О2.2: межа похибки методу й округлення; порядок збіжності на тестовій функції
    k = math.pi / 8
    bounds_card = {"midpoint": ("(b-a) h^2 / 24 * max|f''|", P1 * k * k / 2, 24, 2),
                   "trapezoid": ("(b-a) h^2 / 12 * max|f''|", P1 * k * k / 2, 12, 2),
                   "simpson": ("(b-a) h^4 / 180 * max|f''''|", P1 * k**4 / 2, 180, 4)}
    e4 = math.exp(4)
    bounds_exp = {"midpoint": e4 / 16, "trapezoid": e4 / 16, "simpson": e4 / 256}
    o22 = []
    for method, n_small in (("midpoint", args.n_test), ("trapezoid", args.n_test), ("simpson", args.n_test_simpson)):
        formula, dmax_card, denom, power = bounds_card[method]
        for function, dmax in (("card", dmax_card), ("exp", bounds_exp[method])):
            errs = []
            for n in (n_small, 2 * n_small):
                r = api.compute(a=0, b=16, n=n, workers=4, method=method, order="kahan", function=function)
                h = 16 / n
                bound = 16 * h**power / denom * dmax
                rounding = 2 * n * sys.float_info.epsilon * abs(r["reference"])  # оцінка зверху для суми n доданків
                errs.append(abs(r["error"]))
                o22.append({"function": function, "method": method, "n": n, "error": r["error"], "rel_error": r["rel_error"],
                            "method_bound": bound, "rounding_bound": rounding, "bound_formula": formula})
            # Порядок збіжності має сенс лише там, де похибка методу набагато більша за округлення (функція exp).
            # На повному періоді функції картки похибка - лише округлення, тож відношення випадкове.
            ratio = errs[0] / errs[1] if function == "exp" else None
            o22[-1]["ratio_n_2n"] = o22[-2]["ratio_n_2n"] = ratio
            o22[-1]["observed_order"] = o22[-2]["observed_order"] = math.log2(ratio) if ratio else None
    save(out, "o22.csv", o22)
    exp_rows = [r for r in o22 if r["function"] == "exp"]
    card_rows = [r for r in o22 if r["function"] == "card"]
    checks["exp_error_far_above_rounding"] = all(abs(r["error"]) > 100 * r["rounding_bound"] for r in exp_rows)
    checks["exp_error_within_method_bound"] = all(abs(r["error"]) <= r["method_bound"] for r in exp_rows)
    checks["exp_order_2_for_midpoint_trapezoid"] = all(
        abs(r["observed_order"] - 2) < 0.05 for r in exp_rows if r["method"] != "simpson")
    checks["exp_order_4_for_simpson"] = all(abs(r["observed_order"] - 4) < 0.1 for r in exp_rows if r["method"] == "simpson")
    checks["card_full_period_only_rounding"] = all(abs(r["error"]) <= r["rounding_bound"] for r in card_rows)

    # Д2.4: послідовне, попарне й компенсоване сумування, n і 2n
    d24 = []
    for n in (args.n_sum, 2 * args.n_sum):
        for order in ("sequential", "pairwise", "kahan"):
            r = api.compute(a=0, b=16, n=n, workers=4, method="midpoint", order=order)
            d24.append({"n": n, "order": order, "value": r["value"], "error": r["error"], "rel_error": r["rel_error"],
                        "wall_s": round(r["wall_s"], 4)})
    save(out, "d24.csv", d24)
    checks["kahan_not_worse_than_sequential"] = all(
        abs(next(r for r in d24 if r["n"] == n and r["order"] == "kahan")["error"])
        <= abs(next(r for r in d24 if r["n"] == n and r["order"] == "sequential")["error"]) + 1e-12
        for n in (args.n_sum, 2 * args.n_sum))

    print("\nО2.1 - 1, 2 і 4 процеси, [0; 16], n =", args.n, f"(допуск відносної похибки {tolerance:g})")
    print("| Метод | p | Значення, кВт·год | Похибка | Відносна похибка | Час, с |\n|---|---|---|---|---|---|")
    for row in o21:
        print(f"| {row['method']} | {row['workers']} | {row['value']:.12f} | {g(row['error'])} | {g(row['rel_error'])} | {row['wall_s']:.3f} |")
    print("\nО2.2 - похибки для n і 2n (порядок kahan, 4 процеси)")
    print("| Функція | Метод | n | Похибка | Межа методу | Межа округлення | e(n)/e(2n) | Порядок |\n|---|---|---|---|---|---|---|---|")
    for row in o22:
        order = f"{row['observed_order']:.2f}" if row["observed_order"] is not None else "-"
        ratio = f"{row['ratio_n_2n']:.2f}" if row["ratio_n_2n"] is not None else "-"
        print(f"| {row['function']} | {row['method']} | {row['n']} | {g(row['error'])} | {g(row['method_bound'])} | "
              f"{g(row['rounding_bound'])} | {ratio} | {order} |")
    print("\nД2.4 - порядок сумування (midpoint, 4 процеси)")
    print("| n | Порядок | Похибка | Відносна похибка | Час, с |\n|---|---|---|---|---|")
    for row in d24:
        print(f"| {row['n']} | {row['order']} | {g(row['error'])} | {g(row['rel_error'])} | {row['wall_s']:.3f} |")

    finish(out, {"experiment": "accuracy", "host": host_info(), "tolerance": tolerance,
                 "params": {"n": args.n, "n_test": args.n_test, "n_test_simpson": args.n_test_simpson, "n_sum": args.n_sum,
                            "p0_kw": P0, "p1_kw": P1},
                 "o21": o21, "o22": o22, "d24": d24, "checks": checks})


# --- О2.3 -----------------------------------------------------------------------------------


def speedup(api: Api, args: argparse.Namespace, out: Path) -> None:
    workers_list = [int(w) for w in args.workers.split(",")]
    body = {"a": 0, "b": 16, "n": args.n, "method": args.method, "pool": args.pool}

    def request_for(w: int) -> dict:
        request = {**body, "workers": w}
        if args.parts_per_worker:  # частин більше, ніж процесів: звільнений процес бере наступну частину
            request["parts"] = args.parts_per_worker * w
        return request

    print("Прогрівальний запуск (не враховується)...", flush=True)
    for w in workers_list:
        api.compute(**{**request_for(w), "n": 1_000_000})

    runs, profiles = [], []
    for rep in range(1, args.repeats + 1):
        for w in workers_list:  # p чергуються в кожному повторі, тож повільний дрейф машини діє на всі p однаково
            request = {**request_for(w), "profile": args.profile}
            t0 = time.perf_counter()
            r = api.compute(**request)
            client_s = time.perf_counter() - t0
            t = r["timing"]
            runs.append({"rep": rep, "workers": w, "parts": r["parts"], "seconds": round(r["wall_s"], 4),
                         "client_s": round(client_s, 4), **{k: round(v, 4) for k, v in t.items() if k != "wall_s"},
                         "rel_error": r["rel_error"], "within_tolerance": r["within_tolerance"], "pids": r["pids"],
                         "cpus_in_container": r.get("host", {}).get("cpus")})
            if args.profile:
                profiles.append({"workers": w, "rep": rep, "parts": [
                    {"index": p["index"], "compute_s": round(p["compute_s"], 4), "start_s": round(p["start_s"], 4),
                     "top": p.get("profile")} for p in r["part_details"]]})
            print(f"  повтор {rep}, p = {w}: {r['wall_s']:.3f} с (обчислення {t['compute_s']:.3f}, запуск пулу "
                  f"{t['setup_s']:.3f}, завершення {t['shutdown_s']:.3f})", flush=True)

    save(out, "runs.csv", runs)
    with (out / "bench_runs.csv").open("w", newline="", encoding="utf-8") as f:  # вхід tools/bench_table.py
        writer = csv.writer(f)
        writer.writerow(["workers", "seconds"])
        writer.writerows([[r["workers"], r["seconds"]] for r in runs])
    if profiles:
        (out / "profile.json").write_text(json.dumps(profiles, ensure_ascii=False, indent=2), encoding="utf-8")

    by_p = {w: [r for r in runs if r["workers"] == w] for w in workers_list}
    t1 = statistics.median(r["seconds"] for r in by_p[workers_list[0]])
    table = []
    for w, rows in by_p.items():
        med = statistics.median(r["seconds"] for r in rows)
        phases = {k: statistics.median(r[k] for r in rows) for k in ("setup_s", "startup_s", "compute_s", "compute_min_s",
                                                                       "collect_s", "merge_s", "shutdown_s")}
        sp = t1 / med * workers_list[0]
        table.append({"p": w, "median_s": med, "spread_s": max(r["seconds"] for r in rows) - min(r["seconds"] for r in rows),
                      "runs": len(rows), "S_p": sp, "E_p": sp / w, **phases,
                      "serial_s": med - phases["compute_s"]})

    checks = {
        "t1_at_least_1s": workers_list[0] != 1 or t1 >= 1.0,
        "at_least_3_runs_each": all(len(rows) >= 3 for rows in by_p.values()) or args.profile,
        "all_within_tolerance": all(r["within_tolerance"] for r in runs),
    }
    host = host_info()
    cpus = {r["cpus_in_container"] for r in runs}
    print(f"\nКомп'ютер: {host}; процесорів у контейнері api: {', '.join(map(str, cpus))}")
    print(f"О2.3 - n = {args.n}, метод {args.method}, пул {args.pool}"
          + (f", частин на процес {args.parts_per_worker}" if args.parts_per_worker else ""))
    print("| p | T_p, с (медіана) | розкид, с | вимірювань | S_p | E_p |\n|---|---|---|---|---|---|")
    for row in table:
        print(f"| {row['p']} | {row['median_s']:.3f} | {row['spread_s']:.3f} | {row['runs']} | {row['S_p']:.2f} | {row['E_p']:.2f} |")
    print("\nСкладники часу (медіани), с")
    print("| p | запуск пулу | передавання частин | найдовша частина | найкоротша частина | отримання | об'єднання | завершення пулу | поза обчисленням |")
    print("|---|---|---|---|---|---|---|---|---|")
    for row in table:
        print(f"| {row['p']} | {row['setup_s']:.3f} | {row['startup_s']:.3f} | {row['compute_s']:.3f} | {row['compute_min_s']:.3f} | "
              f"{row['collect_s']:.4f} | {row['merge_s']:.5f} | {row['shutdown_s']:.3f} | {row['serial_s']:.3f} |")
    if profiles:
        print("\nПрофіль частин (перший повтор, найдорожчі функції за власним часом):")
        for prof in profiles:
            if prof["rep"] == 1:
                part = prof["parts"][0]
                top = ", ".join(f"{t['function']} {t['tottime_s']} с" for t in (part["top"] or [])[:3])
                print(f"  p = {prof['workers']}: частина 0 - {part['compute_s']} с; {top}")

    finish(out, {"experiment": "speedup", "label": args.label, "host": host, "cpus_in_container": sorted(cpus),
                 "params": {"n": args.n, "method": args.method, "pool": args.pool, "repeats": args.repeats,
                            "parts_per_worker": args.parts_per_worker, "profile": args.profile},
                 "time_includes": "wall_s сервісу: запуск пулу, передавання частин, обчислення, отримання, об'єднання, завершення пулу",
                 "table": table, "checks": checks})


# --- О2.4 -----------------------------------------------------------------------------------


def shared_sum(api: Api, args: argparse.Namespace, out: Path) -> None:
    rows = []
    for rep in range(1, args.repeats + 1):
        for mode in ("none", "lock", "local"):
            for w in (1, 2, 4):
                r = api.compute(a=0, b=16, n=args.n, workers=w, mode=mode, batch=args.batch)
                lost = (r["reference"] - r["value"]) / r["reference"]
                rows.append({"rep": rep, "mode": mode, "workers": w, "value": r["value"], "rel_error": r["rel_error"],
                             "lost_share": lost, "within_tolerance": r["within_tolerance"], "wall_s": round(r["wall_s"], 4)})
    save(out, "runs.csv", rows)
    updates = args.n // args.batch
    checks = {
        "lock_within_tolerance": all(r["within_tolerance"] for r in rows if r["mode"] == "lock"),
        "local_within_tolerance": all(r["within_tolerance"] for r in rows if r["mode"] == "local"),
        "none_single_process_correct": all(r["within_tolerance"] for r in rows if r["mode"] == "none" and r["workers"] == 1),
        "none_loses_updates_with_4": any(not r["within_tolerance"] for r in rows if r["mode"] == "none" and r["workers"] == 4),
    }
    print(f"\nО2.4 - n = {args.n}, порція {args.batch} точок (≈ {updates} додавань до спільної суми), {args.repeats} повтори")
    print("| Режим | p | Значення, кВт·год (медіана) | Втрачено суми, % (мін - макс) | У допуску | Час, с (медіана) |")
    print("|---|---|---|---|---|---|")
    for mode in ("none", "lock", "local"):
        for w in (1, 2, 4):
            sel = [r for r in rows if r["mode"] == mode and r["workers"] == w]
            lost = [0.0 if abs(r["lost_share"]) < 1e-9 else r["lost_share"] * 100 for r in sel]
            ok = sum(r["within_tolerance"] for r in sel)
            print(f"| {mode} | {w} | {statistics.median(r['value'] for r in sel):.9f} | {min(lost):.4f} - {max(lost):.4f} | "
                  f"{ok} з {len(sel)} | {statistics.median(r['wall_s'] for r in sel):.3f} |")
    finish(out, {"experiment": "shared-sum", "host": host_info(),
                 "params": {"n": args.n, "batch": args.batch, "repeats": args.repeats}, "rows": rows, "checks": checks})


# --- Д2.6 -----------------------------------------------------------------------------------


def cancel(api: Api, args: argparse.Namespace, out: Path) -> None:
    rows = []
    for rep in range(1, args.repeats + 1):
        status, headers, job = api.call("POST", "/v1/compute", {"a": 0, "b": 16, "n": args.n, "workers": args.workers,
                                                                 "async": True})
        if status != 202:
            raise SystemExit(f"async POST -> {status} {job}")
        url = headers.get("Location") or headers.get("location")
        started = time.perf_counter()
        while True:
            _, _, state = api.call("GET", url)
            if state["active_parts"] == args.workers or time.perf_counter() - started > 30:
                break
            time.sleep(0.05)
        time.sleep(args.after)
        before = state["active_parts"]
        asked = time.perf_counter()
        del_status, _, _ = api.call("DELETE", url)
        samples = []
        while True:
            _, _, state = api.call("GET", url)
            samples.append((round(time.perf_counter() - asked, 3), state["active_parts"], state["state"]))
            if (state["active_parts"] == 0 and state["state"] != "running") or time.perf_counter() - asked > 5:
                break
            time.sleep(0.02)
        zero_after = next(t for t, active, _ in samples if active == 0) if any(a == 0 for _, a, _ in samples) else None
        rows.append({"rep": rep, "active_before": before, "delete_status": del_status, "zero_after_s": zero_after,
                     "final_state": state["state"], "result_is_null": state["result"] is None, "samples": len(samples)})
        print(f"  повтор {rep}: активних частин до скасування {before}, нуль через {zero_after} с, стан {state['state']}",
              flush=True)
    save(out, "runs.csv", rows)
    checks = {
        "all_parts_were_running": all(r["active_before"] == args.workers for r in rows),
        "delete_202": all(r["delete_status"] == 202 for r in rows),
        "zero_active_within_1s": all(r["zero_after_s"] is not None and r["zero_after_s"] <= 1.0 for r in rows),
        "state_cancelled_no_result": all(r["final_state"] == "cancelled" and r["result_is_null"] for r in rows),
    }
    print("\nД2.6 - скасування асинхронного розрахунку")
    print("| Повтор | Активних частин до DELETE | DELETE | Активних 0 через, с | Стан | Результат |\n|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['rep']} | {r['active_before']} | {r['delete_status']} | {r['zero_after_s']} | {r['final_state']} | "
              f"{'немає' if r['result_is_null'] else 'є'} |")
    finish(out, {"experiment": "cancel", "host": host_info(),
                 "params": {"n": args.n, "workers": args.workers, "repeats": args.repeats, "cancel_after_s": args.after},
                 "rows": rows, "checks": checks})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", default="http://localhost:8000")
    parser.add_argument("--token", default="dev-token")
    parser.add_argument("--out", default="results/lr2")
    sub = parser.add_subparsers(dest="experiment", required=True)

    p = sub.add_parser("accuracy", help="О2.1, О2.2, Д2.4")
    p.add_argument("--n", type=int, default=1_000_000, help="n для перевірки 1, 2, 4 процесів (О2.1)")
    p.add_argument("--n-test", type=int, default=1000, help="n для порядку збіжності midpoint і trapezoid (О2.2)")
    p.add_argument("--n-test-simpson", type=int, default=100, help="n для порядку збіжності Сімпсона (О2.2)")
    p.add_argument("--n-sum", type=int, default=10_000_000, help="n для порівняння порядку сумування (Д2.4)")

    p = sub.add_parser("speedup", help="О2.3")
    p.add_argument("--label", default="baseline", help="назва серії, наприклад baseline, profile, warm")
    p.add_argument("--n", type=int, default=40_000_000, help="обсяг роботи: T_1 має бути не менше 1 с")
    p.add_argument("--workers", default="1,2,4")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--method", default="midpoint")
    p.add_argument("--pool", default="fresh", choices=["fresh", "warm"])
    p.add_argument("--parts-per-worker", type=int, default=0, help="частин на процес (0 - одна, статичний поділ)")
    p.add_argument("--profile", action="store_true", help="cProfile у частинах; час із профайлером не для таблиці")

    p = sub.add_parser("shared-sum", help="О2.4")
    p.add_argument("--n", type=int, default=4_000_000)
    p.add_argument("--batch", type=int, default=100)
    p.add_argument("--repeats", type=int, default=3)

    p = sub.add_parser("cancel", help="Д2.6")
    p.add_argument("--n", type=int, default=200_000_000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--after", type=float, default=0.5, help="скільки секунд рахувати перед скасуванням")

    args = parser.parse_args()
    name = args.experiment if args.experiment != "speedup" else f"speedup-{args.label}"
    out = (ROOT / args.out / name) if not Path(args.out).is_absolute() else Path(args.out) / name
    out.mkdir(parents=True, exist_ok=True)
    api = Api(args.base, args.token)
    {"accuracy": accuracy, "speedup": speedup, "shared-sum": shared_sum, "cancel": cancel}[args.experiment](api, args, out)


if __name__ == "__main__":
    main()
