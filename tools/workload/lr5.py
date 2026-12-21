# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "confluent-kafka>=2.6",
# ]
# ///
"""Досліди ЛР5 (DPC, картка C27): потік machine-telemetry, вікна панелі, запізнення, відновлення.

Запуск із кореня проєкту, коли працюють сервіси (uv встановить confluent-kafka сам):

    docker compose up -d --build postgres migrate api kafka kafka-init spark-master spark-worker-1 \\
        spark-worker-2 spark-runner stream
    uv run tools/workload/lr5.py base         # О5.2: базовий набір без дублів, W = 60 с
    uv run tools/workload/lr5.py duplicates   # О5.1: дублі з усуненням і без нього
    uv run tools/workload/lr5.py lateness     # О5.3: запізнілі події, W = 10 с і W = 90 с
    uv run tools/workload/lr5.py recovery     # О5.4: відмова після запису мікропакета і kill
    uv run tools/workload/lr5.py batch        # О5.5: потік і пакетний розрахунок

Кожен запуск починається з чистого стану: потокову задачу зупинено, тему Kafka створено заново
з однією партицією (порядок подій зберігається), таблиці панелі очищено, нова назва запуску -
нова контрольна точка. Події генерує tools/generator/telemetry.py (seed 27, 10 хв даних) і
надсилає цей сценарій з прискоренням --speed (типово 10: хвилина часу подій - 6 с). Результати
- у results/lr5/<дослід>/: summary.json і вікна кожного запуску; таблиці друкуються в термінал.
Код виходу 0, лише якщо всі перевірки досліду виконано.
"""

import argparse
import json
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools" / "generator"))
import telemetry  # noqa: E402

START = telemetry.parse_time("2026-10-12T08:00:00Z")
TOLERANCE = 1e-9  # середні - з явним допуском (картка C27); лічильники - точно


class Lab:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.base = args.base.rstrip("/")
        self.headers = {"Authorization": f"Bearer {args.token}", "Content-Type": "application/json"}

    # --- сервіси ---------------------------------------------------------------------------

    def compose(self, *cmd: str, env: dict[str, str] | None = None, check: bool = True) -> str:
        import os

        result = subprocess.run(["docker", "compose", *cmd], cwd=ROOT, env={**os.environ, **(env or {})},
                                capture_output=True, text=True)
        if check and result.returncode != 0:
            raise SystemExit(f"docker compose {' '.join(cmd)}: {result.stderr.strip()[-500:]}")
        return result.stdout

    def api(self, method: str, path: str) -> tuple[int, Any]:
        req = urllib.request.Request(self.base + path, method=method, headers=self.headers,
                                     data=b"{}" if method == "POST" else None)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read() or b"{}")

    def topics(self, *cmd: str, check: bool = True) -> str:
        return self.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                            "kafka:9092", *cmd, check=check)

    def stream_env(self, name: str, watermark_s: int, dedup: bool) -> dict[str, str]:
        return {"WATERMARK_SECONDS": str(watermark_s), "DEDUP": "on" if dedup else "off", "STREAM_NAME": name,
                "TRIGGER_S": str(self.args.trigger_s), "EVENTS_TOPIC": self.args.topic}

    def start_stream(self, name: str, env: dict[str, str], since: str, starts: int = 1) -> None:
        self.compose("up", "-d", "--no-deps", "stream", env=env)
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            logs = self.compose("logs", "--no-log-prefix", "--since", since, "stream", check=False)
            ready = [line for line in logs.splitlines() if '"event": "stream.query"' in line and f'"stream": "{name}"' in line]
            if len(ready) >= starts:
                return
            time.sleep(2)
        raise SystemExit(f"stream {name} did not start in 240 s; see docker compose logs stream")

    def reset(self, label: str, watermark_s: int, dedup: bool) -> tuple[str, dict[str, str], str]:
        """Чистий стан: зупинена задача, нова тема з однією партицією, порожні таблиці, нова назва."""
        name = f"{label}-{datetime.now(UTC).strftime('%H%M%S')}"
        print(f"\n[{name}] зупинка stream, нова тема {self.args.topic} (1 партиція), очищення панелі", flush=True)
        self.compose("stop", "stream")
        self.topics("--delete", "--if-exists", "--topic", self.args.topic, check=False)
        for _ in range(30):
            if self.args.topic not in self.topics("--list").split():
                break
            time.sleep(1)
        self.topics("--create", "--if-not-exists", "--topic", self.args.topic, "--partitions", "1",
                    "--replication-factor", "1")
        self.compose("exec", "-T", "postgres", "psql", "-U", "app", "-d", "app", "-q", "-c",
                     "TRUNCATE panel_windows, stream_batches, stream_progress")
        env = self.stream_env(name, watermark_s, dedup)
        since = datetime.now(UTC).isoformat()
        print(f"[{name}] запуск stream: WATERMARK_SECONDS={watermark_s}, DEDUP={env['DEDUP']}", flush=True)
        self.start_stream(name, env, since)
        return name, env, since

    # --- надсилання й очікування -----------------------------------------------------------

    def send(self, sent: list[telemetry.Sent], hooks: dict[int, Any] | None = None) -> list[float]:
        """Надсилає в порядку надходження з прискоренням speed; повертає час надсилання кожної події."""
        from confluent_kafka import Producer

        producer = Producer({"bootstrap.servers": self.args.bootstrap, "acks": "all", "enable.idempotence": True,
                             "linger.ms": 5})
        errors: list[str] = []

        def delivered(error: Any, _msg: Any) -> None:
            if error is not None:
                errors.append(str(error))

        times: list[float] = []
        t0 = time.monotonic()
        for i, item in enumerate(sent):
            delay = t0 + item.arrival_s / self.args.speed - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            if hooks and i in hooks:
                threading.Thread(target=hooks[i], daemon=True).start()
            producer.produce(self.args.topic, key=str(item.event["floor_id"]), value=json.dumps(item.event),
                             on_delivery=delivered)
            producer.poll(0)
            times.append(time.time())
        pending = producer.flush(60)
        if errors or pending:
            raise SystemExit(f"Kafka did not acknowledge every event: {errors[:3]}, pending {pending}")
        print(f"  надіслано {len(sent)} подій за {time.monotonic() - t0:.1f} с", flush=True)
        return times

    def wait_panel(self, keys: set[tuple[int, str]], timeout: float = 300) -> tuple[dict[str, Any], dict]:
        """Опитує GET /v1/panel, доки не з'являться всі вікна; запам'ятовує, коли з'явилося кожне."""
        seen: dict[tuple[int, str], float] = {}
        deadline = time.monotonic() + timeout
        panel: dict[str, Any] = {}
        while time.monotonic() < deadline:
            status, panel = self.api("GET", "/v1/panel")
            if status != 200:
                raise SystemExit(f"GET /v1/panel -> {status} {panel}")
            now = time.time()
            for w in panel["windows"]:
                seen.setdefault((w["floor_id"], w["window_start"]), now)
            if keys <= set(seen):
                return panel, seen
            time.sleep(0.5)
        print(f"  увага: за {timeout:.0f} с з'явилося {len(seen)} з {len(keys)} вікон", flush=True)
        return panel, seen

    def run(self, label: str, scenario: str, watermark_s: int, dedup: bool = True,
            fault: str | None = None) -> dict[str, Any]:
        sent, stats, events = telemetry.scenario_events(self.args.seed, START, self.args.minutes, scenario)
        reference = telemetry.reference(events)
        name, env, since = self.reset(label, watermark_s, dedup)

        hooks: dict[int, Any] = {}
        if fault == "after-write":
            def crash() -> None:
                print("  відмова: after-write - драйвер завершиться після запису наступного мікропакета", flush=True)
                self.compose("exec", "-T", "stream", "sh", "-c", "echo after-write > /data/faults/stream-crash")
            hooks[int(len(sent) * 0.4)] = crash
        elif fault == "kill":
            def kill() -> None:
                print("  відмова: docker compose kill stream, потім up -d з тією самою контрольною точкою", flush=True)
                self.compose("kill", "stream")
                time.sleep(3)
                self.compose("up", "-d", "--no-deps", "stream", env=env)
            hooks[int(len(sent) * 0.6)] = kill

        times = self.send(sent, hooks)
        panel, seen = self.wait_panel({(r["floor_id"], r["window_start"]) for r in reference})
        logs = self.compose("logs", "--no-log-prefix", "--since", since, "stream", check=False)
        starts = sum(1 for line in logs.splitlines() if '"event": "stream.query"' in line and f'"stream": "{name}"' in line)
        replayed = [json.loads(line) for line in logs.splitlines() if '"event": "stream.batch_replayed"' in line]

        # затримка: від надсилання першої події після кінця вікна до запису вікна в базу (written_at).
        # Час запису ставить PostgreSQL, тож затримка не залежить від того, коли сценарій опитав панель.
        latencies = []
        for w in panel["windows"]:
            end_s = (telemetry.parse_time(w["window_start"]) - START).total_seconds() + telemetry.WINDOW_S
            closed = next((t for item, t in zip(sent, times, strict=True) if item.arrival_s >= end_s), times[-1])
            written = telemetry.parse_time(w["written_at"]).timestamp() if w.get("written_at") else seen[
                (w["floor_id"], w["window_start"])]
            latencies.append(written - closed)

        windows = panel["windows"]
        mismatches = compare(windows, reference)
        counted = sum(w["events"] for w in windows)
        late_d = [item.arrival_s - (telemetry.parse_time(item.event["event_time"]) - START).total_seconds()
                  for item in sent if item.event["floor_id"] != telemetry.TICK_FLOOR]
        result = {
            "name": name, "scenario": scenario, "watermark_s": watermark_s, "dedup": dedup, "fault": fault,
            "speed": self.args.speed, "sent": len(sent), "distinct_events": stats["events"],
            "duplicates_sent": stats["duplicates"], "late_sent": stats["late"],
            "late_over_watermark": sum(1 for d in late_d if d > watermark_s),
            "counted_events": counted, "dropped_events": stats["events"] - counted,
            "dropped_share": (stats["events"] - counted) / stats["events"],
            "windows": len(windows), "reference_windows": len(reference), "mismatches": mismatches,
            "latency_s": {"median": statistics.median(latencies), "max": max(latencies)} if latencies else None,
            "stream": panel.get("stream"), "stream_starts": starts, "replayed_batches_log": replayed,
            "tick": sent[-1].event, "panel": windows,
        }
        print(f"  вікон {len(windows)} з {len(reference)}; розбіжностей з еталоном {len(mismatches)}; "
              f"враховано подій {counted} з {stats['events']}", flush=True)
        return result


def compare(windows: list[dict[str, Any]], reference: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Розбіжності за предметним ключем і вікном: ключі, moments і events - точно, середнє - з допуском."""
    got = {(w["floor_id"], w["window_start"]): w for w in windows}
    out = []
    for r in reference:
        key = (r["floor_id"], r["window_start"])
        w = got.get(key)
        if w is None:
            out.append({"floor_id": key[0], "window_start": key[1], "field": "missing"})
            continue
        for field in ("moments", "events"):
            if w[field] != r[field]:
                out.append({"floor_id": key[0], "window_start": key[1], "field": field, "got": w[field], "expected": r[field]})
        if abs(w["avg_power_w"] - r["avg_power_w"]) > TOLERANCE * max(1.0, abs(r["avg_power_w"])):
            out.append({"floor_id": key[0], "window_start": key[1], "field": "avg_power_w", "got": w["avg_power_w"],
                        "expected": r["avg_power_w"]})
    extra = set(got) - {(r["floor_id"], r["window_start"]) for r in reference}
    out += [{"floor_id": k[0], "window_start": k[1], "field": "extra"} for k in sorted(extra)]
    return out


def save(out: Path, summary: dict[str, Any]) -> None:
    out.mkdir(parents=True, exist_ok=True)
    summary["passed"] = all(summary["checks"].values())
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps({"checks": summary["checks"], "passed": summary["passed"]}, ensure_ascii=False, indent=2))
    print(f"Результати: {out.relative_to(ROOT)}")
    raise SystemExit(0 if summary["passed"] else 1)


def windows_table(windows: list[dict[str, Any]]) -> None:
    print("| floor_id | Вікно (UTC) | Середня сумарна потужність, Вт | Моментів | Подій | Поріг 90 %, Вт | Понад поріг |")
    print("|---|---|---|---|---|---|---|")
    for w in windows:
        print(f"| {w['floor_id']} | {w['window_start'][11:16]}-{w['window_end'][11:16]} | {w['avg_power_w']:.1f} | "
              f"{w['moments']} | {w['events']} | {w.get('threshold_w') or '-'} | {'так' if w.get('over_threshold') else 'ні'} |")


def short(run: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in run.items() if k != "panel"}


# --- досліди -------------------------------------------------------------------------------


def base(lab: Lab, out: Path) -> None:
    run = lab.run("base", "normal", lab.args.watermark)
    (out / "panel.json").parent.mkdir(parents=True, exist_ok=True)
    (out / "panel.json").write_text(json.dumps(run["panel"], ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\nО5.2 - базовий набір: {run['distinct_events']} подій, вікно 1 хв, ключ floor_id, W = {run['watermark_s']} с")
    windows_table(run["panel"])
    tick = run["tick"]
    print(f"\nПодія, що фіналізує останнє вікно: {tick['event_id']} (event_time {tick['event_time']}); "
          f"межа часу подій після неї - {run['stream']['watermark'] if run['stream'] else '-'}")
    save(out, {"experiment": "base", "run": short(run), "checks": {
        "all_windows_finalized": run["windows"] == run["reference_windows"],
        "equals_reference": not run["mismatches"],
        "over_threshold_present": any(w["over_threshold"] for w in run["panel"]),
    }})


def duplicates(lab: Lab, out: Path) -> None:
    on = lab.run("dup-on", "duplicates", lab.args.watermark, dedup=True)
    off = lab.run("dup-off", "duplicates", lab.args.watermark, dedup=False)
    print(f"\nО5.1 - {on['sent']} повідомлень: {on['distinct_events']} різних подій і {on['duplicates_sent']} дублів "
          f"(повтор через 1-30 с), W = {lab.args.watermark} с")
    print("| Усунення дублів | Вікон | Розбіжностей з еталоном | Враховано подій |\n|---|---|---|---|")
    for r in (on, off):
        print(f"| {'так' if r['dedup'] else 'ні'} | {r['windows']} | {len(r['mismatches'])} | {r['counted_events']} |")
    for m in off["mismatches"][:3]:
        print(f"  без усунення: поверх {m['floor_id']}, {m['window_start'][11:16]}: {m['field']} {m.get('got')} "
              f"замість {m.get('expected')}")
    save(out, {"experiment": "duplicates", "runs": [short(on), short(off)], "checks": {
        "dedup_equals_reference": not on["mismatches"],
        "without_dedup_result_changes": bool(off["mismatches"]),
    }})


def lateness(lab: Lab, out: Path) -> None:
    small, large = lab.args.watermarks
    lag = round(2 * lab.args.speed)  # інтервал запуску пакетів (TRIGGER_S = 2 с) у секундах часу подій
    print(f"\nО5.3 - очікування: сценарій late (10 % подій на 1-60 с пізніше). Межа водяного знака оновлюється "
          f"лише між мікропакетами (кожні ~{lag} с часу подій) і перевіряється за кінцем 10-секундного моменту, "
          f"тож відкидаються події із запізненням приблизно понад W + {lag + 10} с. З W = {small} с це частина "
          f"подій із запізненням 40-60 с; з W = {large} с - жодної. Результат з W = {large} с з'явиться пізніше "
          f"приблизно на {large - small} с часу подій.", flush=True)
    runs = [lab.run(f"late-{w}", "late", w) for w in (small, large)]
    print("\n| W, с | Запізнілих подій | Запізнення > W | Враховано | Відкинуто | Частка відкинутих | Вікон з розбіжностями "
          "| Затримка результату, с (медіана / макс.) | Те саме в часі подій, с |")
    print("|---|---|---|---|---|---|---|---|---|")
    for r in runs:
        lat = r["latency_s"]
        print(f"| {r['watermark_s']} | {r['late_sent']} | {r['late_over_watermark']} | {r['counted_events']} | "
              f"{r['dropped_events']} | {r['dropped_share'] * 100:.2f} % | {len({(m['floor_id'], m['window_start']) for m in r['mismatches']})} | "
              f"{lat['median']:.1f} / {lat['max']:.1f} | {lat['median'] * r['speed']:.0f} / {lat['max'] * r['speed']:.0f} |")
    a, b = runs
    save(out, {"experiment": "lateness", "runs": [short(r) for r in runs], "checks": {
        "same_sequence": a["sent"] == b["sent"] and a["late_sent"] == b["late_sent"],
        "smaller_watermark_drops_events": a["dropped_events"] > 0,
        "larger_watermark_keeps_all": b["dropped_events"] == 0 and not b["mismatches"],
        "larger_watermark_later_result": b["latency_s"]["median"] > a["latency_s"]["median"],
        "dropped_metric_matches_panel": (a["stream"] or {}).get("dropped_events") == a["dropped_events"],
    }})


def recovery(lab: Lab, out: Path) -> None:
    baseline_file = ROOT / "results" / "lr5" / "base" / "panel.json"
    if baseline_file.exists():
        baseline = json.loads(baseline_file.read_text(encoding="utf-8"))
        print(f"Запуск без відмови - з {baseline_file.relative_to(ROOT)}")
    else:
        baseline = lab.run("no-fault", "normal", lab.args.watermark)["panel"]
    runs = [lab.run("crash", "normal", lab.args.watermark, fault="after-write"),
            lab.run("kill", "normal", lab.args.watermark, fault="kill")]
    print("\nО5.4 - відновлення з тієї самої контрольної точки")
    print("| Відмова | Запусків задачі | Повторених мікропакетів (облік) | Вікон | Розбіжностей з еталоном | "
          "Розбіжностей із запуском без відмови |\n|---|---|---|---|---|---|")
    for r in runs:
        r["vs_baseline"] = compare(r["panel"], baseline)
        meta = r["stream"] or {}
        print(f"| {r['fault']} | {r['stream_starts']} | {meta.get('replayed_batches', 0)} | {r['windows']} | "
              f"{len(r['mismatches'])} | {len(r['vs_baseline'])} |")
    for r in runs:
        for entry in r["replayed_batches_log"]:
            print(f"  {r['fault']}: мікропакет {entry['batch_id']} повторено після відновлення - вже записаний, пропущено")
    crash, kill = runs
    save(out, {"experiment": "recovery", "runs": [short(r) for r in runs], "checks": {
        "crash_restarted_from_checkpoint": crash["stream_starts"] >= 2,
        "crash_batch_replayed_and_skipped": (crash["stream"] or {}).get("replayed_batches", 0) >= 1,
        "kill_restarted": kill["stream_starts"] >= 2,
        "equal_to_no_fault_run": not crash["vs_baseline"] and not kill["vs_baseline"],
        "equal_to_reference": not crash["mismatches"] and not kill["mismatches"],
        "one_row_per_window": crash["windows"] == crash["reference_windows"] and kill["windows"] == kill["reference_windows"],
    }})


def batch(lab: Lab, out: Path) -> None:
    run = lab.run("batch", "duplicates", lab.args.watermark)
    status, job = lab.api("POST", "/v1/panel/batch/refresh")
    if status != 202:
        raise SystemExit(f"POST /v1/panel/batch/refresh -> {status} {job}")
    print(f"  пакетний розрахунок {job['run']} запущено", flush=True)
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        time.sleep(3)
        _, result = lab.api("GET", "/v1/panel/batch")
        if result["job"].get("run") == job["run"] and result["job"].get("state") in ("done", "failed"):
            break
    if result["job"].get("state") != "done":
        raise SystemExit(f"panel batch job: {result['job']}")
    stream_rows, batch_rows = run["panel"], result["windows"]
    diff = compare(batch_rows, [{k: w[k] for k in ("floor_id", "window_start", "avg_power_w", "moments", "events")}
                                for w in stream_rows])
    print(f"\nО5.5 - сценарій duplicates (усі події в межах W = {lab.args.watermark} с), дублі прибрано за event_id в обох")
    print(f"Потік: {len(stream_rows)} вікон; пакет: {len(batch_rows)} вікон з {result['batch']['input_events']} "
          f"повідомлень ({result['batch']['distinct_events']} різних подій), {result['batch']['seconds']} с")
    print("| floor_id | Вікно | Потік, Вт | Пакет, Вт | Моментів (потік / пакет) | Подій (потік / пакет) |\n|---|---|---|---|---|---|")
    by_key = {(w["floor_id"], w["window_start"]): w for w in batch_rows}
    for w in stream_rows:
        b = by_key.get((w["floor_id"], w["window_start"]), {})
        print(f"| {w['floor_id']} | {w['window_start'][11:16]} | {w['avg_power_w']:.1f} | {b.get('avg_power_w', float('nan')):.1f} | "
              f"{w['moments']} / {b.get('moments')} | {w['events']} / {b.get('events')} |")
    (out / "batch.json").parent.mkdir(parents=True, exist_ok=True)
    (out / "batch.json").write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    save(out, {"experiment": "batch", "run": short(run), "batch": result["batch"], "differences": diff, "checks": {
        "stream_equals_reference": not run["mismatches"],
        "batch_equals_stream": not diff,
        "same_keys_and_windows": {(w["floor_id"], w["window_start"]) for w in stream_rows} == set(by_key),
    }})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("experiment", choices=["base", "duplicates", "lateness", "recovery", "batch"])
    parser.add_argument("--base", default="http://localhost:8000")
    parser.add_argument("--token", default="dev-token")
    parser.add_argument("--bootstrap", default="localhost:9095")
    parser.add_argument("--topic", default="machine-telemetry")
    parser.add_argument("--seed", type=int, default=27)
    parser.add_argument("--minutes", type=int, default=10)
    parser.add_argument("--speed", type=float, default=10, help="прискорення надсилання відносно часу подій")
    parser.add_argument("--watermark", type=int, default=60, help="допустиме запізнення, с (О5.1, О5.2, О5.4, О5.5)")
    parser.add_argument("--watermarks", type=int, nargs=2, default=[10, 90], help="два значення для О5.3, с")
    parser.add_argument("--trigger-s", type=int, default=2)
    args = parser.parse_args()
    out = ROOT / "results" / "lr5" / args.experiment
    {"base": base, "duplicates": duplicates, "lateness": lateness, "recovery": recovery, "batch": batch}[args.experiment](
        Lab(args), out)


if __name__ == "__main__":
    main()
