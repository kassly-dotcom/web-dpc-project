"""Досліди DPC ЛР6 «Координація виконавців» картки C27 (роль - балансувальник потужності поверху).

Запуск із кореня проєкту, коли стенд піднято (`docker compose up -d --build`); лише стандартна
бібліотека Python:

    python3 tools/workload/lr6.py failover     # О6.1: перехід ролі після зупинки власника (stop і kill)
    python3 tools/workload/lr6.py pause        # О6.2, О6.3: пауза власника довше TTL, захист поколінням
    python3 tools/workload/lr6.py unprotected  # О6.3: той самий сценарій без захисту (FENCING=off, поверх 4)
    python3 tools/workload/lr6.py check        # одна команда перевірки історії (GET /v1/history/check)
    python3 tools/workload/lr6.py all          # усе підряд

Результати - results/lr6/<дослід>/summary.json (і журнали координаторів). Код виходу 0 - лише
якщо всі перевірки досліду виконано.

Сценарій паузи (однаковий для pause і unprotected, відрізняються лише FENCING і поверх):
  1. обидва координатори зупинено, таблиці ЛР6 очищено; першим стартує coordinator-a - він бере
     роль і реєструє покоління; потім стартує coordinator-b і стежить за ключем;
  2. цикл C1 (слот 08:00, 2000 Вт) - A дає дозвіл, на поверсі лишається 2000 Вт;
  3. вмикається керована затримка hold_before_permit, додається цикл C2 (слот 08:10, 2000 Вт):
     A ухвалює рішення про C2, перевіряє, що роль у нього, і тримає рішення перед записом;
  4. щойно в журналі A з'являється fault.hit - docker compose pause coordinator-a на PAUSE_S (9 с,
     більше за TTL 5 с); під час паузи додається цикл C3 з раннішим слотом (07:55, 2000 Вт);
  5. оренда A минає, B бере роль, реєструє нове покоління й дає дозвіл C3 - поверх заповнено;
  6. docker compose unpause coordinator-a: A дописує дозвіл C2 зі старим поколінням.
     З захистом ресурс відхиляє його (409 stale-generation), без захисту - приймає, і сума дозволів
     поверху (6000 Вт) перевищує ліміт (4000 Вт).
"""

import argparse
import json
import re
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "results" / "lr6"
COORDINATORS = ("coordinator-a", "coordinator-b")
SLOT = "2026-12-24T{}:00Z"


def now(back_s: float = 0) -> str:
    """Час UTC для docker compose logs --since; back_s - запас на розбіжність годинників хоста й Docker."""
    moment = datetime.now(UTC) - timedelta(seconds=back_s)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def iso(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


class Lab:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.base = args.base.rstrip("/")

    # --- оточення -------------------------------------------------------------------------------
    def compose(self, *cmd: str, env: dict[str, str] | None = None, check: bool = True) -> str:
        import os

        result = subprocess.run(["docker", "compose", *cmd], cwd=ROOT, capture_output=True, text=True,
                                env={**os.environ, **(env or {})})
        if check and result.returncode != 0:
            raise SystemExit(f"docker compose {' '.join(cmd)}: {result.stderr.strip()}")
        return result.stdout

    def sql(self, statement: str) -> None:
        self.compose("exec", "-T", "postgres", "psql", "-U", "app", "-d", "app", "-v", "ON_ERROR_STOP=1",
                     "-c", statement)

    def api(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        request = urllib.request.Request(
            self.base + path, method=method, data=json.dumps(body).encode() if body is not None else None,
            headers={"Authorization": f"Bearer {self.args.token}", "Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as reply:
                return reply.status, json.loads(reply.read() or b"{}")
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read() or b"{}")

    def coordinator(self) -> dict[str, Any]:
        try:
            return self.api("GET", "/v1/coordinator")[1]
        except OSError:
            return {}

    def wait(self, what: str, test, timeout_s: float = 30, every_s: float = 0.05):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            value = test()
            if value:
                return value
            time.sleep(every_s)
        raise SystemExit(f"не дочекалися: {what} за {timeout_s} с")

    def logs(self, service: str, since: str) -> list[dict[str, Any]]:
        lines = []
        for raw in self.compose("logs", "--no-color", "--no-log-prefix", "--since", since, service).splitlines():
            raw = raw.strip()
            if raw.startswith("{"):
                try:
                    lines.append(json.loads(raw))
                except ValueError:
                    pass
        return lines

    def api_up(self, fencing: str) -> None:
        """Перезапустити api з FENCING=on|off (порівняльний режим - параметр запуску)."""
        if self.coordinator().get("fencing") == (fencing == "on"):
            return
        print(f"  перезапуск api з FENCING={fencing}", flush=True)
        self.compose("up", "-d", "--no-deps", "api", env={"FENCING": fencing})
        self.wait("api з новим FENCING", lambda: self.coordinator().get("fencing") == (fencing == "on"), 60, 0.5)

    def reset(self, owner_first: str = "coordinator-a") -> dict[str, Any]:
        """Чистий старт: координатори зупинено, таблиці ЛР6 очищено, роль бере owner_first."""
        self.compose("stop", *COORDINATORS)
        self.sql("TRUNCATE start_permit, permit_request, coordination_log, role_generation")
        self.compose("start", owner_first)
        state = self.wait(f"{owner_first} бере роль і реєструє покоління", lambda: (
            (c := self.coordinator()).get("owner") == owner_first
            and (c.get("registered") or {}).get("generation") == c.get("generation") and c))
        other = next(c for c in COORDINATORS if c != owner_first)
        self.compose("start", other)
        time.sleep(1.5)  # другий координатор запустився й стежить за ключем
        return state

    def add(self, cycle_id: int, machine_id: int, floor: int, slot: str) -> None:
        status, body = self.api("POST", "/v1/permit-requests", {
            "cycle_id": cycle_id, "machine_id": machine_id, "floor_id": floor, "power_w": 2000,
            "slot_start": SLOT.format(slot)})
        if status != 201:
            raise SystemExit(f"цикл {cycle_id}: {status} {body}")

    def permitted(self, cycle_id: int) -> dict[str, Any] | None:
        _, data = self.api("GET", "/v1/permit-requests?state=permitted")
        return next((r for r in data["requests"] if r["cycle_id"] == cycle_id), None)

    def save(self, name: str, summary: dict[str, Any]) -> None:
        out = RESULTS / name
        out.mkdir(parents=True, exist_ok=True)
        (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps({"checks": summary["checks"], "passed": summary["passed"]}, ensure_ascii=False, indent=2))
        print(f"Результати: {out.relative_to(ROOT)}", flush=True)

    # --- О6.1 -----------------------------------------------------------------------------------
    def finished_at(self, service: str) -> datetime | None:
        """Час завершення контейнера за годинником Docker (State.FinishedAt)."""
        ids = self.compose("ps", "-a", "-q", service).split()
        if not ids:
            return None
        result = subprocess.run(["docker", "inspect", "-f", "{{.State.FinishedAt}}", ids[0]],
                                capture_output=True, text=True)
        text = result.stdout.strip()
        if result.returncode != 0 or not text or text.startswith("0001"):
            return None
        return iso(re.sub(r"(\.\d{6})\d+", r"\1", text))

    def failover(self) -> bool:
        print("\nО6.1 - очікування: docker compose stop надсилає SIGTERM, координатор відкликає оренду, ключ "
              "зникає одразу, і другий координатор (watch) бере роль за частки секунди. docker compose kill "
              "завершує процес без відкликання: ключ зникає, лише коли мине оренда - від TTL мінус час від "
              f"останнього продовження до TTL ({self.args.ttl} с).", flush=True)
        started = now(back_s=1)
        self.api_up("on")
        self.reset()
        runs = []
        for mode in ("stop", "kill"):
            for i in range(self.args.repeats):
                # перед кожним повтором - є власник із зареєстрованим поколінням (попередній перехід завершено)
                before = self.wait("власник ролі з зареєстрованим поколінням", lambda: (
                    (c := self.coordinator()).get("owner")
                    and (c.get("registered") or {}).get("generation") == c.get("generation") and c), 30, 0.1)
                old, gen = before["owner"], before["generation"]
                since = now(back_s=1)
                t0 = time.monotonic()
                self.compose(mode, old)
                t_cmd = time.monotonic() - t0
                # новий власник - той, хто створив ключ ролі наново (покоління більше за старе); якщо Docker
                # встиг перезапустити зупинений координатор, роль може взяти й він
                state = self.wait("нове покоління зареєстровано", lambda gen=gen: (
                    (c := self.coordinator()).get("owner") and (c.get("generation") or 0) > gen
                    and (c.get("registered") or {}).get("generation") == c.get("generation") and c), 30, 0.02)
                t_seen = time.monotonic() - t0
                new = state["owner"]

                # Основне вимірювання - за годинником Docker (журнали й стан контейнерів - один годинник):
                # від зупинки старого власника до role.acquired і generation.registered нового. Зупинка: для
                # stop - запис coordinator.stopped (оренду щойно відкликано), для kill - State.FinishedAt.
                new_log = self.logs(new, since)
                acquired = next((e for e in new_log if e.get("event") == "role.acquired"
                                 and e.get("generation") == state["generation"]), None)
                registered = next((e for e in new_log if e.get("event") == "generation.registered"
                                   and e.get("generation") == state["generation"]), None)
                stopped = next((e for e in self.logs(old, since) if e.get("event") == "coordinator.stopped"), None)
                origin = iso(stopped["time"]) if mode == "stop" and stopped else self.finished_at(old)
                run = {"mode": mode, "run": i + 1, "old_owner": old, "old_generation": gen, "new_owner": new,
                       "new_generation": state["generation"], "origin": origin.isoformat() if origin else None,
                       "command_s": round(t_cmd, 3), "from_command_seen_s": round(t_seen, 3)}
                if origin and acquired and registered:
                    run["to_acquired_s"] = round((iso(acquired["time"]) - origin).total_seconds(), 3)
                    run["to_registered_s"] = round((iso(registered["time"]) - origin).total_seconds(), 3)
                runs.append(run)
                print(f"  {mode} #{i + 1}: {old} -> {new}, покоління {gen} -> {state['generation']}; від зупинки "
                      f"до ролі {run.get('to_acquired_s')} с, до реєстрації {run.get('to_registered_s')} с "
                      f"(від виклику docker compose {mode} - {run['from_command_seen_s']} с)", flush=True)
                self.compose("start", old)
                time.sleep(1.5)

        def stats(mode: str, field: str) -> dict[str, float] | None:
            values = [r[field] for r in runs if r["mode"] == mode and field in r]
            if not values:
                return None
            return {"median": round(statistics.median(values), 3), "min": min(values), "max": max(values)}

        fields = ("to_acquired_s", "to_registered_s", "from_command_seen_s", "command_s")
        table = {mode: {f: stats(mode, f) for f in fields} for mode in ("stop", "kill")}
        fmt = lambda v: f"{v['median']} / {v['min']} / {v['max']}" if v else "-"  # noqa: E731
        print("\n| Зупинка | Повторів | Від зупинки до ролі, с | Від зупинки до реєстрації покоління, с | "
              "Від виклику команди до нового власника в API, с | Сама команда docker compose, с |\n"
              "|---|---|---|---|---|---|")
        for mode in ("stop", "kill"):
            t = table[mode]
            print(f"| {mode} | {self.args.repeats} | {fmt(t['to_acquired_s'])} | {fmt(t['to_registered_s'])} | "
                  f"{fmt(t['from_command_seen_s'])} | {fmt(t['command_s'])} |")
        print("(медіана / мін / макс)")

        logs = {c: self.logs(c, started) for c in COORDINATORS}
        lost = [e for c in COORDINATORS for e in logs[c] if e.get("event") == "role.lost"
                and e.get("reason") in ("lease-expired", "keepalive-failed")]
        measured = all("to_registered_s" in r for r in runs)
        stop, kill = table["stop"]["to_acquired_s"], table["kill"]["to_acquired_s"]
        checks = {
            "measured_every_run": measured,
            "role_moved_every_time": all(r["new_owner"] != r["old_owner"] for r in runs),
            "generation_grows": all(r["new_generation"] > r["old_generation"] for r in runs),
            # stop не чекає на строк оренди: навіть найдовший перехід коротший за мінімальне очікування
            # оренди після kill (TTL мінус інтервал продовження TTL/3)
            "stop_without_lease_wait": bool(stop) and table["stop"]["to_registered_s"]["max"] < self.args.ttl * 2 / 3,
            "kill_waits_for_lease_expiry": bool(stop and kill) and kill["min"] > stop["max"],
            "kill_within_ttl_plus_1s": bool(kill) and kill["max"] <= self.args.ttl + 1,
        }
        summary = {"experiment": "failover",
                   "measured": "основне - за годинником Docker: від зупинки старого власника (stop - запис "
                   "coordinator.stopped, тобто оренду вже відкликано; kill - State.FinishedAt контейнера) до "
                   "role.acquired і generation.registered нового власника в його журналі; додатково - від виклику "
                   "docker compose stop|kill (годинник сценарію) до того, як GET /v1/coordinator показав нове "
                   "зареєстроване покоління (разом із часом самої команди Docker)",
                   "lease_ttl_s": self.args.ttl, "poll_s": 0.02, "runs": runs, "stats": table,
                   "unplanned_role_losses": lost, "checks": checks, "passed": all(checks.values())}
        self.save("failover", summary)
        out = RESULTS / "failover"
        for c, lines in logs.items():
            (out / f"{c}.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in lines))
        return summary["passed"]

    # --- О6.2, О6.3 -----------------------------------------------------------------------------
    def pause_scenario(self, name: str, fencing: str, floor: int) -> bool:
        protected = fencing == "on"
        print(f"\nО6.3 ({name}) - очікування: координатор A на паузі {self.args.pause} с (TTL {self.args.ttl} с) "
              "між перевіркою ролі й записом дозволу C2; B бере роль, реєструє нове покоління й дозволяє C3 "
              "(раніший слот). Після відновлення A пише C2 зі старим поколінням: "
              + ("ресурс відхиляє запис (409 stale-generation), сума дозволів поверху 4000 Вт = ліміт."
                 if protected else "без перевірки покоління запис прийнято, сума дозволів поверху 6000 Вт > "
                 "ліміту 4000 Вт, перевірка історії знаходить прийнятий запис старого покоління."), flush=True)
        since = now(back_s=1)
        self.api_up(fencing)
        start = self.reset("coordinator-a")
        old_gen = start["generation"]
        base = floor * 100
        c1, c2, c3 = base + 1, base + 2, base + 3

        self.add(c1, base + 11, floor, "08:00")
        self.wait(f"дозвіл C1 ({c1})", lambda: self.permitted(c1), 15, 0.1)

        t_arm = now(back_s=1)
        self.compose("exec", "-T", "coordinator-a", "touch", "/faults/hold_before_permit")
        self.add(c2, base + 12, floor, "08:10")
        self.wait("A ухвалив рішення про C2 і тримає його (fault.hit)", lambda: any(
            e.get("event") == "fault.hit" for e in self.logs("coordinator-a", t_arm)), 15, 0.1)
        self.compose("pause", "coordinator-a")
        t_pause = time.monotonic()
        print(f"  coordinator-a на паузі; додано C3 ({c3}) з раннішим слотом", flush=True)
        self.add(c3, base + 13, floor, "07:55")
        state = self.wait("B бере роль і реєструє покоління", lambda: (
            (c := self.coordinator()).get("owner") == "coordinator-b"
            and (c.get("registered") or {}).get("generation") == c.get("generation") and c), self.args.pause + 10)
        t_new = time.monotonic() - t_pause
        self.wait(f"дозвіл C3 ({c3}) від B", lambda: self.permitted(c3), 10, 0.1)
        rest = self.args.pause - (time.monotonic() - t_pause)
        if rest > 0:
            time.sleep(rest)
        self.compose("unpause", "coordinator-a")
        paused_s = time.monotonic() - t_pause
        print(f"  пауза {paused_s:.1f} с; B отримав роль через {t_new:.1f} с після початку паузи, "
              f"покоління {old_gen} -> {state['generation']}", flush=True)

        def a_wrote_c2() -> bool:
            _, hist = self.api("GET", "/v1/history")
            return any(e["op"] == "permit" and e["cycle_id"] == c2 and e["owner"] == "coordinator-a"
                       for e in hist["operations"])

        self.wait("A дописав дозвіл C2", a_wrote_c2, 20, 0.1)
        time.sleep(2)  # A помітив втрату ролі
        _, hist = self.api("GET", "/v1/history")
        _, check = self.api("GET", "/v1/history/check")
        logs = {c: self.logs(c, since) for c in COORDINATORS}
        a_c2 = next(e for e in hist["operations"]
                    if e["op"] == "permit" and e["cycle_id"] == c2 and e["owner"] == "coordinator-a")
        reg_b = next(e for e in hist["operations"] if e["op"] == "register" and e["owner"] == "coordinator-b"
                     and e["accepted"])
        floor_state = next(f for f in check["floors"] if f["floor_id"] == floor)

        print(f"\n| Режим | Поверх | Покоління A / B | Запис A (C2) після паузи | Сума дозволів / ліміт, Вт | "
              f"Перевірка історії |\n|---|---|---|---|---|---|\n"
              f"| FENCING={fencing} | {floor} | {old_gen} / {state['generation']} | "
              f"{'прийнято' if a_c2['accepted'] else 'відхилено (' + str(a_c2['reason']) + ')'} | "
              f"{floor_state['permitted_w']} / {floor_state['limit_w']} | ok = {check['ok']} |")

        if protected:
            checks = {
                "pause_longer_than_ttl": paused_s > self.args.ttl,
                "new_generation_greater": state["generation"] > old_gen,
                "registered_before_old_write": reg_b["seq"] < a_c2["seq"],
                "old_owner_write_rejected": not a_c2["accepted"] and a_c2["reason"] == "stale-generation",
                "invariant_kept": floor_state["permitted_w"] <= floor_state["limit_w"],
                "history_check_ok": check["ok"] is True,
            }
        else:
            checks = {
                "pause_longer_than_ttl": paused_s > self.args.ttl,
                "new_generation_greater": state["generation"] > old_gen,
                "registered_before_old_write": reg_b["seq"] < a_c2["seq"],
                "old_owner_write_accepted_without_fencing": a_c2["accepted"],
                "invariant_violated": floor_state["permitted_w"] > floor_state["limit_w"],
                "history_check_finds_it": check["ok"] is False and len(check["stale_accepted"]) >= 1,
            }
        summary = {"experiment": name, "fencing": protected, "floor_id": floor, "lease_ttl_s": self.args.ttl,
                   "pause_s": round(paused_s, 2), "new_owner_after_s": round(t_new, 2),
                   "cycles": {"C1": c1, "C2": c2, "C3": c3}, "old_generation": old_gen,
                   "new_generation": state["generation"], "old_owner_write": a_c2, "new_owner_registration": reg_b,
                   "floor": floor_state, "history_check": check, "history": hist["operations"],
                   "checks": checks, "passed": all(checks.values())}
        self.save(name, summary)
        out = RESULTS / name
        for c, lines in logs.items():
            (out / f"{c}.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in lines))

        if not protected:  # небезпечний режим лише на тестових даних: повернути захист і чистий стан
            self.api_up("on")
            self.reset("coordinator-a")
        return summary["passed"]

    def check(self) -> bool:
        _, body = self.api("GET", "/v1/history/check")
        print(json.dumps(body, ensure_ascii=False, indent=2))
        return bool(body.get("ok"))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("experiment", choices=["failover", "pause", "unprotected", "check", "all"])
    parser.add_argument("--base", default="http://localhost:8000")
    parser.add_argument("--token", default="dev-token")
    parser.add_argument("--ttl", type=int, default=5, help="LEASE_TTL_S координаторів")
    parser.add_argument("--pause", type=float, default=9, help="тривалість паузи власника, с")
    parser.add_argument("--repeats", type=int, default=5, help="повторів кожного способу зупинки (О6.1)")
    args = parser.parse_args()
    lab = Lab(args)

    ok = True
    if args.experiment in ("failover", "all"):
        ok &= lab.failover()
    if args.experiment in ("pause", "all"):
        ok &= lab.pause_scenario("pause", "on", 2)
    if args.experiment in ("unprotected", "all"):
        ok &= lab.pause_scenario("unprotected", "off", 4)
    if args.experiment == "check":
        ok &= lab.check()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
