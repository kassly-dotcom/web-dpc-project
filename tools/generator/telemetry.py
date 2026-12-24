"""ЛР5 (DPC, картка C27): події топіка machine-telemetry, сценарії доставки й еталон панелі.

Подія:  {"event_id": "m003-1791792010000", "floor_id": 1, "machine_id": 3, "power_w": 2000,
         "event_time": "2026-10-12T08:00:10.000Z"}
  event_id   - стабільний ідентифікатор: машина й мітка часу в мілісекундах; повтор тієї самої
               події (дублікат) має той самий event_id;
  event_time - час вимірювання, UTC, ISO 8601 з Z і мілісекундами (розділ 1.5 методички).

Контрольні дані картки: кожна машина надсилає вимірювання кожні 10 с у спільні моменти часу,
неактивна машина надсилає 0. Машини - як у частині Web: поверх 1 - машини 1-10 по 2000 Вт
(ліміт 10 000 Вт), поверх 2 - машини 11 і 12 (ліміт 4000 Вт). Цикл машини: нагрівання 2000 Вт
2 хв, прання 600 Вт 3 хв, віджим 1200 Вт 1 хв; новий цикл стартує, лише якщо номінальні 2000 Вт
вміщуються в ліміт поверху - як дозволяє балансувальник DPC.

Показник панелі (вікно 1 хв, [початок, кінець), ключ floor_id): спочатку сума power_w поверху
в кожен момент, потім середнє цих сум за вікно. Подія точно на межі хвилини належить
наступному вікну.

Сценарії доставки (порядок надходження в Kafka):
  normal     - у порядку часу подій;
  duplicates - частка подій надсилається ще раз через 1-30 с після оригіналу;
  late       - частка подій надходить пізніше на 1-60 с (контролер машини - до 1 хвилини).
В кінці - подія-«такт» (floor_id 0, machine_id 0): її час просуває межу часу подій (watermark)
далеко за останнє вікно, тож усі вікна даних фіналізуються. Обробник і еталон її не враховують.

    python3 tools/generator/telemetry.py --scenario duplicates --out duplicates.jsonl --expected expected.json
"""

import argparse
import hashlib
import json
import random
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

type Event = dict[str, Any]

FLOORS = {1: {"limit_w": 10_000, "machines": list(range(1, 11))}, 2: {"limit_w": 4_000, "machines": [11, 12]}}
RATED_W = 2000
PROFILE = [(2000, 12), (600, 18), (1200, 6)]  # (Вт, кількість 10-секундних моментів): нагрівання, прання, віджим
STEP_S = 10
WINDOW_S = 60
TICK_FLOOR = 0
SCENARIOS = ("normal", "duplicates", "late")


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def seeded(seed: int, purpose: str) -> random.Random:
    digest = hashlib.blake2b(f"{seed}/{purpose}".encode(), digest_size=8).digest()
    return random.Random(int.from_bytes(digest))


@dataclass(frozen=True)
class Sent:
    """Подія та її момент надходження (секунди від початку даних)."""

    arrival_s: float
    event: Event


def telemetry(seed: int, start: datetime, minutes: int) -> list[Event]:
    """Усі вимірювання: кожна машина в кожен момент сітки 10 с, у порядку часу."""
    rnd = seeded(seed, "cycles")
    profile = [power for power, steps in PROFILE for _ in range(steps)]
    state = {m: {"left": [], "idle": rnd.randint(0, 9)} for floor in FLOORS.values() for m in floor["machines"]}
    events: list[Event] = []
    for step in range(minutes * 60 // STEP_S):
        moment = start + timedelta(seconds=step * STEP_S)
        for floor_id, floor in FLOORS.items():
            running = sum(1 for m in floor["machines"] if state[m]["left"])
            for machine in floor["machines"]:
                s = state[machine]
                if not s["left"]:
                    if s["idle"] > 0:
                        s["idle"] -= 1
                    elif (running + 1) * RATED_W <= floor["limit_w"]:
                        s["left"] = list(profile)
                        running += 1
                power = s["left"].pop(0) if s["left"] else 0
                if not s["left"] and power:
                    s["idle"] = rnd.randint(3, 18)  # 30 с - 3 хв між циклами
                ms = int(moment.timestamp() * 1000)
                events.append({"event_id": f"m{machine:03d}-{ms}", "floor_id": floor_id, "machine_id": machine,
                               "power_w": power, "event_time": iso(moment)})
    return events


def tick(start: datetime, minutes: int, after_s: int) -> Event:
    moment = start + timedelta(minutes=minutes, seconds=after_s)
    return {"event_id": f"tick-{int(moment.timestamp() * 1000)}", "floor_id": TICK_FLOOR, "machine_id": 0,
            "power_w": 0, "event_time": iso(moment)}


def deliver(events: list[Event], scenario: str, seed: int, start: datetime, *, duplicate_share: float = 0.05,
            late_share: float = 0.1, late_s: tuple[float, float] = (1, 60)) -> tuple[list[Sent], dict[str, int]]:
    """Порядок надходження: час події плюс запізнення; дублікати - ще раз через 1-30 с."""
    if scenario not in SCENARIOS:
        raise ValueError(f"scenario must be one of {SCENARIOS}")
    late_rnd, dup_rnd = seeded(seed, "late"), seeded(seed, "duplicates")
    sent: list[tuple[float, int, Event]] = []
    stats = {"events": len(events), "late": 0, "duplicates": 0}
    for event in events:
        arrival = (parse_time(event["event_time"]) - start).total_seconds()
        if scenario == "late" and late_rnd.random() < late_share:
            arrival += late_rnd.uniform(*late_s)
            stats["late"] += 1
        sent.append((arrival, len(sent), event))
        if scenario == "duplicates" and dup_rnd.random() < duplicate_share:
            sent.append((arrival + dup_rnd.uniform(1, 30), len(sent), dict(event)))
            stats["duplicates"] += 1
    sent.sort(key=lambda item: (item[0], item[1]))
    return [Sent(arrival, event) for arrival, _, event in sent], stats


def scenario_events(seed: int, start: datetime, minutes: int, scenario: str, tick_after_s: int = 180,
                    **delivery: Any) -> tuple[list[Sent], dict[str, int], list[Event]]:
    """(надіслати в цьому порядку, статистика, усі різні події без такту)."""
    events = telemetry(seed, start, minutes)
    sent, stats = deliver(events, scenario, seed, start, **delivery)
    final = tick(start, minutes, tick_after_s)
    last = sent[-1].arrival_s if sent else 0.0
    sent.append(Sent(max(last, (parse_time(final["event_time"]) - start).total_seconds()), final))
    return sent, stats, events


def window_start(event_time: str) -> datetime:
    moment = parse_time(event_time)
    return moment - timedelta(seconds=moment.second % WINDOW_S, microseconds=moment.microsecond)


def reference(events: list[Event]) -> list[dict[str, Any]]:
    """Еталон панелі за різними подіями: дублі за event_id прибрано, такт не враховано."""
    distinct = {e["event_id"]: e for e in events if e["floor_id"] != TICK_FLOOR}
    moments: dict[tuple[int, str], list[int]] = defaultdict(lambda: [0, 0])
    for e in distinct.values():
        acc = moments[(e["floor_id"], e["event_time"])]
        acc[0] += e["power_w"]
        acc[1] += 1
    windows: dict[tuple[int, datetime], list[int]] = defaultdict(list)
    counts: dict[tuple[int, datetime], int] = defaultdict(int)
    for (floor_id, moment), (total, n) in moments.items():
        key = (floor_id, window_start(moment))
        windows[key].append(total)
        counts[key] += n
    rows = []
    for (floor_id, start), totals in sorted(windows.items()):
        rows.append({"floor_id": floor_id, "window_start": iso(start), "window_end": iso(start + timedelta(seconds=WINDOW_S)),
                     "avg_power_w": sum(totals) / len(totals), "moments": len(totals), "events": counts[(floor_id, start)]})
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=27)
    parser.add_argument("--start", default="2026-10-12T08:00:00Z")
    parser.add_argument("--minutes", type=int, default=10)
    parser.add_argument("--scenario", choices=SCENARIOS, default="normal")
    parser.add_argument("--tick-after-s", type=int, default=180, help="час такту після кінця даних, с")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--expected", type=Path, help="куди записати еталон панелі (JSON)")
    args = parser.parse_args()

    sent, stats, events = scenario_events(args.seed, parse_time(args.start), args.minutes, args.scenario, args.tick_after_s)
    with args.out.open("w", encoding="utf-8", newline="\n") as out:
        for item in sent:
            out.write(json.dumps(item.event, ensure_ascii=False) + "\n")
    if args.expected:
        args.expected.write_text(json.dumps({"windows": reference(events)}, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"{args.out}: {len(sent)} lines, {stats['events']} distinct events, {stats['late']} late, "
          f"{stats['duplicates']} duplicates, 1 tick")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
