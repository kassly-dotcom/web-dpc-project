"""О4.1. Відтворювана історія циклів пральні C27 у Parquet."""

import argparse
import json
import math
import platform
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

DORMS = 20
MACHINES = 20
SLOTS = 10
HOT_DORM = 1

SCHEMA = pa.schema([
    ("cycle_id", pa.string()),
    ("dorm", pa.int64()),
    ("floor_id", pa.int64()),
    ("machine_id", pa.int64()),
    ("start", pa.timestamp("us", tz="UTC")),
    ("minutes", pa.int64()),
])


def generate(root, rows, seed):
    root = Path(root)
    manifest = root / "dataset.json"

    if manifest.exists():
        saved = json.loads(manifest.read_text())
        if saved["rows"] != rows or saved["seed"] != seed:
            raise ValueError("Choose another output directory")
        print(json.dumps(saved, indent=2))
        return

    rng = random.Random(seed)

    hot_rows = rows * 2 // 5
    dorms = [HOT_DORM] * hot_rows
    dorms.extend(2 + i % (DORMS - 1) for i in range(rows - hot_rows))
    rng.shuffle(dorms)

    counts = Counter(dorms)
    days = max(30, math.ceil(max(counts.values()) / (MACHINES * SLOTS)))

    slots = {
        dorm: iter(rng.sample(
            range(days * MACHINES * SLOTS),
            count
        ))
        for dorm, count in counts.items()
    }

    history = root / "history"
    dim = root / "dorms"
    history.mkdir(parents=True, exist_ok=True)
    dim.mkdir(parents=True, exist_ok=True)

    reference = [
        {
            "dorm": dorm,
            "name": f"Гуртожиток {dorm}",
            "machine_count": MACHINES,
            "observation_days": days,
        }
        for dorm in range(1, DORMS + 1)
    ]

    pq.write_table(
        pa.Table.from_pylist(reference),
        dim / "dorms.parquet"
    )

    origin = datetime(2026, 1, 1, 8, tzinfo=timezone.utc)

    batch = []
    part = 0

    for i, dorm in enumerate(dorms):
        slot = next(slots[dorm])

        day, remainder = divmod(slot, MACHINES * SLOTS)
        machine, hour_slot = divmod(remainder, SLOTS)

        start = origin + timedelta(
            days=day,
            minutes=hour_slot * 90 + rng.randint(0, 15),
        )

        batch.append({
            "cycle_id": f"lr4-{i:09d}",
            "dorm": dorm,
            "floor_id": (dorm - 1) * 2 + machine // 10 + 1,
            "machine_id": (dorm - 1) * MACHINES + machine + 1,
            "start": start,
            "minutes": rng.choice([25, 30, 45, 60]),
        })

        if len(batch) == 25000 or i == rows - 1:
            pq.write_table(
                pa.Table.from_pylist(batch, schema=SCHEMA),
                history / f"part-{part:05d}.parquet",
            )

            batch.clear()
            part += 1

    actual_rows = 0
    actual_hot = 0

    for file in sorted(history.glob("*.parquet")):
        table = pq.read_table(file, columns=["dorm"])
        actual_rows += table.num_rows
        actual_hot += table.column("dorm").to_pylist().count(HOT_DORM)

    size = sum(
        file.stat().st_size
        for file in root.rglob("*.parquet")
    )

    result = {
        "rows": actual_rows,
        "dorms": DORMS,
        "seed": seed,
        "hot_key": HOT_DORM,
        "hot_rows": actual_hot,
        "hot_share": actual_hot / actual_rows,
        "parquet_bytes": size,
        "parquet_mib": round(size / 1024**2, 3),
        "observation_days": days,
        "python_version": platform.python_version(),
        "pyarrow_version": pa.__version__,
    }

    assert actual_rows == rows
    assert actual_hot == hot_rows

    manifest.write_text(
        json.dumps(result, indent=2) + "\n"
    )

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--seed", type=int, default=27)
    args = parser.parse_args()

    if args.rows < 1:
        parser.error("--rows must be positive")

    generate(args.out, args.rows, args.seed)
