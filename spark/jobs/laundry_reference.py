"""О4.3. Незалежний еталон пакетного звіту C27 без Spark."""

import argparse
import json
from collections import defaultdict
from datetime import timedelta
from pathlib import Path

import pyarrow.parquet as pq

TOLERANCE = 1e-9


def hour_segments(start, minutes):
    current = start
    remaining = minutes

    while remaining:
        occupied = min(remaining, 60 - current.minute)

        yield current.hour, occupied

        current += timedelta(minutes=occupied)
        remaining -= occupied


def calculate(root):
    root = Path(root)

    dim = pq.read_table(root / "dorms").to_pylist()
    dorms = {row["dorm"]: row for row in dim}

    groups = defaultdict(lambda: [0, 0])
    input_rows = 0
    input_minutes = 0

    for path in sorted((root / "history").glob("*.parquet")):
        for batch in pq.ParquetFile(path).iter_batches(
            batch_size=10000,
            columns=["dorm", "start", "minutes"],
        ):
            for row in batch.to_pylist():
                input_rows += 1
                input_minutes += row["minutes"]

                for hour, occupied in hour_segments(
                    row["start"], row["minutes"]
                ):
                    key = (row["dorm"], hour)

                    groups[key][0] += 1
                    groups[key][1] += occupied

    result = []

    for (dorm, hour), (cycles, busy_minutes) in sorted(groups.items()):
        capacity = (
            dorms[dorm]["machine_count"]
            * dorms[dorm]["observation_days"]
            * 60
        )

        result.append({
            "dorm": dorm,
            "hour": hour,
            "cycles": cycles,
            "busy_minutes": busy_minutes,
            "mean_busy_minutes": busy_minutes / cycles,
            "load_share": busy_minutes / capacity,
        })

    assert sum(row["busy_minutes"] for row in result) == input_minutes
    assert all(0 <= row["load_share"] <= 1 for row in result)

    return {
        "rows": result,
        "input_rows": input_rows,
        "input_minutes": input_minutes,
        "tolerance": TOLERANCE,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True)
    args = parser.parse_args()

    root = Path(args.data)
    result = calculate(root)

    temporary = root / "reference.tmp"
    temporary.write_text(
        json.dumps(result, indent=2) + "\n"
    )
    temporary.replace(root / "reference.json")

    print("REFERENCE READY")
    print("Input rows:", result["input_rows"])
    print("Input minutes:", result["input_minutes"])
    print("Report groups:", len(result["rows"]))
    print("Tolerance:", result["tolerance"])
