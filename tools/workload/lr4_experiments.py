"""О4.4, Д4.1, Д4.2, Д4.4: порівняльні досліди Spark."""

import json
import math
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

BASE = "http://localhost:8000/v1/reports/main"
HISTORY = "http://localhost:18080"
TOKEN = os.getenv("API_TOKEN", "dev-token")

OUT = Path("results/lr4/experiments")
OUT.mkdir(parents=True, exist_ok=True)

EXPERIMENTS = [
    ("baseline-p16", "baseline", 16),
    ("salt-p16", "salt", 16),
    ("aqe-p16", "aqe", 16),
    ("broadcast-p16", "broadcast", 16),
    ("baseline-p8", "baseline", 8),
    ("baseline-p32", "baseline", 32),
]

HYPOTHESES = {
    "baseline": "Гарячий ключ може спричинити перекіс після shuffle join.",
    "salt": "Солення ключа має розподілити гарячий ключ між частинами.",
    "aqe": "AQE може розділити перекошені частини з'єднання.",
    "broadcast": "Розсилання малого довідника має зменшити shuffle з'єднання.",
    "partitions": "Зміна кількості частин впливає на навантаження задач і накладні витрати.",
}

(OUT / "hypotheses.json").write_text(
    json.dumps(HYPOTHESES, ensure_ascii=False, indent=2) + "\n"
)


def request(path="", body=None):
    data = None if body is None else json.dumps(body).encode()

    req = urllib.request.Request(
        BASE + path,
        data=data,
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type": "application/json",
        },
    )

    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)


def compare(actual, expected):
    a = {(r["dorm"], r["hour"]): r for r in actual}
    b = {(r["dorm"], r["hour"]): r for r in expected}

    assert len(a) == len(actual)
    assert len(b) == len(expected)
    assert a.keys() == b.keys(), "Different group keys"

    for key in b:
        for field in ("cycles", "busy_minutes"):
            assert a[key][field] == b[key][field], (key, field)

        for field in ("mean_busy_minutes", "load_share"):
            assert math.isclose(
                a[key][field], b[key][field],
                rel_tol=1e-9, abs_tol=1e-9
            ), (key, field)


def wait_report(run):
    deadline = time.monotonic() + 300

    while time.monotonic() < deadline:
        response = request()
        job = response["job"]

        if job.get("run") == run:
            if job["state"] == "failed":
                raise RuntimeError(json.dumps(job, indent=2))

            if job["state"] == "done":
                assert response["report"]["run"] == run
                return response

        time.sleep(2)

    raise TimeoutError(f"Report {run} did not finish")


def save_metrics(app_id, label):
    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:
        result = subprocess.run(
            [
                sys.executable,
                "tools/spark_stages.py",
                HISTORY,
                "--app", app_id,
                "--tasks",
            ],
            capture_output=True,
            text=True,
        )

        if result.returncode == 0:
            (OUT / f"{label}-stages.txt").write_text(result.stdout)
            return True

        time.sleep(5)

    (OUT / f"{label}-metrics-error.txt").write_text(
        result.stderr + result.stdout
    )

    return False


reference = request("/reference?dataset=large")
summary = []

for label, mode, partitions in EXPERIMENTS:
    print(f"\n===== {label} =====", flush=True)

    started = time.monotonic()

    accepted = request("/refresh", {
        "dataset": "large",
        "mode": mode,
        "partitions": partitions,
    })

    run = accepted["run"]
    response = wait_report(run)

    compare(response["rows"], reference["rows"])

    report = response["report"]

    plan = OUT / f"{label}-plan.txt"

    subprocess.run(
        [
            "docker", "compose", "cp",
            f"spark-runner:/data/lr4/reports/runs/{run}/_plan.txt",
            str(plan),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )

    text = plan.read_text()

    item = {
        "experiment": label,
        "mode": mode,
        "partitions": partitions,
        "rows": reference["input_rows"],
        "groups": len(response["rows"]),
        "run": run,
        "app_id": report["app_id"],
        "compute_s": round(report["compute_s"], 3),
        "wall_s": round(time.monotonic() - started, 3),
        "reference_match": True,
        "sort_merge_join": "SortMergeJoin" in text,
        "broadcast_join": "BroadcastHashJoin" in text,
        "exchange": "Exchange" in text,
    }

    print(json.dumps(item, indent=2), flush=True)

    item["stage_metrics_saved"] = save_metrics(
        report["app_id"], label
    )

    summary.append(item)

    (OUT / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n"
    )

print("\nALL REPORTS MATCH THE REFERENCE")

if all(item["stage_metrics_saved"] for item in summary):
    print("ALL SPARK STAGE METRICS SAVED")
else:
    print("WARNING: SOME STAGE METRICS ARE MISSING")
