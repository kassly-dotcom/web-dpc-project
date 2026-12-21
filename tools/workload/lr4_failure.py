"""О4.5, Д4.3: втрата executor та атомарна публікація."""

import json
import math
import os
import re
import subprocess
import time
import urllib.request
from pathlib import Path

BASE = "http://localhost:8000/v1/reports/main"
UI = "http://localhost:4040/api/v1"
TOKEN = os.getenv("API_TOKEN", "dev-token")

OUT = Path("results/lr4")
OUT.mkdir(parents=True, exist_ok=True)


def get_json(url, body=None, auth=False):
    headers = {"Content-Type": "application/json"}

    if auth:
        headers["Authorization"] = f"Bearer {TOKEN}"

    req = urllib.request.Request(
        url,
        headers=headers,
        data=None if body is None else json.dumps(body).encode(),
    )

    with urllib.request.urlopen(req, timeout=15) as response:
        return json.load(response)


def api(path="", body=None):
    return get_json(BASE + path, body, auth=True)


def compare(actual, expected):
    a = {(r["dorm"], r["hour"]): r for r in actual}
    b = {(r["dorm"], r["hour"]): r for r in expected}

    assert len(a) == len(actual)
    assert a.keys() == b.keys()

    for key in b:
        for field in ("cycles", "busy_minutes"):
            assert a[key][field] == b[key][field]

        for field in ("mean_busy_minutes", "load_share"):
            assert math.isclose(
                a[key][field], b[key][field],
                rel_tol=1e-9, abs_tol=1e-9,
            )


def wait_done(run):
    deadline = time.monotonic() + 300

    while time.monotonic() < deadline:
        response = api()
        job = response["job"]

        if job.get("run") == run:
            if job["state"] == "failed":
                raise RuntimeError(json.dumps(job, indent=2))

            if job["state"] == "done":
                assert response["report"]["run"] == run
                return response

        time.sleep(2)

    raise TimeoutError("Report did not finish")


def start(dataset, delay=0):
    return api("/refresh", {
        "dataset": dataset,
        "mode": "baseline",
        "partitions": 16,
        "fault_delay_s": delay,
    })["run"]


def find_executor():
    try:
        apps = get_json(UI + "/applications")

        for app in apps:
            app_id = app["id"]

            executors = get_json(
                UI + f"/applications/{app_id}/executors"
            )

            process_list = subprocess.check_output(
                [
                    "docker", "compose", "exec", "-T",
                    "spark-worker-1", "ps", "-eo", "pid,args"
                ],
                text=True,
            )

            for line in process_list.splitlines():
                if "CoarseGrainedExecutorBackend" not in line:
                    continue

                if f"--app-id {app_id}" not in line:
                    continue

                match = re.search(r"--executor-id (\S+)", line)

                if not match:
                    continue

                executor_id = match.group(1)
                pid = int(line.strip().split()[0])

                for executor in executors:
                    if (
                        executor["id"] == executor_id
                        and executor.get("activeTasks", 0) > 0
                    ):
                        return {
                            "app_id": app_id,
                            "executor_id": executor_id,
                            "pid": pid,
                            "active_tasks": executor["activeTasks"],
                            "worker": "spark-worker-1",
                        }

    except (OSError, ValueError, subprocess.SubprocessError):
        return None

    return None


print("Publishing initial small report...", flush=True)

old_run = start("small")
old = wait_done(old_run)

small_ref = api("/reference?dataset=small")["rows"]
large_ref = api("/reference?dataset=large")["rows"]

compare(old["rows"], small_ref)

print("Old report:", old_run, flush=True)

new_run = start("large", delay=5)

print("New report:", new_run, flush=True)

killed = None
old_reads = 0
new_reads = 0
deadline = time.monotonic() + 420

while time.monotonic() < deadline:
    snapshot = api()

    published = snapshot["report"]["run"]

    if published == old_run:
        compare(snapshot["rows"], small_ref)
        old_reads += 1

    elif published == new_run:
        compare(snapshot["rows"], large_ref)
        new_reads += 1

    else:
        raise AssertionError("Unexpected published report")

    job = snapshot["job"]

    if job.get("run") == new_run:
        if job["state"] == "failed":
            raise RuntimeError(json.dumps(job, indent=2))

        if job["state"] == "done":
            assert killed is not None, "Executor was not killed"
            assert published == new_run
            break

    if killed is None:
        executor = find_executor()

        if executor:
            print("Killing active executor:", executor, flush=True)

            subprocess.run(
                [
                    "docker", "compose", "exec", "-T",
                    executor["worker"],
                    "kill", "-9", str(executor["pid"]),
                ],
                check=True,
            )

            killed = executor
            killed["killed_at"] = time.time()

    time.sleep(1)

else:
    raise TimeoutError("Failure experiment timed out")

assert old_reads > 0
assert new_reads > 0

assert snapshot["report"]["app_id"] == killed["app_id"]

result = {
    "old_run": old_run,
    "new_run": new_run,
    "executor_lost": killed,
    "state": "done",
    "reference_match": True,
    "old_report_reads": old_reads,
    "new_report_reads": new_reads,
    "partial_reports": 0,
    "atomic_publication": True,
}

(OUT / "executor-failure.json").write_text(
    json.dumps(result, indent=2) + "\n"
)

print(json.dumps(result, indent=2))
print("O4.5 + D4.3: ALL CHECKS PASSED")
