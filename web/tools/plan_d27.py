"""Д2.7. План запиту списку О1.5 до й після індексу (EXPLAIN (ANALYZE, BUFFERS)).

Окрема база laundry_plan у тому самому контейнері web-postgres (демодані не змінюються):
схема з міграцій БЕЗ 003_cycle_list_index.sql, 1000 студентів і 100 000 циклів, ANALYZE,
план першої й наступної сторінки списку; потім міграція 003 (індекс), ANALYZE і ті самі плани.
Послідовне сканування НЕ вимикається: планувальник сам обирає шлях на тих самих даних.

    python web/tools/plan_d27.py            # результати - web/results/d27-plan/
"""

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS = ROOT / "web" / "migrations"
OUT = ROOT / "web" / "results" / "d27-plan"
DB = "laundry_plan"
CYCLES = 100_000
USERS = 1000
USER = 42  # користувач, чий список читаємо (~100 циклів)

GENERATE = f"""
INSERT INTO users (name, role) SELECT 'Student ' || g, 'student' FROM generate_series(1, {USERS}) AS g;
INSERT INTO floor (limit_w) VALUES (10000);
INSERT INTO machine (floor_id, kind, power_w)
SELECT 1, CASE WHEN g <= 6 THEN 'washer' ELSE 'dryer' END, 2000 FROM generate_series(1, 10) AS g;
-- Завершені в минулому цикли (expired / cancelled): унікальний індекс активних циклів не заважає.
-- Кожні 7 циклів мають однаковий created_at - перевірка, що порядок (created_at, id) повний.
INSERT INTO cycle (user_id, machine_id, program, duration_min, status, version, price_kopecks,
                   created_at, expires_at)
SELECT 1 + (g * 7919) % {USERS},
       1 + g % 10,
       CASE WHEN 1 + g % 10 <= 6 THEN 'standard_wash' ELSE 'standard_dry' END,
       CASE WHEN 1 + g % 10 <= 6 THEN 60 ELSE 45 END,
       CASE WHEN g % 3 = 0 THEN 'cancelled' ELSE 'expired' END,
       2,
       CASE WHEN 1 + g % 10 <= 6 THEN 5000 ELSE 4000 END,
       t, t + interval '10 minutes'
FROM generate_series(1, {CYCLES}) AS g,
     LATERAL (SELECT timestamptz '2026-09-01 08:00+00' + ((g / 7) * interval '5 minutes') AS t) AS ts;
ANALYZE;
"""

# Ті самі запити, що в web/backend/cycles.py (FIRST_PAGE_SQL, NEXT_PAGE_SQL), limit 20 + 1.
COLUMNS = ("id, machine_id, program, duration_min, status, version, price_kopecks, "
           "created_at, expires_at, started_at, finished_at")
FIRST = f"SELECT {COLUMNS} FROM cycle WHERE user_id = {USER} ORDER BY created_at DESC, id DESC LIMIT 21"
NEXT = (f"SELECT {COLUMNS} FROM cycle WHERE user_id = {USER} AND (created_at, id) < "
        f"((SELECT created_at FROM cycle WHERE user_id = {USER} ORDER BY created_at DESC, id DESC OFFSET 20 LIMIT 1), "
        f"(SELECT id FROM cycle WHERE user_id = {USER} ORDER BY created_at DESC, id DESC OFFSET 20 LIMIT 1)) "
        f"ORDER BY created_at DESC, id DESC LIMIT 21")


def psql(database, sql_text=None, file=None):
    args = ["docker", "compose", "exec", "-T", "web-postgres", "psql", "-U", "app", "-d", database,
            "-v", "ON_ERROR_STOP=1", "-X", "-q"]
    stdin = None
    if file is not None:
        args += ["-f", "-"]
        stdin = file.read_text(encoding="utf-8")
    else:
        args += ["-c", sql_text]
    out = subprocess.run(args, cwd=ROOT, input=stdin, capture_output=True, text=True, encoding="utf-8")
    if out.returncode != 0:
        raise SystemExit(out.stderr)
    return out.stdout


def explain(query):
    text = psql(DB, f"EXPLAIN (ANALYZE, BUFFERS) {query}")
    first_node = next(line.strip().lstrip("-> ").split("  (")[0] for line in text.splitlines()
                      if "(cost=" in line and "Limit" not in line)
    time_ms = float(re.search(r"Execution Time: ([\d.]+) ms", text).group(1))
    buffers = sum(int(n) for n in re.findall(r"shared hit=(\d+)", text.split("Planning")[0])[:1]) or None
    reads = re.search(r"Buffers: shared hit=(\d+)(?: read=(\d+))?", text)
    return text, {"node": first_node, "execution_ms": time_ms,
                  "shared_hit": int(reads.group(1)) if reads else buffers,
                  "shared_read": int(reads.group(2) or 0) if reads else 0}


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    OUT.mkdir(parents=True, exist_ok=True)
    psql("laundry_web", f"DROP DATABASE IF EXISTS {DB}")
    psql("laundry_web", f"CREATE DATABASE {DB}")
    for name in ["001_create_schema.sql", "004_idempotency_key.sql", "005_rate_limit.sql", "006_more_programs.sql"]:
        psql(DB, file=MIGRATIONS / name)
    psql(DB, GENERATE)
    rows = psql(DB, f"SELECT count(*), count(*) FILTER (WHERE user_id = {USER}) FROM cycle").split("\n")[2].split("|")

    summary = {"cycles": int(rows[0]), "cycles_of_user": int(rows[1]), "user": USER}
    for stage in ("before", "after"):
        if stage == "after":
            psql(DB, file=MIGRATIONS / "003_cycle_list_index.sql")
            psql(DB, "ANALYZE cycle")
        for page, query in (("first_page", FIRST), ("next_page", NEXT)):
            text, facts = explain(query)
            (OUT / f"{stage}_{page}.txt").write_text(f"{query};\n\n{text}", encoding="utf-8")
            summary[f"{stage}_{page}"] = facts
    (OUT / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    psql("laundry_web", f"DROP DATABASE IF EXISTS {DB}")

    print(f"циклів: {summary['cycles']}, з них користувача {USER}: {summary['cycles_of_user']}")
    for page in ("first_page", "next_page"):
        b, a = summary[f"before_{page}"], summary[f"after_{page}"]
        print(f"{page}: до - {b['node']}, {b['execution_ms']} мс, буферів {b['shared_hit'] + b['shared_read']}; "
              f"після - {a['node']}, {a['execution_ms']} мс, буферів {a['shared_hit'] + a['shared_read']}")
    print(f"плани - {OUT}")


if __name__ == "__main__":
    main()
