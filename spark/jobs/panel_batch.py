"""ЛР5, О5.5. Пакетний розрахунок панелі з тих самих подій теми Kafka за тими самими правилами.

Запускає api через spark-runner (POST /v1/panel/batch/refresh):
    {"script": "panel_batch.py", "py_files": ["panel_rules.py"],
     "args": ["--topic", "machine-telemetry", "--out", "/data/lr5/batch/runs/{run}",
              "--pointer", "/data/lr5/batch/current.json"]}
Читає тему повністю (від найперших до останніх зсувів), прибирає дублі за event_id (те саме
правило, що в потоці, але без межі часу: у пакеті всі події вже є), відкидає такт і рахує
вікна функцією panel_rules.windows. Пакетний розрахунок не має межі часу подій, тож запізнілі
події теж ураховано: з потоком він збігається, коли всі події надійшли в межах допустимого
запізнення. Результат пишеться в окремий каталог запуску, а покажчик current.json замінюється
атомарно (os.replace), тож GET /v1/panel/batch ніколи не читає напівзаписаний результат.
"""

import argparse
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import panel_rules
from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default=os.environ.get("EVENTS_TOPIC", "machine-telemetry"))
    parser.add_argument("--dedup", choices=["on", "off"], default="on")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--pointer", type=Path, required=True)
    args = parser.parse_args()

    started = time.monotonic()
    spark = (
        SparkSession.builder.appName("panel-batch")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    events = panel_rules.parse(raw).cache()
    distinct = events.dropDuplicates(["event_id"]) if args.dedup == "on" else events
    rows = sorted(
        panel_rules.data_only([row.asDict() for row in panel_rules.windows(distinct).collect()]),
        key=lambda r: (r["floor_id"], r["window_start"]),
    )
    result = {
        "topic": args.topic,
        "dedup": args.dedup,
        "input_events": events.count(),
        "distinct_events": distinct.count(),
        "computed_at": datetime.now(UTC).isoformat(),
        "seconds": round(time.monotonic() - started, 3),
        "windows": rows,
    }
    args.out.mkdir(parents=True, exist_ok=True)
    args.pointer.parent.mkdir(parents=True, exist_ok=True)
    (args.out / "panel.json").write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp = args.pointer.with_suffix(".tmp")
    tmp.write_text(json.dumps({"run": args.out.name, "path": str(args.out / "panel.json")}), encoding="utf-8")
    os.replace(tmp, args.pointer)
    print(json.dumps({"event": "panel_batch.done", "windows": len(rows), "input_events": result["input_events"]}))
    spark.stop()


if __name__ == "__main__":
    main()
