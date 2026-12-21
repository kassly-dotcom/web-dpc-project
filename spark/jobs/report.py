"""ЛР4 C27: пакетний звіт завантаження пральних машин."""

import argparse
import json
import os
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F


def session(mode, partitions):
    return (
        SparkSession.builder
        .appName(f"laundry-report-{mode}-p{partitions}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.sql.adaptive.enabled", mode == "aqe")
        .config("spark.sql.adaptive.skewJoin.enabled", True)
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", 2)
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", 262144)
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", 262144)
        .config("spark.sql.adaptive.coalescePartitions.enabled", False)
        .config("spark.sql.autoBroadcastJoinThreshold", -1)
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", -1)
        .config("spark.sql.files.maxPartitionBytes", 4194304)
        .getOrCreate()
    )


def build(facts, dim, mode, spark):
    if mode == "salt":
        facts = facts.withColumn(
            "salt",
            F.pmod(F.xxhash64("cycle_id"), F.lit(8)).cast("int")
        )

        salts = spark.range(8).select(
            F.col("id").cast("int").alias("salt")
        )

        dim = dim.crossJoin(salts)

        joined = facts.hint("merge").join(
            dim.hint("merge"), ["dorm", "salt"]
        )

    elif mode == "broadcast":
        joined = facts.join(F.broadcast(dim), "dorm")

    else:
        joined = facts.hint("merge").join(
            dim.hint("merge"), "dorm"
        )

    hourly = (
        joined
        .withColumn(
            "start_min",
            F.floor(F.unix_seconds("start") / 60).cast("long")
        )
        .withColumn("end_min", F.col("start_min") + F.col("minutes"))
        .withColumn(
            "hour_index",
            F.explode(F.sequence(
                F.floor(F.col("start_min") / 60).cast("long"),
                F.floor((F.col("end_min") - 1) / 60).cast("long")
            ))
        )
        .withColumn("hour", F.pmod("hour_index", F.lit(24)).cast("int"))
        .withColumn(
            "occupied",
            F.least("end_min", (F.col("hour_index") + 1) * 60)
            - F.greatest("start_min", F.col("hour_index") * 60)
        )
    )

    keys = ["dorm", "hour", "machine_count", "observation_days"]

    if mode == "salt":
        grouped = (
            hourly.groupBy(*keys, "salt")
            .agg(
                F.count("*").alias("partial_cycles"),
                F.sum("occupied").alias("partial_minutes")
            )
            .groupBy(*keys)
            .agg(
                F.sum("partial_cycles").alias("cycles"),
                F.sum("partial_minutes").alias("busy_minutes")
            )
        )
    else:
        grouped = hourly.groupBy(*keys).agg(
            F.count("*").alias("cycles"),
            F.sum("occupied").alias("busy_minutes")
        )

    return grouped.select(
        "dorm",
        "hour",
        "cycles",
        "busy_minutes",
        (F.col("busy_minutes") / F.col("cycles"))
            .alias("mean_busy_minutes"),
        (
            F.col("busy_minutes")
            / (F.col("machine_count") * F.col("observation_days") * 60)
        ).alias("load_share"),
    )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--facts", required=True)
    parser.add_argument("--dim", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--dataset", default="small")
    parser.add_argument("--partitions", type=int, default=16)
    parser.add_argument(
        "--mode",
        choices=["baseline", "salt", "aqe", "broadcast", "shuffle"],
        default="baseline"
    )
    parser.add_argument("--pointer")

    parser.add_argument("--fault-delay-s", type=int, default=0)
    args = parser.parse_args()
    spark = session(args.mode, args.partitions)

    try:
        facts = spark.read.parquet(args.facts)
        dim = spark.read.parquet(args.dim)

        if args.fault_delay_s:
            delay = args.fault_delay_s

            def pause_partition(rows):
                time.sleep(delay)
                yield from rows

            facts = spark.createDataFrame(
                facts.rdd.mapPartitions(pause_partition),
                schema=facts.schema,
            )

        report = build(facts, dim, args.mode, spark)

        started = time.perf_counter()
        rows = [r.asDict() for r in report.collect()]
        elapsed = time.perf_counter() - started

        rows.sort(key=lambda r: (r["dorm"], r["hour"]))

        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=False)

        result = {
            "run": out.name,
            "dataset": args.dataset,
            "mode": args.mode,
            "partitions": args.partitions,
            "app_id": spark.sparkContext.applicationId,
            "compute_s": elapsed,
            "rows": rows,
        }

        (out / "report.json").write_text(
            json.dumps(result, indent=2) + "\n"
        )

        pq.write_table(
            pa.Table.from_pylist(rows),
            out / "report.parquet"
        )

        (out / "_plan.txt").write_text(
            report._jdf.queryExecution().executedPlan().toString()
        )

        if args.pointer:
            pointer = Path(args.pointer)
            pointer.parent.mkdir(parents=True, exist_ok=True)

            temporary = pointer.with_name(
                f".current-{out.name}.tmp"
            )

            temporary.write_text(json.dumps({
                "run": out.name,
                "dataset": args.dataset,
            }))

            os.replace(temporary, pointer)

        print("REPORT READY")
        print("Application:", result["app_id"])
        print("Groups:", len(rows))
        print("Compute seconds:", elapsed)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
