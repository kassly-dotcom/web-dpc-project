"""ЛР5: одні правила агрегування для потокової задачі (stream.py) і пакетного розрахунку (panel_batch.py).

Подія топіка machine-telemetry (картка C27):
    event_id (рядок), floor_id, machine_id, power_w (цілі), event_time (UTC, ISO 8601 з Z, мс).
Показник: вікно 1 хв [початок, кінець), ключ floor_id, середня сумарна потужність поверху -
спочатку сума power_w поверху в кожен момент (вікно 10 с, бо машини надсилають вимірювання
кожні 10 с у спільні моменти), потім середнє цих сум за хвилину. Подія точно на межі
хвилини належить наступному вікну - так працює F.window. Подія-такт (floor_id = 0) лише
просуває межу часу подій; її вікно відкидає приймач (data_only), у результат воно не входить.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("floor_id", LongType()),
        StructField("machine_id", LongType()),
        StructField("power_w", LongType()),
        StructField("event_time", StringType()),
    ]
)
WINDOW = "1 minute"
MOMENT = "10 seconds"
TICK_FLOOR = 0
ISO = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"  # час у сесії Spark - UTC (spark.sql.session.timeZone)


def parse(kafka: DataFrame) -> DataFrame:
    """Значення повідомлень Kafka (JSON) -> колонки події; event_time - мітка часу."""
    return (
        kafka.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .where(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
    )


def data_only(rows: list[dict]) -> list[dict]:
    """Результати без вікон такту. Такт відкидається вже після агрегування, у приймачі: фільтр
    floor_id <> 0 у плані запиту Spark може перенести нижче за withWatermark, і тоді такт не
    просуне межу часу подій (так і сталося під час перевірки з DEDUP=off)."""
    return [row for row in rows if row["floor_id"] != TICK_FLOOR]


def iso(column: Column) -> Column:
    return F.date_format(column, ISO)


def windows(events: DataFrame) -> DataFrame:
    """Вікна панелі: floor_id, window_start, window_end, avg_power_w, moments, events.

    Два кроки агрегування за часом події: сума за поверхом і моментом, потім середнє сум за
    хвилину. У потоці обидва оператори стану працюють у режимі append за тією самою межею
    часу подій (watermark), тож вікно видається один раз - коли його вже не буде оновлено.
    """
    moments = (
        events.groupBy("floor_id", F.window("event_time", MOMENT).alias("moment"))
        .agg(F.sum("power_w").alias("total_w"), F.count("*").alias("events"))
        .select("floor_id", F.window_time("moment").alias("moment_time"), "total_w", "events")
    )
    return (
        moments.groupBy("floor_id", F.window("moment_time", WINDOW).alias("w"))
        .agg(F.avg("total_w").alias("avg_power_w"), F.count("*").alias("moments"), F.sum("events").alias("events"))
        .select(
            "floor_id",
            iso(F.col("w.start")).alias("window_start"),
            iso(F.col("w.end")).alias("window_end"),
            "avg_power_w",
            "moments",
            "events",
        )
    )
