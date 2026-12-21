"""ЛР5. Потокова задача: machine-telemetry -> фіналізовані вікна панелі в PostgreSQL.

Сервіс stream у compose.yaml. Подія, вікна й показник - panel_rules.py (ті самі правила, що й у
пакетному розрахунку panel_batch.py). Параметри (змінні середовища):
  EVENTS_TOPIC       тема Kafka (machine-telemetry);
  WATERMARK_SECONDS  допустиме запізнення (watermark delay), с - типово 60, бо контролер машини
                     надсилає дані до 1 хвилини пізніше (картка C27);
  DEDUP              on - прибирати дублі за event_id у межах допустимого запізнення (О5.1), off - ні;
  STREAM_NAME        назва запуску: контрольна точка /data/checkpoints/<STREAM_NAME> і позначка рядків;
  TRIGGER_S          період мікропакетів, с.

Режим append видає вікно один раз - коли межа часу подій (watermark) пройшла його кінець і
вікно вже не оновлюється. foreachBatch записує ці вікна ідемпотентно (О5.4): в одній транзакції
- облік мікропакета (stream, batch_id) і вставлення або оновлення (upsert) за (floor_id,
window_start). Spark повторює мікропакет після відновлення, якщо встиг записати його зсуви,
але не позначку про завершення (commit) у контрольній точці; такий повтор бачить свій batch_id
в обліку й нічого не записує вдруге.

Керована відмова (О5.4): файл /data/faults/stream-crash із вмістом after-write - процес драйвера
завершується одразу після транзакції наступного непорожнього мікропакета, до позначки
commit у контрольній точці. Сервіс перезапускається (restart: unless-stopped) з тієї самої
контрольної точки:
    docker compose exec stream sh -c 'echo after-write > /data/faults/stream-crash'
Або завершення ззовні: docker compose kill stream && docker compose up -d stream
"""

import json
import os
from datetime import UTC, datetime
from pathlib import Path

import panel_rules
import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery, StreamingQueryListener

TOPIC = os.environ.get("EVENTS_TOPIC", "machine-telemetry")
WATERMARK_S = int(os.environ.get("WATERMARK_SECONDS", "60"))
DEDUP = os.environ.get("DEDUP", "on") == "on"
NAME = os.environ.get("STREAM_NAME", "main")
TRIGGER_S = int(os.environ.get("TRIGGER_S", "2"))
CHECKPOINT = f"{os.environ.get('CHECKPOINT_ROOT', '/data/checkpoints')}/{NAME}"
FAULT = Path(os.environ.get("STREAM_FAULT_FILE", "/data/faults/stream-crash"))
DATABASE_URL = os.environ["DATABASE_URL"]


def log(event: str, **fields: object) -> None:
    print(json.dumps({"ts": datetime.now(UTC).isoformat(), "event": event, "stream": NAME, **fields}), flush=True)


def fault() -> str | None:
    try:
        return FAULT.read_text().strip() or None
    except OSError:
        return None


def write_batch(batch: DataFrame, batch_id: int) -> None:
    """Приймач foreachBatch: облік мікропакета й upsert вікон в одній транзакції."""
    rows = panel_rules.data_only([row.asDict() for row in batch.collect()])
    if not rows:
        return  # порожній мікропакет нічого не змінює, і його повтор теж
    if fault() == "before-write":
        FAULT.unlink(missing_ok=True)
        log("stream.fault", when="before-write", batch_id=batch_id)
        os._exit(3)

    with psycopg.connect(DATABASE_URL) as conn, conn.transaction():
        replays = conn.execute(
            """INSERT INTO stream_batches (stream, batch_id, rows) VALUES (%s, %s, %s)
               ON CONFLICT (stream, batch_id) DO UPDATE SET replays = stream_batches.replays + 1
               RETURNING replays""",
            (NAME, batch_id, len(rows)),
        ).fetchone()[0]
        if replays:
            log("stream.batch_replayed", batch_id=batch_id, rows=len(rows), replays=replays)
        else:
            for row in rows:
                conn.execute(
                    """INSERT INTO panel_windows
                         (floor_id, window_start, window_end, avg_power_w, moments, events, stream, batch_id)
                       VALUES (%(floor_id)s, %(window_start)s, %(window_end)s, %(avg_power_w)s, %(moments)s,
                               %(events)s, %(stream)s, %(batch_id)s)
                       ON CONFLICT (floor_id, window_start) DO UPDATE SET
                         window_end = EXCLUDED.window_end, avg_power_w = EXCLUDED.avg_power_w,
                         moments = EXCLUDED.moments, events = EXCLUDED.events,
                         stream = EXCLUDED.stream, batch_id = EXCLUDED.batch_id, written_at = now()""",
                    {**row, "stream": NAME, "batch_id": batch_id},
                )
            log("stream.batch_written", batch_id=batch_id, rows=len(rows))

    if fault() == "after-write":
        FAULT.unlink(missing_ok=True)
        log("stream.fault", when="after-write", batch_id=batch_id)
        os._exit(3)  # транзакція вже записана, позначки commit у контрольній точці ще немає


class Progress(StreamingQueryListener):
    """Межа часу подій і відкинуті запізнілі події кожного мікропакета - у stream_progress.

    Оператори стану в прогресі йдуть від кінця плану: [вікно хвилини, момент 10 с, усунення дублів].
    Події входять в усі, крім першого (він агрегує вже суми моментів), тож відкинуті межею часу
    події - сума numRowsDroppedByWatermark решти операторів.
    """

    def onQueryStarted(self, event) -> None:
        log("stream.started", id=str(event.id), checkpoint=CHECKPOINT, watermark_s=WATERMARK_S, dedup=DEDUP)

    def onQueryProgress(self, event) -> None:
        p = event.progress
        watermark = (p.eventTime or {}).get("watermark")
        operators = [
            {"operator": op.operatorName, "rows": op.numRowsTotal, "dropped_by_watermark": op.numRowsDroppedByWatermark}
            for op in p.stateOperators
        ]
        try:
            with psycopg.connect(DATABASE_URL) as conn:
                conn.execute(
                    """INSERT INTO stream_progress
                         (stream, batch_id, watermark, input_rows, dropped_events, operators, watermark_s, dedup)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (stream, batch_id) DO UPDATE SET watermark = EXCLUDED.watermark,
                         input_rows = EXCLUDED.input_rows, dropped_events = EXCLUDED.dropped_events,
                         operators = EXCLUDED.operators, recorded_at = now()""",
                    (NAME, p.batchId, watermark, p.numInputRows,
                     sum(op["dropped_by_watermark"] for op in operators[1:]),
                     json.dumps(operators), WATERMARK_S, DEDUP),
                )
        except psycopg.Error as exc:
            log("stream.progress_not_saved", batch_id=p.batchId, error=type(exc).__name__)

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        log("stream.terminated", exception=event.exception)


def session() -> SparkSession:
    spark = (
        SparkSession.builder.appName(f"stream-{NAME}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.streams.addListener(Progress())
    return spark


def start(raw: DataFrame) -> StreamingQuery:
    """raw - потік із колонкою value (JSON події): тема Kafka в сервісі, файли в локальній перевірці."""
    events = panel_rules.parse(raw).withWatermark("event_time", f"{WATERMARK_S} seconds")
    if DEDUP:
        # О5.1: дубль - подія з тим самим event_id; стан дублів тримається лише в межах допустимого
        # запізнення, далі межа часу подій його очищає, тож стан не росте безмежно.
        events = events.dropDuplicatesWithinWatermark(["event_id"])
    query = (
        panel_rules.windows(events)
        .writeStream.outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=f"{TRIGGER_S} seconds")
        .foreachBatch(write_batch)
        .start()
    )
    log("stream.query", topic=TOPIC, watermark_s=WATERMARK_S, dedup=DEDUP, trigger_s=TRIGGER_S)
    return query


def main() -> None:
    spark = session()
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    start(raw).awaitTermination()


if __name__ == "__main__":
    main()
