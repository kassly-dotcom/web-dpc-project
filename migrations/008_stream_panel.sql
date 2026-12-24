-- ЛР5. Результати потокової задачі (spark/jobs/stream.py) для GET /v1/panel.
-- panel_windows - фіналізовані вікна: один рядок на поверх і вікно (предметний ключ і вікно),
--   тому повторний запис того самого вікна оновлює рядок, а не додає другий (upsert, О5.4).
-- stream_batches - облік мікропакетів, які вже записали вікна: повтор мікропакета після
--   відновлення з контрольної точки бачить свій batch_id і нічого не записує вдруге.
-- stream_progress - межа часу подій (watermark) і відкинуті запізнілі рядки кожного мікропакета.

CREATE TABLE panel_windows (
  floor_id     bigint NOT NULL,
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  avg_power_w  double precision NOT NULL,
  moments      integer NOT NULL,
  events       integer NOT NULL,
  stream       text NOT NULL,
  batch_id     bigint NOT NULL,
  written_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (floor_id, window_start)
);

CREATE TABLE stream_batches (
  stream     text NOT NULL,
  batch_id   bigint NOT NULL,
  rows       integer NOT NULL,
  replays    integer NOT NULL DEFAULT 0,
  written_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (stream, batch_id)
);

CREATE TABLE stream_progress (
  stream         text NOT NULL,
  batch_id       bigint NOT NULL,
  watermark      timestamptz,
  input_rows     bigint NOT NULL,
  dropped_events bigint NOT NULL,
  operators      jsonb NOT NULL,
  watermark_s    integer NOT NULL,
  dedup          boolean NOT NULL,
  recorded_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (stream, batch_id)
);
