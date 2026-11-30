-- О1.1. ЗАГЛУШКА для локальної перевірки О1.3/О1.5 (повну версію пункту О1.1 робить Катерина).
-- Ресурс картки C27 - потужність поверху (floor_power) і запити на запуск циклу (cycle_start).
-- Ідентифікатори cycle_id, machine_id, floor_id - ті самі, що в частині Web (таблиці cycle, machine, floor).
-- Без CHECK (used_w <= limit_w): дослід О1.4 без синхронізації має показати порушення інваріанта.

CREATE TABLE floor_power (
  floor_id bigint PRIMARY KEY,
  limit_w  integer NOT NULL CHECK (limit_w > 0),
  used_w   integer NOT NULL DEFAULT 0 CHECK (used_w >= 0)
);

CREATE TABLE cycle_start (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  cycle_id    bigint NOT NULL UNIQUE,
  machine_id  bigint NOT NULL,
  floor_id    bigint NOT NULL REFERENCES floor_power (floor_id),
  power_w     integer NOT NULL CHECK (power_w > 0),
  state       text NOT NULL DEFAULT 'queued'
              CHECK (state IN ('queued', 'processing', 'done', 'rejected', 'failed')),
  reason      text,
  received_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);

CREATE INDEX cycle_start_state ON cycle_start (state);
