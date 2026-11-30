-- О1.5. Позначки часу запиту на запуск циклу.
-- *_at - календарний час (UTC) для пошуку в журналі й базі.
-- *_ms - інтервали, виміряні монотонним годинником (time.perf_counter) в одному процесі api.
--   queue_wait_ms    = started  - received   (очікування в черзі)
--   processing_ms    = finished - started    (оброблення: оплата + запуск циклу)
--   delivery_wait_ms = delivered - finished  (результат готовий, але ще ніхто не прочитав)
-- delivered_at встановлюється лише під час першого GET кінцевого стану, до цього - NULL.

ALTER TABLE cycle_start
  ADD COLUMN started_at       timestamptz,
  ADD COLUMN delivered_at     timestamptz,
  ADD COLUMN queue_wait_ms    numeric(10, 1),
  ADD COLUMN processing_ms    numeric(10, 1),
  ADD COLUMN delivery_wait_ms numeric(10, 1);
