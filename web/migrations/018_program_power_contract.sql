-- О6.1, крок 6 «скорочення». Сервіс web-migrate цей файл сам НЕ застосовує (зупиняється на 017).
-- Умови: немає жодного процесу попередньої версії і
-- `python -m web.backend.backfill --check` показує 0 незаповнених рядків.
--   WEB_MIGRATE_TO=018 docker compose run --rm web-migrate
-- Після цього кроку попередня версія не може створити цикл (не пише program_power_w).
-- Якщо незаповнені рядки є, VALIDATE завершиться помилкою і файл відкотиться цілком.

SET LOCAL lock_timeout = '3s';

ALTER TABLE cycle ADD CONSTRAINT cycle_program_power_present
    CHECK (program_power_w IS NOT NULL) NOT VALID;
ALTER TABLE cycle VALIDATE CONSTRAINT cycle_program_power_present;
ALTER TABLE cycle ALTER COLUMN program_power_w SET NOT NULL;  -- спирається на перевірене обмеження
ALTER TABLE cycle DROP CONSTRAINT cycle_program_power_present;
