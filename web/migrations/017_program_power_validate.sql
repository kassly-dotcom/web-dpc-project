-- О6.1, крок 1 (продовження). Перевірка обмежень 016 для наявних рядків - окремою транзакцією:
-- VALIDATE не блокує читання й запис у таблицю cycle.

ALTER TABLE cycle VALIDATE CONSTRAINT cycle_program_check;
ALTER TABLE cycle VALIDATE CONSTRAINT cycle_program_power_positive;
