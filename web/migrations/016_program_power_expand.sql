-- О6.1, крок 1 «розширення». Програми різної потужності й тривалості (картка C27, розд. 6).
-- Усе сумісне з попередньою версією сервера: колонка необов'язкова й без DEFAULT (зміна лише
-- опису таблиці), старий код її не читає й не пише.
-- Назва не power_w: operations.py попередньої версії читає SELECT c.*, ..., m.power_w, і друга
-- колонка power_w у таблиці cycle зламала б йому запуск циклу.

SET LOCAL lock_timeout = '3s';

ALTER TABLE cycle ADD COLUMN program_power_w INTEGER;

COMMENT ON COLUMN cycle.program_power_w IS
    'Потужність циклу за програмою, Вт. NULL - рядок попередньої версії: потужність машини';

-- Перелік програм лише розширюється, тому рядки попередньої версії йому теж відповідають.
-- NOT VALID: без перевірки наявних рядків під блокуванням, її робить 017.
ALTER TABLE cycle DROP CONSTRAINT cycle_program_check;
ALTER TABLE cycle ADD CONSTRAINT cycle_program_check
    CHECK (program IN ('standard_wash', 'quick_wash', 'standard_dry', 'quick_dry',
                       'eco_wash', 'delicate_wash', 'eco_dry')) NOT VALID;
ALTER TABLE cycle ADD CONSTRAINT cycle_program_power_positive
    CHECK (program_power_w > 0) NOT VALID;
