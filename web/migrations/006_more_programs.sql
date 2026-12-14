-- Д2.4. Друга програма для кожного типу машини: тепер програму заброньованого циклу є на що
-- змінити (PATCH /v1/cycles/{id} з If-Match). Параметри - у web/backend/cycles.py (PROGRAMS);
-- тут лише дозволені назви, щоб база не прийняла невідому програму.

ALTER TABLE cycle
    ADD CONSTRAINT cycle_program_check
    CHECK (program IN ('standard_wash', 'quick_wash', 'standard_dry', 'quick_dry'));
