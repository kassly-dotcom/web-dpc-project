-- О1.1. cycle_id - ключ ідемпотентності запиту, а не число: Web передає id циклу рядком,
-- а засіб перевірки й навантаження - новий UUID на кожен запит (приклад normal в openapi.yaml).
-- Унікальність (повторний запит того самого циклу -> 200) залишається.

ALTER TABLE cycle_start ALTER COLUMN cycle_id TYPE text USING cycle_id::text;
