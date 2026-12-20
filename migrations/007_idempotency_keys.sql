-- Д3.3. Ключі ідемпотентності HTTP API.

CREATE TABLE cycle_start_idempotency (
    idempotency_key text PRIMARY KEY,
    job_id bigint NOT NULL REFERENCES cycle_start(id),
    created_at timestamptz NOT NULL DEFAULT now()
);