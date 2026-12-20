-- ЛР3, О3.3: захист від повторного застосування предметного ефекту.
-- Ключ ефекту для картки C27 - cycle_id.

CREATE TABLE cycle_start_effect (
    cycle_id text PRIMARY KEY,
    job_id bigint NOT NULL REFERENCES cycle_start(id),
    decision text NOT NULL
        CHECK (decision IN ('done', 'rejected')),
    reason text,
    created_at timestamptz NOT NULL DEFAULT now()
);
