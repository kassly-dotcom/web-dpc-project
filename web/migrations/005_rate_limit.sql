-- Д2.1. Ліміт частоти змінювальних запитів, спільний для app-a і app-b.
-- Лічильник живе в PostgreSQL, а не в пам'яті екземпляра: обидва екземпляри збільшують
-- той самий рядок (користувач, початок вікна) одним INSERT ... ON CONFLICT DO UPDATE.

CREATE TABLE rate_limit_window (
    user_id      BIGINT      NOT NULL REFERENCES users(id),
    window_start TIMESTAMPTZ NOT NULL,
    hits         INTEGER     NOT NULL CHECK (hits >= 1),

    PRIMARY KEY (user_id, window_start)
);

CREATE INDEX ix_rate_limit_window_start ON rate_limit_window (window_start);
