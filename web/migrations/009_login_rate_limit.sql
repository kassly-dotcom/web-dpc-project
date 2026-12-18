-- Д3.3. Обмеження спроб входу, спільне для обох екземплярів Web.

CREATE TABLE login_attempts (
    login_name TEXT PRIMARY KEY,
    attempts INTEGER NOT NULL DEFAULT 0,
    first_failed_at TIMESTAMPTZ NOT NULL,
    blocked_until TIMESTAMPTZ
);