-- О3.1, Д3.1. Зберігання відкликаних JWT для виходу з усіх екземплярів сервера.

ALTER TABLE users
ALTER COLUMN password_hash SET NOT NULL;

CREATE TABLE revoked_tokens (
    jti TEXT PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_revoked_tokens_expires_at
ON revoked_tokens (expires_at);
