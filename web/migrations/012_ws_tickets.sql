-- О5.1. Одноразові квитки для WebSocket-підключення.

CREATE TABLE ws_tickets (
    ticket_hash TEXT PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES users(id),
    jti TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    session_expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_ws_tickets_expires_at
ON ws_tickets (expires_at);

CREATE INDEX idx_ws_tickets_jti
ON ws_tickets (jti);