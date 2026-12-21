-- Д4.4. Повторні спроби та карантин повідомлень.

CREATE TABLE message_quarantine (
    handler TEXT NOT NULL,
    message_key TEXT NOT NULL,
    event_id TEXT,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    message_offset BIGINT NOT NULL,
    raw_message BYTEA NOT NULL,

    attempts INTEGER NOT NULL CHECK (attempts > 0),
    reason TEXT NOT NULL,

    state TEXT NOT NULL
        CHECK (state IN ('retrying', 'quarantined', 'resolved')),

    next_attempt_at TIMESTAMPTZ,
    quarantined_at TIMESTAMPTZ,
    resolved_at TIMESTAMPTZ,

    PRIMARY KEY (handler, message_key)
);
