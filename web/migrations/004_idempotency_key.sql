-- О2.2. Збережений ключ ідемпотентності (лекція 4, розд. 5).
-- Область ключа - (user_id, operation, idem_key): користувач береться з перевіреного запиту,
-- тож чужий результат за вгаданим ключем отримати не можна. Первинний ключ - єдиний арбітр,
-- коли два повтори приходять одночасно (через app-a і app-b).
-- Рядок вставляється в ТІЙ САМІЙ транзакції, що й предметна зміна, і отримує відповідь перед
-- COMMIT: збій до фіксації відкочує все, збій після фіксації залишає все разом.

CREATE TABLE idempotency_key (
    user_id         BIGINT      NOT NULL REFERENCES users(id),
    operation       VARCHAR(50) NOT NULL,
    idem_key        VARCHAR(255) NOT NULL CHECK (length(idem_key) >= 1),
    request_hash    CHAR(64)    NOT NULL,          -- sha256 канонічного JSON тіла
    response_status INTEGER,
    response_body   JSONB,
    response_location TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (user_id, operation, idem_key),
    CHECK ((response_status IS NULL) = (response_body IS NULL)),
    CHECK (expires_at > created_at)
);

-- Прибирання прострочених ключів порціями йде за expires_at.
CREATE INDEX ix_idempotency_key_expires ON idempotency_key (expires_at);
