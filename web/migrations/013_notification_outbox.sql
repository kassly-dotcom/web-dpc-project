-- О5.2. Публікація збережених сповіщень у Kafka.

ALTER TABLE notification
    ADD COLUMN published_at TIMESTAMPTZ;

CREATE INDEX ix_notification_unpublished
    ON notification (id)
    WHERE published_at IS NULL;