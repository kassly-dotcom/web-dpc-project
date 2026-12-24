-- О5.3. Послідовні позиції сповіщень кожного користувача.

ALTER TABLE notification
    ADD COLUMN position BIGINT;

-- Нумерація сповіщень, які вже існують.
WITH ranked AS (
    SELECT id,
           ROW_NUMBER() OVER (
               PARTITION BY user_id
               ORDER BY id
           ) AS pos
    FROM notification
)
UPDATE notification AS n
SET position = ranked.pos
FROM ranked
WHERE n.id = ranked.id;

ALTER TABLE notification
    ALTER COLUMN position SET NOT NULL;

ALTER TABLE notification
    ADD CONSTRAINT notification_position_positive
    CHECK (position > 0);

ALTER TABLE notification
    ADD CONSTRAINT notification_user_position_unique
    UNIQUE (user_id, position);

-- Остання позиція кожного користувача.
CREATE TABLE notification_head (
    user_id BIGINT PRIMARY KEY REFERENCES users(id),
    last_position BIGINT NOT NULL
        CHECK (last_position >= 0)
);

INSERT INTO notification_head (user_id, last_position)
SELECT user_id, MAX(position)
FROM notification
GROUP BY user_id;

-- Автоматичне призначення позиції в тій самій транзакції.
CREATE FUNCTION assign_notification_position()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO notification_head (user_id, last_position)
    VALUES (NEW.user_id, 1)
    ON CONFLICT (user_id)
    DO UPDATE SET
        last_position = notification_head.last_position + 1
    RETURNING last_position INTO NEW.position;

    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_notification_position
BEFORE INSERT ON notification
FOR EACH ROW
EXECUTE FUNCTION assign_notification_position();