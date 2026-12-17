-- О3.1. Підготовка користувачів до входу: хеші паролів і ролі user/staff.
-- Оновлення наявних ролей та обмеження допустимих значень.

ALTER TABLE users
ADD COLUMN password_hash TEXT;

ALTER TABLE users
DROP CONSTRAINT users_role_check;

UPDATE users
SET role = CASE
    WHEN role = 'student' THEN 'user'
    WHEN role = 'commandant' THEN 'staff'
END;

ALTER TABLE users
ADD CONSTRAINT users_role_check
CHECK (role IN ('user', 'staff'));

CREATE UNIQUE INDEX uq_users_name ON users (name);


-- О3.1. Тестові паролі для локального середовища.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

UPDATE users
SET password_hash = crypt(
    CASE id
        WHEN 1 THEN 'Student123!'
        WHEN 2 THEN 'Student456!'
        WHEN 3 THEN 'Staff123!'
    END,
    gen_salt('bf')
)
WHERE id IN (1, 2, 3);

ALTER TABLE users
ALTER COLUMN password_hash SET NOT NULL;