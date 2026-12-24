-- ЛР6. Координована роль картки C27 - балансувальник потужності поверху; захищений запис - дозвіл
-- старту циклу. Ресурс приймає дозвіл лише з поточним зареєстрованим поколінням (fencing).
--
-- role_generation    - зареєстроване покоління ролі (О6.2): одне значення на роль, лише зростає.
--                      Покоління - create_revision ключа ролі в etcd.
-- permit_request     - цикли, що чекають на дозвіл старту: машину заброньовано й оплачено (у
--                      спільному проєкті їх передає Web), потрібна потужність поверху.
-- start_permit       - дозволи старту (захищений запис). Ліміт поверху тут навмисно не перевіряється:
--                      рішення про потужність ухвалює балансувальник, а ресурс захищає лише покоління.
--                      Так дослід без захисту показує, що два балансувальники разом дозволяють більше
--                      ліміту (картка C27, розділ 5).
-- coordination_log   - історія операцій ресурсу (О6.3): реєстрації поколінь і спроби дозволів,
--                      прийняті й відхилені, у порядку seq.

CREATE TABLE role_generation (
  role          text PRIMARY KEY,
  generation    bigint NOT NULL CHECK (generation > 0),
  owner         text NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE permit_request (
  cycle_id    bigint PRIMARY KEY,
  machine_id  bigint NOT NULL,
  floor_id    bigint NOT NULL REFERENCES floor_power (floor_id),
  power_w     integer NOT NULL CHECK (power_w > 0),
  slot_start  timestamptz NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX permit_request_order ON permit_request (slot_start, cycle_id);

CREATE TABLE start_permit (
  cycle_id    bigint PRIMARY KEY REFERENCES permit_request (cycle_id),
  floor_id    bigint NOT NULL REFERENCES floor_power (floor_id),
  power_w     integer NOT NULL CHECK (power_w > 0),
  role        text NOT NULL,
  owner       text NOT NULL,
  generation  bigint NOT NULL,
  granted_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE coordination_log (
  seq                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  at                 timestamptz NOT NULL DEFAULT clock_timestamp(),
  op                 text NOT NULL CHECK (op IN ('register', 'permit')),
  role               text NOT NULL,
  owner              text NOT NULL,
  generation         bigint NOT NULL,
  current_generation bigint,             -- зареєстроване покоління на момент операції
  cycle_id           bigint,
  floor_id           bigint,
  power_w            integer,
  accepted           boolean NOT NULL,
  reason             text,               -- чому відхилено: stale-generation, unregistered-generation, ...
  fencing            boolean NOT NULL    -- чи була ввімкнена перевірка покоління (FENCING)
);

-- Поверх 4 - окремі тестові дані для досліду О6.3 без захисту (FENCING=off): ліміт як на поверсі 2.
INSERT INTO floor_power (floor_id, limit_w) VALUES (4, 4000) ON CONFLICT (floor_id) DO NOTHING;
