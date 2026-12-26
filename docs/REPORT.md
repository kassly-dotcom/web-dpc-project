# C27 - Пральня гуртожитку 

> Повний опис проєкту: усі пункти лабораторних, перевірки й досліди. Короткий огляд і запуск - у [README](../README.md).

Спільний навчальний проєкт з дисциплін: 
- "Обмін даними у Web-застосунках" 
- "Технології розподілених систем та паралельних
обчислень".

## 1. Курс і тема

Ідентифікатор теми: C27

Назва теми: «Пральня гуртожитку».

Автори:
- Єлизавета Щирова,
- Коростильова Марія,
- Болібок Ангеліна,
- Катерина Сорокіна.

## 2. Проєкт

Метою проєкту є розроблення системи бронювання
пральних та сушильних машин у гуртожитку.

Система дозволяє студентам переглядати доступні
машини, бронювати їх та запускати цикли прання
або сушіння.

Основні ролі:
- студент;
- комендант.

Спільним ресурсом є потужність поверху.

Основні інваріанти:
- Одна машина не може одночасно виконувати
  декілька циклів.
- Сумарна потужність увімкнених машин поверху
  не може перевищувати встановлений ліміт.

Повільний виклик: імітація оплати циклу
тривалістю 200-700 мс.

Термін дії бронювання - 10 хвилин.
Цикл не може завершуватися після 23:00
за місцевим часом гуртожитку.

## 3. Архітектура

Проєкт передбачає дві взаємопов’язані частини:
Web та DPC.

### Web

Відповідає за бронювання машин, керування
циклами, оплату та взаємодію з користувачем.

### DPC

Відповідає за оброблення запитів на запуск
циклів, паралельне виконання операцій та
контроль потужності поверху.
Також паралельно обчислює енергію, яку пральня
споживає за день (ЛР2).

### Спільний проєкт

#### Розподіл відповідальності

Web відповідає за бронювання машин, оплату,
керування станами циклів та взаємодію з користувачами.

DPC відповідає за приймання й оброблення запитів
на запуск циклів, контроль та розподіл потужності поверху.

Лише DPC може виділяти потужність для запуску циклу.
Без дозволу DPC цикл не може перейти у стан running.

**Поточний стан.** Опис вище й наскрізний сценарій нижче - спроєктована взаємодія. Зараз Web не викликає DPC:
кожна частина веде облік потужності у своїй базі (Web - таблиця `floor`, DPC - `floor_power`) і сама
перевіряє ліміт поверху. Спільними є запуск, Kafka, тема й ідентифікатори.

#### Спільні ідентифікатори

- cycle_id - ідентифікатор циклу;
- machine_id - ідентифікатор машини;
- floor_id - ідентифікатор поверху.

Ключ предметного ефекту запуску - cycle_id.
Для повторних HTTP-запитів передбачається
використання заголовка Idempotency-Key.

#### Взаємодія компонентів

Web передає запит на запуск циклу до DPC
через POST /v1/cycle-starts.

DPC приймає запит до обмеженої черги та повертає
HTTP 202 Accepted.

Web перевіряє результат оброблення через
GET /v1/cycle-starts/{id}.

У разі успішного виділення потужності та оплати
Web переводить цикл у стан running.

У разі відхилення запиту цикл не запускається.

#### Оброблення відмов

У разі недоступності DPC запуск циклу заборонено.

Повторне оброблення запиту не повинно призводити
до повторного запуску циклу або повторного
виділення потужності.

Детальні механізми оброблення повідомлень,
відновлення після відмов та інтеграції через Kafka
будуть визначені в наступних лабораторних роботах.

#### Наскрізний сценарій

1. Студент бронює машину через Web.
2. Web створює цикл у стані held.
3. Студент ініціює запуск циклу.
4. Web надсилає запит до DPC.
5. DPC перевіряє доступну потужність поверху.
6. DPC надає дозвіл на запуск.
7. Після успішної оплати Web переводить цикл
   у стан running.
8. Після завершення циклу Web встановлює стан done,
   а DPC звільняє виділену потужність.

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| api/ | Серверна частина DPC |
| configs/ | Конфігураційні файли |
| coordinator/ | Координація виконавців |
| docs/ | Документація проєкту |
| migrations/ | Міграції DPC |
| spark/ | Пакетне та потокове оброблення |
| tools/ | Допоміжні інструменти |
| web/openapi.yaml | Контракт Web API (OpenAPI 3.1) |
| web/backend/ | Серверна частина Web |
| web/frontend/ | Клієнт Web (О1.7): вебсторінка, окрема від Compose |
| web/nginx/nginx.conf | Балансувальник least_conn перед app-a і app-b (О1.6) |
| web/Dockerfile | Образ Web-сервера для обох екземплярів (О1.6) |
| web/compose.yaml | Запуск Web-частини: nginx, app-a, app-b, flags, web-postgres, web-migrate |
| web/compose.lab6.yaml | Окремий стенд дослідів ЛР6 з образами двох версій |
| web/nginx/routing/ | Кому nginx віддає запит: звичайний режим і канарка (Д6.2) |
| web/asyncapi.yaml | Контракт асинхронного обміну через Kafka та WebSocket |
| web/migrations/ | Міграції Web (001-018); 018 застосовується окремо (ЛР6) |
| web/tests/ | Тести Web |
| web/tools/ | Сценарії перевірок та дослідів Web |
| web/results/ | Результати дослідів Web (JSON, плани запитів, скриншоти) |
| web/requirements.txt | Залежності Web |
| compose.yaml | Конфігурація Docker Compose каркаса DPC |

## 5. Збирання й запуск

### Вимоги до середовища

- Python 3.14
- Git
- Docker Compose

### Створення віртуального середовища

Усі команди виконуються з кореневого каталогу проєкту.

#### Windows (PowerShell)

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

#### macOS (Terminal)

```bash
python3.14 -m venv .venv
source .venv/bin/activate
```

### Встановлення залежностей

Для Windows та macOS після активації віртуального середовища:

```bash
python -m pip install -r web/requirements.txt
```

### Запуск усього проєкту (Web і DPC)

Потрібні Docker 24+ із Compose v2, 10-12 ГБ пам'яті для Docker і доступ до інтернету: перший запуск
завантажує образи й збирає Spark, це близько 10 хв. Python для запуску не потрібен.

```bash
git clone https://github.com/kassly-dotcom/web-dpc-project.git
cd web-dpc-project
docker compose up -d --build
```

Файл `.env` не потрібен, усі параметри мають типові значення. Перевірка: http://localhost:8080/health (Web)
і http://localhost:8000/health (DPC) відповідають 200.

| Параметр | Типове значення | Призначення |
|---|---|---|
| `JWT_SECRET` | навчальне значення з `web/compose.yaml` | Секрет підпису токенів. Поза навчальним стендом задайте власний |

Користувачі для перевірки (створює міграція `007_auth.sql`):

| Ім'я | Пароль | Роль |
|---|---|---|
| `Student 1` | `Student123!` | студент |
| `Commandant` | `Staff123!` | комендант |

Токен DPC - `dev-token`. Клієнт: `python -m http.server 8083 --directory web/frontend`, далі
http://localhost:8083. Зупинка: `docker compose down` (з `-v` - разом із даними).

#### Порти й досліди DPC

Якщо порт уже зайнятий на комп'ютері, його змінюють у `.env` (`cp .env.example .env`, далі змінити
значення; без `.env` діють ті самі типові значення):

| Змінна | Типово | Що на цьому порту |
|---|---|---|
| `API_PORT` | 8000 | API DPC (`/health`, `/metrics`, `/v1/...`) |
| `POSTGRES_PORT` | 5433 | PostgreSQL DPC |
| `KAFKA_HOST_PORT` | 9095 | Kafka для сценаріїв на комп'ютері |
| `KAFKA_UI_PORT` | 8185 | Kafka UI |
| `RAY_DASHBOARD_PORT` | 8265 | Ray Dashboard |
| `SPARK_MASTER_UI_PORT`, `SPARK_JOB_UI_PORT`, `SPARK_STREAM_UI_PORT`, `SPARK_HISTORY_PORT` | 8280, 4040, 4041, 18080 | Spark: майстер, пакетна задача, потік ЛР5, історія |
| `ETCD_PORT` | 2379 | etcd (ЛР6) |
| `PROMETHEUS_PORT`, `GRAFANA_PORT` | 9091, 3001 | Метрики й панелі |
| `WEB_PORT` | 8080 | nginx Web |

Сценарії дослідів DPC запускаються на комп'ютері, коли стенд працює. Для них потрібен Python 3.11+, для
ЛР5 - ще [uv](https://docs.astral.sh/uv/) (`brew install uv` або `pip install uv`). Результати - у
`results/<лаб>/`, опис - у розділі 7:

| ЛР | Команди |
|---|---|
| 1 | О1.4: `docker compose exec -T api python - < tools/workload/o14_resource.py > results/o14-resource/summary.json`; `python3 tools/workload/o12_queue_full.py --base http://localhost:8000 --token dev-token --clients 20 --seconds 30 --run 14` |
| 1 | `python3 tools/workload/o13_o15_pool.py` |
| 2 | `python3 tools/workload/lr2.py accuracy`, `speedup --label baseline`, `shared-sum`, `cancel` |
| 3 | `.venv-lr3/bin/python tools/workload/lr3_all.py` - див. розділ ЛР3 |
| 4 | `tools/workload/lr4_experiments.py`, `tools/workload/lr4_failure.py` - див. розділ ЛР4 |
| 5 | `uv run tools/workload/lr5.py base`, `duplicates`, `lateness`, `recovery`, `batch` |
| 6 | `python3 tools/workload/lr6.py all` (або `failover`, `pause`, `unprotected`, `check`) |

Для однієї лабораторної не обов'язково запускати все, наприклад ЛР6:
`docker compose up -d postgres migrate api etcd coordinator-a coordinator-b`.

### Запуск лише Web (О1.6)

Потрібні Docker 24+ і Docker Compose v2, близько 1 ГБ вільної пам'яті,
вільні порти 8080 (nginx) і 5434 (PostgreSQL для тестів).

```bash
docker compose -f web/compose.yaml -p laundry-web up -d --build
```

Так само Web піднімається з кореня проєкту разом із DPC: кореневий `compose.yaml` підключає
`web/compose.yaml` (`include`), тому `docker compose up -d --build` відкриває й
http://localhost:8080 (Web), і http://localhost:8000 (DPC). Саме так стенд запускає перевірка
викладача, її налаштування - у [checks.yaml](../checks.yaml). Щоб імена не збігалися з частиною DPC,
сервіси бази Web називаються `web-postgres`, `web-migrate`, том - `web-pgdata`.

Команда збирає образ сервера, запускає PostgreSQL, застосовує міграції
`web/migrations/NNN_name.sql` по порядку (сервіс `web-migrate`), стартує два екземпляри
сервера `app-a`, `app-b` і nginx. Система доступна лише через nginx:
http://localhost:8080 (порт змінюється параметром `WEB_PORT`).

| Параметр | Типове значення | Призначення |
|---|---|---|
| `WEB_PORT` | `8080` | Порт nginx на комп'ютері |
| `CORS_ORIGINS` | `http://localhost:8083,http://127.0.0.1:8083` | Походження, з якого дозволено запити клієнта |
| `WEB_MIGRATE_TO` | `017` | До якої міграції оновлювати базу (018 - скорочення, О6.1) |
| `DRAIN_DELAY_S`, `SHUTDOWN_TIMEOUT_S` | `5`, `15` | Строки коректного завершення (О6.3) |

Зупинка: `docker compose -f web/compose.yaml -p laundry-web down`
(з `-v` - разом із даними бази).

Запуск клієнта - див. [О1.7](#о17-клієнт).

### Запуск Web-сервера без Docker (для розробки)

Спочатку потрібно запустити базу даних (див. О1.2):

```bash
docker compose -f web/compose.yaml -p laundry-web up -d
```

Сервер за замовчуванням підключається до цієї бази
(`postgresql+psycopg://app:app@localhost:5434/laundry_web`),
іншу адресу можна задати змінною `DATABASE_URL`.

```bash
python -m uvicorn web.backend.main:app --reload
```

### Адреси сервера

- Через nginx (Docker): http://localhost:8080, перевірка - http://localhost:8080/health
- Без Docker (uvicorn): http://localhost:8000, Swagger UI - http://localhost:8000/docs

## 6. Лабораторні роботи

### 6.1. Обмін даними у Web-застосунках

#### ЛР1. Контракт, модель і перша операція

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О1.1. Модель предметної області | [Детальна модель](../docs/web/domain-model.md), опис у README | Описано сутності, стани, дозволені переходи, інваріанти та числові навчальні припущення |
| О1.2. Схема бази даних | [web/migrations/](../web/migrations/), [web/compose.yaml](../web/compose.yaml) | [SQL-тести](../web/tests/check_schema.sql), перевірка обмежень БД та повторного запуску міграцій |
| О1.3. Контракт API | [web/openapi.yaml](../web/openapi.yaml), налаштування лінтера [web/redocly.yaml](../web/redocly.yaml) | Перевірка лінтером Redocly CLI - помилок і попереджень немає. Є приклади запитів і відповідей, усі помилки описано як Problem Details |
| О1.4. Головна операція | [web/backend/cycles.py](../web/backend/cycles.py) | [Тести](../web/tests/test_cycles_create.py): успішне бронювання, зайнята машина, невідповідність типу машини, невідома машина, некоректна програма, зайві поля, машина поза обслуговуванням та конкурентні запити |
| О1.5. Список із курсором | [web/backend/cycles.py](../web/backend/cycles.py), [web/backend/cursor.py](../web/backend/cursor.py), [003_cycle_list_index.sql](../web/migrations/003_cycle_list_index.sql) | [Тести](../web/tests/test_cycles_list.py) на PostgreSQL 17: усі сторінки без дублів і пропусків, вставка між сторінками не зсуває наступну, пошкоджений курсор - 400 |
| О1.6. Система, перевірка живучості й журнал | [web/compose.yaml](../web/compose.yaml), [web/nginx/nginx.conf](../web/nginx/nginx.conf), [web/Dockerfile](../web/Dockerfile), [middleware.py](../web/backend/middleware.py), [jsonlog.py](../web/backend/jsonlog.py) | [Тести](../web/tests/test_service.py): `/health` з назвою екземпляра без бази, `X-Request-ID` у кожній відповіді й у тілі Problem, поля рядка журналу, шаблон маршруту, відсутність токенів у журналі. Ручна перевірка балансування й відмови екземпляра - розділ О1.6 |
| О1.7. Клієнт | [web/frontend/](../web/frontend/) | [Тести клієнта](../web/frontend/tests/api.test.mjs): тіло й заголовки бронювання, ігнорування невідомих полів, Problem Details, читання всіх сторінок. [Тести маршрутів](../web/tests/test_client_routes.py) `GET /v1/machines`, `GET /v1/cycles/{id}`. Сценарій у браузері - розділ О1.7 |


##### О1.1. Модель предметної області

Система «Пральня гуртожитку» дозволяє студентам бронювати пральні та сушильні машини й запускати цикли. Комендант контролює доступність обладнання.

**Основні сутності:**

| Сутність | Призначення |
|---|---|
| `User` | Користувач із роллю `user` (студент) або `staff` (комендант) |
| `Floor` | Поверх з обмеженням електричної потужності |
| `Machine` | Пральна або сушильна машина |
| `Cycle` | Бронювання та виконання циклу |

**Стани циклу:**

```mermaid
stateDiagram-v2
    [*] --> held
    held --> running: Оплата та дозвіл на запуск
    held --> expired: Сплив терміну
    held --> cancelled: Скасування
    running --> done: Завершення
    done --> [*]
    expired --> [*]
    cancelled --> [*]
```

**Інваріанти:**

- Одна машина може мати не більше одного активного циклу (`held` або `running`).
- Сумарна виділена потужність машин поверху не перевищує встановлений ліміт.
- Запуск можливий лише протягом терміну бронювання та за умови завершення циклу до 23:00.

**Навчальні припущення:**

| Параметр | Значення |
|---|---|
| Термін бронювання | 10 хв |
| Час завершення циклу | Не пізніше 23:00 |
| Машини / потужність | 10 машин по 2 000 Вт |
| Ліміт поверху | 10 000 Вт |
| Одночасні запуски | Не більше 5 |
| Валюта | UAH, суми в копійках |

Детальна модель, атрибути сутностей, ER-діаграма та правила переходів: [docs/web/domain-model.md](../docs/web/domain-model.md).

##### О1.2. Схема бази даних та міграції

Для зберігання даних використано PostgreSQL 17.

Створено таблиці:
- `users` - користувачі;
- `floor` - поверхи та ліміти потужності;
- `machine` - пральні та сушильні машини;
- `cycle` - цикли бронювання та прання.

Реалізовано версійні міграції:
- [001_create_schema.sql](../web/migrations/001_create_schema.sql) - створення схеми БД;
- [002_seed_data.sql](../web/migrations/002_seed_data.sql) - початкові дані.

Цілісність даних забезпечено обмеженнями PRIMARY KEY,
FOREIGN KEY, NOT NULL, CHECK та унікальним частковим індексом.

Грошові суми зберігаються в копійках (UAH), потужність - у ватах,
тривалість циклу - у хвилинах.
Для часових позначок використано `timestamptz`,
часовий пояс зберігається окремо.

###### Запуск бази даних

```bash
docker compose -f web/compose.yaml -p laundry-web up -d
```

###### Перевірка

Перевірено обмеження бази даних та повторний запуск міграцій.

SQL-тести: [check_schema.sql](../web/tests/check_schema.sql).

##### О1.3. Контракт API

Контракт API описано у форматі OpenAPI 3.1 у файлі [web/openapi.yaml](../web/openapi.yaml).
Спочатку описано контракт, а сервер і клієнт реалізуються за ним.

Описано маршрути:
- `GET /health` - перевірка живучості сервера;
- `GET /v1/machines` - список машин поверху та їхній стан;
- `POST /v1/cycles` - бронювання машини, створюється цикл у стані `held` на 10 хв;
- `GET /v1/cycles` - список циклів користувача з курсорною пагінацією (О1.5);
- `GET /v1/cycles/{cycle_id}` - перегляд одного циклу.

Для кожного маршруту додано приклади запитів і відповідей.
Помилки описано у форматі Problem Details (RFC 9457, `application/problem+json`):
400, 401, 404, 409 і 422. Кожна помилка має машинний код `code`, а для 422 -
перелік полів з помилками `errors`.

Домовленості контракту:
- до ЛР3 користувача визначає заголовок `X-User-Id`;
- ідентифікатори в JSON передаються рядками;
- гроші - `price_kopecks` і `currency` (UAH), час - у UTC;
- у запитах зайві поля заборонені, у відповідях клієнт ігнорує невідомі поля.

###### Перевірка

Контракт перевірено лінтером Redocly CLI (потрібен Node.js):

```bash
npx @redocly/cli@2.75.0 lint web/openapi.yaml --config web/redocly.yaml
```

Результат: документ валідний, помилок і попереджень немає.
Правило про 4xx-відповіді вимкнено лише для `/health`
([.redocly.lint-ignore.yaml](../web/.redocly.lint-ignore.yaml)),
бо цей маршрут не має вхідних даних.

##### О1.4. Головна операція (бронювання машини)

Реалізовано маршрут `POST /v1/cycles`,
який дозволяє поточному користувачу забронювати пральну або сушильну машину.

Файли:
- [cycles.py](../web/backend/cycles.py) - маршрут бронювання, перевірки та SQL-запити;
- [test_cycles_create.py](../web/tests/test_cycles_create.py) - автоматичні тести бронювання.

Як працює:
- у ЛР1 користувач визначався за заголовком `X-User-Id`; починаючи з ЛР3 використовується JWT Bearer;
- машина блокується через `SELECT ... FOR UPDATE` для захисту від одночасного бронювання;
- перевіряється існування машини, її стан та відповідність типу машини обраній програмі;
- прострочені бронювання переводяться у стан `expired`;
- перевіряється наявність активного циклу (`held` або `running`);
- у разі успіху створюється цикл зі станом `held` терміном на 10 хвилин;
- машина переводиться у стан `reserved`;
- усі зміни зберігаються в одній транзакції.

Навчальні параметри програм:
- `standard_wash` - 60 хв, 5000 коп.;
- `standard_dry` - 45 хв, 4000 коп.

Помилки:
- `401` - користувач не авторизований або не знайдений;
- `404` - машину не знайдено;
- `409` - машина зайнята (`machine_busy`), поза обслуговуванням (`machine_out_of_service`)
  або тип машини не відповідає програмі (`program_machine_mismatch`);
- `422` - некоректні дані запиту або зайві поля.

###### Перевірка

Тести: [test_cycles_create.py](../web/tests/test_cycles_create.py).

Перевірено:
- успішне бронювання та зміну стану машини;
- повторне бронювання зайнятої машини;
- бронювання неіснуючої машини;
- невідповідність типу машини та програми;
- некоректну програму та зайві поля;
- бронювання машини поза обслуговуванням;
- конкурентні запити - лише один запит завершується успішно.

Тести з базою створюють окрему схему `laundry_test`,
тому робочі дані не змінюються.

Запуск (база з О1.2 має працювати):

```bash
docker compose -f web/compose.yaml -p laundry-web up -d
```

Windows (PowerShell):

```powershell
$env:TEST_DATABASE_URL = "postgresql+psycopg://app:app@127.0.0.1:5434/laundry_web"
python -m pytest web/tests -q
```

macOS / Linux:

```bash
export TEST_DATABASE_URL="postgresql+psycopg://app:app@127.0.0.1:5434/laundry_web"
python -m pytest web/tests -q
```

##### О1.5. Список із курсором

Реалізовано маршрут `GET /v1/cycles?limit=20&cursor=...`,
який повертає цикли поточного користувача (`X-User-Id`).

Файли:
- [cycles.py](../web/backend/cycles.py) - маршрут і SQL-запити;
- [cursor.py](../web/backend/cursor.py) - створення та перевірка курсора;
- [003_cycle_list_index.sql](../web/migrations/003_cycle_list_index.sql) - індекс для списку.

Як працює:
- сортування `created_at DESC, id DESC`, тому за однакового часу порядок визначає `id`;
- наступна сторінка - рядки після пари з курсора: `(created_at, id) < (:t, :id)`;
- сервер вибирає `limit + 1` рядків, щоб дізнатися, чи є наступна сторінка;
- `limit` від 1 до 50 (за замовчуванням 20), інакше - 422;
- `next_cursor` - непрозорий рядок (base64url від JSON), на останній сторінці - `null`;
- пошкоджений курсор - 400 з кодом `invalid_cursor`;
- для запиту створено індекс `(user_id, created_at DESC, id DESC)`.

На відміну від `OFFSET`, нові записи під час гортання не зсувають сторінки.

###### Перевірка

Тести: [test_cycles_list.py](../web/tests/test_cycles_list.py),
[test_cursor.py](../web/tests/test_cursor.py).

Перевірено:
- усі сторінки читаються без дублів і пропусків, зокрема за однакового `created_at`;
- новий цикл між сторінками не зсуває наступну сторінку;
- користувач бачить лише свої цикли;
- пошкоджений курсор - 400, неправильний `limit` - 422, без користувача - 401.

Тести з базою створюють окрему схему `laundry_test` за міграціями з `web/migrations/`.
Запуск (база з О1.2 має працювати):

```bash
docker compose -f web/compose.yaml -p laundry-web up -d
```

```powershell
$env:TEST_DATABASE_URL = "postgresql+psycopg://app:app@127.0.0.1:5434/laundry_web"
python -m pytest web/tests -q
```

##### О1.6. Система, перевірка живучості й журнал

Система ЛР1 запускається однією командою (див. розділ 5):

```bash
docker compose -f web/compose.yaml -p laundry-web up -d --build
```

```mermaid
flowchart LR
    C[Клієнт О1.7<br/>localhost:8083] -->|HTTP :8080| N[nginx<br/>least_conn]
    N --> A[app-a]
    N --> B[app-b]
    A --> P[(PostgreSQL)]
    B --> P
    M[web-migrate] -->|NNN_name.sql| P
```

Файли:
- [web/compose.yaml](../web/compose.yaml) - сервіси `web-postgres`, `web-migrate`, `app-a`, `app-b`, `nginx`;
- [web/Dockerfile](../web/Dockerfile) - один образ для обох екземплярів, відрізняються змінною `INSTANCE`;
- [web/nginx/nginx.conf](../web/nginx/nginx.conf) - балансувальник;
- [web/backend/middleware.py](../web/backend/middleware.py) - `X-Request-ID` і рядок журналу на кожен запит;
- [web/backend/jsonlog.py](../web/backend/jsonlog.py) - запис журналу JSON у stdout.

Як працює:
- nginx розподіляє запити між `app-a` і `app-b` за правилом `least_conn`
  (до екземпляра з меншою кількістю активних з'єднань);
- екземпляри не зберігають стану в пам'яті - усе в PostgreSQL, тому запит може обробити будь-який;
- екземпляри стартують лише після успішних міграцій
  (`depends_on: condition: service_completed_successfully`), nginx - після того,
  як обидва екземпляри відповіли на `/health`;
- назовні відкрито лише nginx (`127.0.0.1:8080`); екземпляри доступні тільки в мережі Compose;
- якщо екземпляр не відповідає, nginx передає безпечний запит іншому
  (`proxy_next_upstream error timeout`); POST повторно не надсилається, бо до ЛР2
  немає ключа ідемпотентності.

`GET /health` - перевірка живучості процесу без звернення до бази:

```json
{"status": "ok", "instance": "app-a"}
```

**X-Request-ID.** Кожна відповідь має заголовок `X-Request-ID`. Якщо клієнт його передав
(безпечний формат, до 128 символів), nginx і сервер залишають його, інакше nginx генерує
власний. Той самий ідентифікатор записується в журнал nginx, у журнал екземпляра
та в поле `request_id` тіла Problem Details, тож будь-яку помилку в клієнті можна знайти
в журналі. Додатково відповідь має заголовок `X-Instance` з назвою екземпляра.

**Журнал.** Кожен запит дає один рядок JSON у stdout екземпляра:

```json
{"time": "2026-12-05T10:43:59.219Z", "instance": "app-b", "event": "http.request", "request_id": "demo-trace-1", "method": "GET", "route": "/v1/cycles/{cycle_id}", "status": 404, "duration_ms": 10.4}
```

- `route` - шаблон маршруту (`/v1/cycles/{cycle_id}`), а не конкретна адреса;
- `duration_ms` - час обробки запиту екземпляром;
- заголовки, тіло й рядок запиту (query) не журналюються, тому паролі, токени
  й cookie в журнал не потрапляють;
- стандартний access log uvicorn вимкнено (`--no-access-log`), щоб не дублювати рядки;
- nginx пише власний рядок JSON із тим самим `request_id` і полем `upstream` -
  видно, який екземпляр обробив запит.

###### Перевірка

Автоматичні тести [test_service.py](../web/tests/test_service.py) не потребують бази:

```bash
python -m pytest web/tests/test_service.py -q
```

Перевірено: `/health` повертає назву екземпляра й не звертається до бази;
`X-Request-ID` є в успішній відповіді й у помилці; переданий ідентифікатор зберігається,
небезпечний - замінюється на UUID; той самий `request_id` у тілі Problem;
поля рядка журналу; шаблон маршруту замість адреси; рядки `Authorization`, `Cookie`
і `?token=` не потрапляють у журнал; CORS дозволяє лише походження клієнта.

Ручна перевірка після запуску системи:

```bash
# 1. Балансування: відповіді чергуються між app-a і app-b
for i in 1 2 3 4 5 6; do curl -s localhost:8080/health; echo; done

# 2. Наскрізний request_id: той самий id у відповіді, у журналі nginx і екземпляра
curl -si localhost:8080/v1/cycles/5 -H "X-User-Id: 1" -H "X-Request-ID: demo-trace-1"
docker compose -f web/compose.yaml -p laundry-web logs | grep demo-trace-1

# 3. Відмова екземпляра: система продовжує відповідати через другий
docker compose -f web/compose.yaml -p laundry-web stop app-a
for i in 1 2 3 4; do curl -s localhost:8080/health; echo; done
docker compose -f web/compose.yaml -p laundry-web start app-a
```

Результат перевірки (5.12.2026): шість запитів `/health` розподілилися порівну
(`app-a`, `app-b`, `app-a`, ...); запит `demo-trace-1` має однаковий `request_id` у відповіді,
у рядку nginx (`"upstream": "...:8000"`) і в рядку `app-b`; після зупинки `app-a`
усі чотири запити - `200` від `app-b`; у журналах немає переданого токена.

##### О1.7. Клієнт

Клієнт - окрема вебсторінка ([web/frontend/](../web/frontend/)), написана на JavaScript
без фреймворків (сервер - Python, тобто виконано й Д1.2). Він не входить у Compose
і звертається до системи лише через адресу nginx.

Файли:
- [api.js](../web/frontend/api.js) - звернення до API за контрактом, без роботи з інтерфейсом;
- [app.js](../web/frontend/app.js) - інтерфейс: машини, бронювання, результат, помилки, список;
- [index.html](../web/frontend/index.html), [style.css](../web/frontend/style.css) - сторінка;
- [tests/api.test.mjs](../web/frontend/tests/api.test.mjs) - тести клієнтського модуля.

Запуск (система з О1.6 має працювати):

```bash
python -m http.server 8083 --bind 127.0.0.1 --directory web/frontend
```

і відкрити http://localhost:8083. Адресу системи (типово `http://localhost:8080`)
і користувача (`X-User-Id`: 1, 2 - студенти, 3 - комендант) можна змінити на сторінці.

Основний сценарій:
1. «Перевірити /health» - відповідь і назва екземпляра, що її обробив.
2. «Машини поверху» - `GET /v1/machines`, стан кожної машини.
3. «Забронювати» - головна операція `POST /v1/cycles`; програма обирається за типом
   машини (`washer` → `standard_wash`, `dryer` → `standard_dry`).
4. Результат: номер циклу, стан, вартість, `Location`, строк дії бронювання
   (10 хв, показано в зоні гуртожитку Europe/Kyiv), екземпляр і `request_id`.
5. «Мої цикли» - читаються **всі сторінки** `GET /v1/cycles`: клієнт передає
   `next_cursor` у наступний запит із тим самим `limit`, доки курсор не стане `null`.

![Клієнт після бронювання й читання списку по 2 записи](../docs/web/client-lr1.png)

**Помилки у форматі Problem Details.** Клієнт показує `status`, `title`, `code`, `detail`,
`type`, `request_id` і перелік полів `errors` (для 422), а зрозуміле повідомлення обирає
за машинним кодом `code`, а не за текстом `detail`. Відповідь не у форматі Problem
(напр., `502` від nginx) і недоступність сервера також показуються як помилки.
Для демонстрації на сторінці є:
- повторне бронювання зайнятої машини - `409 machine_busy`;
- сушіння на пральній машині - `409 program_machine_mismatch`;
- машина `99` - `404 machine_not_found`;
- програма `turbo_wash` - `422 validation_error` з полем `body.program`;
- «Надіслати пошкоджений JSON» - `400 malformed_json`;
- користувач «без користувача» - `401 unauthorized`.

**Невідомі поля.** Клієнт бере з відповіді лише поля контракту (`pickCycle`,
`pickMachine` в [api.js](../web/frontend/api.js)), тому нове поле у відповіді сервера
не порушує його роботу.

**CORS.** Сторінка відкривається з іншого походження (`localhost:8083`), тому сервер
дозволяє запити лише з переліку `CORS_ORIGINS` (без `*`) і відкриває клієнту заголовки
`Location`, `X-Request-ID`, `X-Instance`. Повний захист браузерних запитів - пункт О3.3.

Для клієнта реалізовано маршрути, які вже були описані в контракті О1.3:
`GET /v1/machines` ([machines.py](../web/backend/machines.py)) і `GET /v1/cycles/{cycle_id}`
([cycles.py](../web/backend/cycles.py)); чужий цикл повертає такий самий 404, як неіснуючий.
Також час у відповідях тепер завжди переводиться в UTC (як у контракті), незалежно
від часового поясу сесії PostgreSQL.

###### Перевірка

Тести клієнтського модуля (Node.js 18+, без браузера й сервера - `fetch` підміняється):

```bash
node --test web/frontend/tests/api.test.mjs
```

Перевірено: бронювання надсилає `X-User-Id` і тіло за контрактом; невідоме додаткове поле
відповіді ігнорується; із Problem Details доступні `status`, `code`, `request_id`;
`502` не у форматі Problem і недоступний сервер обробляються; список читається на всіх
сторінках за `next_cursor` (5 записів по 2 - три запити, перший без курсора);
повторений курсор не зациклює клієнта. Результат: 7 тестів пройдено.

Маршрути для клієнта - [test_client_routes.py](../web/tests/test_client_routes.py)
(потрібна база, як для тестів О1.4):

```bash
python -m pytest web/tests -q
```

Сценарій у браузері через nginx (5.12.2026): бронювання машини 3 - `201`,
повторне бронювання - `409 machine_busy`, `turbo_wash` - `422` з полем `body.program`,
пошкоджений JSON - `400 malformed_json`; після трьох бронювань список із `limit=2`
прочитано за 2 сторінки, показано 3 цикли без дублів.

#### ЛР2. Конкуренція та повторення запитів

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О2.1. Інваріант за одночасних запитів | [cycles.py](../web/backend/cycles.py) (`_book_with_lock`), унікальний індекс `uq_machine_active_cycle` з [001](../web/migrations/001_create_schema.sql) | [Тести](../web/tests/test_lab2.py): 12 одночасних бронювань однієї машини - один 201 і 11 відмов 409 в обох режимах. Дослід через nginx і обидва екземпляри: [o21-concurrent-booking.json](../web/results/lab2/o21-concurrent-booking.json) |
| О2.2. Механізм ідемпотентності | [idempotency.py](../web/backend/idempotency.py), [004_idempotency_key.sql](../web/migrations/004_idempotency_key.sql), очищення - [main.py](../web/backend/main.py) | [Тести](../web/tests/test_lab2.py): без ключа 400, повтор - та сама відповідь, інше тіло 422, ключ в обробленні 409, 8 одночасних повторів - один цикл, очищення порціями. Дослід: [o22-idempotency.json](../web/results/lab2/o22-idempotency.json) |
| О2.3. Повтор після втраченої відповіді | [faults.py](../web/backend/faults.py), місце `after_commit_before_response` у [cycles.py](../web/backend/cycles.py), том `web-faults` у [web/compose.yaml](../web/compose.yaml) | Тест `test_lost_response_then_retry_returns_stored_result`. Дослід на стенді: перша спроба 502, повтор тим самим ключем через інший екземпляр - збережений 201, у базі один цикл, у журналі `fault.hit`: [o23-lost-response.json](../web/results/lab2/o23-lost-response.json) |
| О2.4. Повторні спроби в клієнті | [api.js](../web/frontend/api.js) (`withRetries`, `backoffMs`), [app.js](../web/frontend/app.js) («Результат невідомий») | [Тести клієнта](../web/frontend/tests/retry.test.mjs): той самий ключ у всіх спробах, пауза не менша за `Retry-After`, межа спроб і загального часу, остаточні відповіді не повторюються |
| Д2.1. Спільний ліміт частоти | [ratelimit.py](../web/backend/ratelimit.py), [005_rate_limit.sql](../web/migrations/005_rate_limit.sql) | Тести `test_rate_limit_429_for_changing_requests`, `test_rate_counter_is_shared_row_in_database`. Дослід: 130 змін за вікно через обидва екземпляри - 100 пропущено, 30 відповідей 429 з `Retry-After`: [d21-rate-limit.json](../web/results/lab2/d21-rate-limit.json) |
| Д2.2. Порівняння двох способів | `BOOKING_MODE=lock` і `BOOKING_MODE=conditional` у [cycles.py](../web/backend/cycles.py) | Обидва режими в тестах О2.1. Дослід під однаковим навантаженням: [d22-two-ways.json](../web/results/lab2/d22-two-ways.json), розділ 7 |
| Д2.4. Умовна зміна | `PATCH /v1/cycles/{id}` у [cycles.py](../web/backend/cycles.py), [006_more_programs.sql](../web/migrations/006_more_programs.sql) | [Тести](../web/tests/test_lab2.py): 428 без заголовка, 412 для застарілого ETag, 8 одночасних PATCH з одним ETag - один 200 і сім 412. Дослід: [d24-if-match.json](../web/results/lab2/d24-if-match.json) |
| Д2.5. Повторне скасування | `POST /v1/cycles/{id}/cancel` у [cycles.py](../web/backend/cycles.py) | Тести: повторне скасування не звільняє машину, яку вже забронював інший студент; 6 одночасних скасувань - версія зросла один раз. Дослід: [d25-repeat-cancel.json](../web/results/lab2/d25-repeat-cancel.json) |
| Д2.6. Межі ресурсів | [db.py](../web/backend/db.py), [middleware.py](../web/backend/middleware.py), [problems.py](../web/backend/problems.py) | Тести: вичерпаний пул, тайм-аут інструкції й бюджет запиту - 503 з `Retry-After`. Дослід: [d26-resource-limits.json](../web/results/lab2/d26-resource-limits.json). Розрахунок пулу - розділ Д2.6 |
| Д2.7. План запиту | [plan_d27.py](../web/tools/plan_d27.py) | 100 000 циклів, `EXPLAIN (ANALYZE, BUFFERS)` до й після індексу: [web/results/d27-plan/](../web/results/d27-plan/) |

Д2.3 (другий інваріант картки) не виконано свідомо: потужність поверху в спільному
проєкті виділяє лише DPC (розділ 3, «Розподіл відповідальності»), і її інваріант
перевіряється в DPC О1.4 (`GET /v1/floor-power/{id}`, поле `invariant_ok`). Якщо Web теж
рахуватиме потужність, у системі з'являться два джерела правди про ту саму величину.

Усі сценарії стенда запускає одна команда (розділ 7):

```powershell
python web/tools/lab2.py --full
```

##### О2.1. Інваріант за одночасних запитів

Інваріант 1 картки: машина має не більше одного активного циклу (`held` або `running`).

Головний спосіб (`BOOKING_MODE=lock`, типовий) - **блокування рядка машини**:

1. `SELECT ... FROM machine WHERE id = :id FOR UPDATE` - другий запит на ту саму машину
   чекає, доки перший не зафіксує транзакцію;
2. протерміновані `held` цієї машини переводяться в `expired`;
3. перевірка, що активного циклу немає;
4. `INSERT INTO cycle ...`, машина стає `reserved`; `COMMIT`.

Чому блокування рядка:
- запити до різних машин не заважають один одному: блокується один рядок, а не таблиця;
- окрім циклу, треба змінити й стан машини (`reserved`) - під блокуванням обидві зміни
  узгоджені, а відмова «зайнята / поза обслуговуванням / не той тип» дає точний код помилки;
- на відміну від серіалізовної транзакції, не потрібен цикл повторів після помилки
  серіалізації: другий запит просто чекає кілька мілісекунд і отримує 409.

Остання лінія захисту - частковий унікальний індекс
`uq_machine_active_cycle (machine_id) WHERE status IN ('held','running')` з ЛР1. Навіть
якщо код зміниться з помилкою, база не дасть записати другий активний цикл
(`IntegrityError` перетворюється на 409 `machine_busy`). Локальний м'ютекс тут не підійшов би:
app-a і app-b - різні процеси.

Дослід «одночасні бронювання» побудовано за прикладом картки (10 вільних машин поверху
одночасно), але для інваріанта 1. Перевірку ліміту потужності з картки (не більше п'яти
запусків по 2 кВт при ліміті 10 кВт) виконує DPC, див. Д2.3 вище.

Дослід: 10 машин, на кожну 5 одночасних запитів різних студентів з різними ключами
(50 запитів, старт через бар'єр), через nginx на обидва екземпляри.

| Що | Результат |
|---|---|
| Відповіді | 10 x 201, 40 x 409 `machine_busy`, інших немає |
| Екземпляри | app-a - 25, app-b - 25 |
| Підсумковий стан у базі | на кожній з 10 машин рівно 1 активний цикл, 10 машин `reserved` |

###### Перевірка

```powershell
python web/tools/lab2.py o21
```

Тест `test_concurrent_bookings_one_machine_one_cycle[lock]` і `[conditional]`: 12 потоків одночасно
бронюють машину 1 - рівно один 201, решта 409, машина `reserved`.

##### О2.2. Механізм ідемпотентності

Для `POST /v1/cycles` заголовок `Idempotency-Key` обов'язковий: немає - 400
`idempotency_key_required`, довший за 255 символів - 400 `idempotency_key_invalid`.

Таблиця `idempotency_key` ([004](../web/migrations/004_idempotency_key.sql)):

| Поле | Зміст |
|---|---|
| `user_id`, `operation`, `idem_key` | первинний ключ: ключ діє в межах користувача й операції (`create_cycle`) |
| `request_hash` | SHA-256 тіла після перевірки схеми, JSON із відсортованими ключами - перестановка полів відбиток не змінює |
| `response_status`, `response_body`, `response_location` | збережена відповідь; `NULL` - запит ще обробляється (стан) |
| `created_at`, `expires_at` | строк: 24 години (`IDEMPOTENCY_TTL_H`) |

Алгоритм ([idempotency.py](../web/backend/idempotency.py)), усе в **одній транзакції** з бронюванням:

1. `INSERT INTO idempotency_key ... ON CONFLICT DO NOTHING` - запис ключа без окремої
   попередньої перевірки, тож гонки «перевірив - вставив» немає;
2. якщо рядок вставлено - виконується бронювання, потім `UPDATE idempotency_key SET
   response_...`, потім `COMMIT`. Ключ і цикл фіксуються разом або разом відкочуються;
3. якщо такий ключ уже є - читається збережений рядок:
   - інший `request_hash` - 422 `idempotency_key_reused`;
   - той самий - та сама відповідь (статус, тіло, `Location`) із заголовком
     `Idempotent-Replayed: true`;
4. якщо інша транзакція вставила той самий ключ і ще не зафіксувала, `INSERT` чекає на
   неї. Очікування обмежене `SET LOCAL lock_timeout` (2 с, `IDEMPOTENCY_WAIT_MS`), після
   нього - 409 `idempotency_in_progress` з `Retry-After: 1`.

Зберігаються й предметні відмови (409 `machine_busy`, 404): повтор того самого ключа
отримає той самий 409, навіть якщо машина вже звільнилася. Новий намір - новий ключ.
Помилки схеми (422 `validation_error`) не зберігаються, бо запит не дійшов до операції.

Очищення: фоновий потік кожного екземпляра раз на 60 с видаляє ключі, строк яких минув
більше години тому, порціями по 1000 рядків (`DELETE ... WHERE ctid IN (SELECT ... LIMIT
1000)`), кожну порцію окремою транзакцією. Протермінований ключ, що трапився до
очищення, видаляється й вважається новим наміром.

###### Перевірка

```powershell
python web/tools/lab2.py o22
```

Дослід: 4 повтори того самого ключа (обидва екземпляри) повернули той самий цикл з
`Idempotent-Replayed: true`, той самий ключ з іншою машиною - 422, без ключа - 400, у базі
один цикл. Тести - [test_lab2.py](../web/tests/test_lab2.py), розділ «О2.2».

##### О2.3. Повтор після втраченої відповіді

Місце відмови `after_commit_before_response` стоїть у `create_cycle` одразу після `COMMIT`
і до повернення відповіді. Механізм - [docs/FAULTS.md](../docs/FAULTS.md): процес атомарно
видаляє файл `/faults/after_commit_before_response`, пише в журнал `fault.hit` і
завершується `os._exit(1)`. Каталог `/faults` - спільний том `web-faults` для app-a й app-b,
`FAULTS=on` задано в [web/compose.yaml](../web/compose.yaml); Docker перезапускає процес
(`restart: unless-stopped`).

```powershell
docker compose exec app-a touch /faults/after_commit_before_response
```

```powershell
docker compose logs app-a app-b | Select-String fault.hit
```

```powershell
docker compose exec app-a rm -f /faults/after_commit_before_response
```

Остання команда вимикає відмову, якщо вона ще не спрацювала.

Дослід (`python web/tools/lab2.py o23`): бронювання машини 4 - nginx повертає 502, бо
процес завершився після фіксації. Клієнт повторює запит із тим самим ключем, nginx
спрямовує його на живий екземпляр. Відповідь - збережений 201 з тим самим `id` і
`Idempotent-Replayed: true`. У базі на машині 4 один цикл `held`, у журналі - рядок `fault.hit`.

##### О2.4. Повторні спроби в клієнті

[api.js](../web/frontend/api.js), `createCycle`:
- ключ (`crypto.randomUUID()`) створюється **один раз на намір** - натискання «Забронювати» -
  і передається в усіх спробах;
- повторюються лише невизначені відповіді: мережева помилка, 502/503/504, 429 і 409
  `idempotency_in_progress`. Остаточні (201, 409 `machine_busy`, 404, 422) - ні;
- пауза - експоненційна з повним розсіюванням: `random() * min(5000, 300 * 2^(n-1))` мс,
  але не менша за `Retry-After`;
- не більше 5 спроб і 15 с загального очікування. Якщо відповідь так і не отримано -
  `UnknownResultError`.

Сторінка ([app.js](../web/frontend/app.js)) показує номер спроби, а після
`UnknownResultError` - «Результат невідомий» з кнопкою «Повторити з тим самим ключем». Повтор
безпечний: якщо бронювання вже відбулося, сервер поверне збережений результат.

###### Перевірка

```powershell
node --test web/frontend/tests/api.test.mjs web/frontend/tests/retry.test.mjs
```

11 тестів [retry.test.mjs](../web/frontend/tests/retry.test.mjs) з підміненими `fetch`, годинником і
`sleep` (без справжніх пауз).

##### Д2.1. Ліміт частоти змінювальних запитів

Не більше 100 змінювальних запитів (`POST`, `PATCH`) користувача за 10 с (`RATE_LIMIT`,
`RATE_WINDOW_S`). Лічильник - рядок `rate_limit_window (user_id, window_start)` у
PostgreSQL, тож він спільний для app-a й app-b. Одна інструкція `INSERT ... ON CONFLICT DO
UPDATE SET hits = hits + 1 RETURNING hits` - атомарна, без гонки. Перевищення - 429
`rate_limited` з `Retry-After` до кінця вікна. Читання (`GET`) не обмежується.

Вікно фіксоване: на межі двох вікон можливий сплеск до 2 x 100 запитів. Для пральні це
прийнятно, бо ліміт захищає від зациклених клієнтів, а не рахує точну частоту.

##### Д2.2. Порівняння двох способів

| Спосіб | Як працює |
|---|---|
| `lock` (типовий) | `SELECT ... FOR UPDATE` рядка машини, перевірка, вставка (О2.1) |
| `conditional` | без блокування: `INSERT ... ON CONFLICT (machine_id) WHERE status IN ('held','running') DO NOTHING RETURNING id` - атомарний умовний запис, захищений частковим унікальним індексом; немає рядка - 409 |

Обидва режими - на однаковому навантаженні з О2.1 (50 одночасних запитів на 10 машин, 3
повтори, медіана). Результати - розділ 7. Обидва режими зберегли інваріант у кожному
прогоні. Умовний запис швидший: запити не стають у чергу на рядок машини, конкуренти
чекають лише на конфлікт в унікальному індексі. Але стан машини він читає без блокування,
тож між читанням і вставкою комендант може вивести машину з експлуатації (ЛР3), і
бронювання все одно створиться. Під `FOR UPDATE` перевірка стану машини й вставка циклу
узгоджені, тому типовий режим - `lock`.

##### Д2.4. Умовна зміна

`PATCH /v1/cycles/{id}` змінює програму циклу `held` (наприклад, `standard_wash` -> `quick_wash`:
30 хв, 3000 коп.). `GET /v1/cycles/{id}` і відповіді на зміну повертають `ETag: "<version>"`.
Перевірка версії й запис - одна інструкція:

```sql
UPDATE cycle AS c SET program = ..., duration_min = ..., price_kopecks = ..., version = c.version + 1
FROM machine AS m
WHERE c.id = :id AND c.user_id = :user AND c.version = :if_match
  AND c.status = 'held' AND c.expires_at > now() AND m.id = c.machine_id AND m.kind = :kind
RETURNING ...
```

Якщо жоден рядок не змінено, сервер читає цикл, щоб назвати причину: чужий або
неіснуючий - 404, інша версія - 412 з актуальним `ETag`, не `held` - 409
`cycle_not_modifiable`, програма не того типу - 409 `program_machine_mismatch`. Без
`If-Match` - 428. Нові програми додає [006_more_programs.sql](../web/migrations/006_more_programs.sql).

##### Д2.5. Повторне скасування

`POST /v1/cycles/{id}/cancel`: `UPDATE cycle SET status = 'cancelled' ... WHERE status =
'held' RETURNING ...`. Машина звільняється лише тоді, коли цей `UPDATE` справді змінив рядок,
і лише якщо в неї немає іншого активного циклу. Повторне скасування рядка не змінює, тож
машину не чіпає й повертає вже зафіксований стан `cancelled` (200). Скасувати `running`,
`done`, `expired` - 409 `cycle_not_cancellable`.

Дослід (`python web/tools/lab2.py d25`): студент 1 скасовує бронювання машини 6, студент 2
бронює її, студент 1 повторює скасування - 200 з тим самим тілом, машина лишилась
`reserved` за студентом 2.

##### Д2.6. Межі ресурсів

| Межа | Значення | Де | Вичерпання |
|---|---|---|---|
| Пул з'єднань на екземпляр | 10, без `max_overflow` (`DB_POOL_SIZE`) | [db.py](../web/backend/db.py) | - |
| Очікування з'єднання з пулу | 5 с (`DB_POOL_TIMEOUT_S`) | [db.py](../web/backend/db.py) | 503 `db_pool_exhausted` |
| Тайм-аут інструкції | 3 с, `SET statement_timeout` на кожному з'єднанні (`DB_STATEMENT_TIMEOUT_MS`) | [db.py](../web/backend/db.py) | 503 `db_statement_timeout` |
| Бюджет запиту | 12 с (`REQUEST_BUDGET_S`) | [middleware.py](../web/backend/middleware.py) | 503 `request_budget_exceeded` |

Усі 503 мають `Retry-After: 1`; клієнт О2.4 повторює їх тим самим ключем. Бюджет запиту
більший за суму очікування з'єднання й тайм-ауту інструкції (5 + 3 + 3 с), тому зазвичай
спрацьовує точніша причина.

Розрахунок з'єднань (`SHOW max_connections` у `web-postgres` - 100):

| Хто | З'єднань |
|---|---|
| app-a, app-b: 2 екземпляри x пул 10 | 20 |
| web-migrate (лише під час запуску) | 1 |
| ручні `psql`, сценарії `lab2.py`, тести | до 10 |
| резерв PostgreSQL для суперкористувача (`superuser_reserved_connections`) | 3 |
| **Разом** | **34 ≤ 100** |

Тобто можна запустити до 4 екземплярів з тим самим пулом (4 x 10 + 14 = 54) із запасом.
У DPC окрема база `postgres`, вона цих з'єднань не ділить.

Дослід (`python web/tools/lab2.py d26`): екземпляри перезапускаються з пулом 1, очікуванням
1 с і тайм-аутом інструкції 1,5 с; інше з'єднання тримає `FOR UPDATE` на машині 1 протягом
6 с; 12 одночасних бронювань. Результат: 2 x 503 `db_statement_timeout` (по одному на
екземпляр - ці запити взяли єдине з'єднання й чекали блокування), 10 x 503
`db_pool_exhausted`, усі з `Retry-After`, найдовша відповідь 1,6 с. Після повернення
типових параметрів бронювання - 201.

##### Д2.7. План запиту

[plan_d27.py](../web/tools/plan_d27.py) створює окрему базу `laundry_plan` у тому самому
`web-postgres` (демодані не змінюються), застосовує міграції без
[003_cycle_list_index.sql](../web/migrations/003_cycle_list_index.sql), генерує 1000 студентів і
100 000 циклів (`generate_series`, кожні 7 циклів з однаковим `created_at`) і виконує
`ANALYZE`. Потім знімає `EXPLAIN (ANALYZE, BUFFERS)` першої й наступної сторінки списку
О1.5 (`limit 20 + 1`, користувач 42 - 100 циклів), застосовує міграцію 003 з індексом
`(user_id, created_at DESC, id DESC)`, знову `ANALYZE` і ті самі запити. Послідовне сканування
не вимикалося.

| Запит | До індексу | Після індексу |
|---|---|---|
| Перша сторінка | `Seq Scan` + `Sort` (top-N heapsort): 14,1 мс, 1435 буферів, відкинуто 99 900 рядків | `Index Scan using ix_cycle_user_created`: 0,23 мс, 27 буферів |
| Наступна сторінка (курсор) | `Seq Scan` + `Sort`: 22,9 мс, 4293 буфери | `Index Scan` (+ `Index Only Scan` у підзапитах, що знаходять пару курсора): 0,53 мс, 75 буферів |

Без індексу база читає всю таблицю (1429 сторінок), відкидає 99 900 чужих рядків і
сортує решту. З індексом рядки користувача вже лежать у потрібному порядку: база
читає перші 21 запис індексу й зупиняється (`Limit`). Кількість прочитаних сторінок
більше не залежить від розміру таблиці, лише від `limit`. Повні плани - у
[web/results/d27-plan/](../web/results/d27-plan/).

```powershell
python web/tools/plan_d27.py
```

#### ЛР3. Вхід і доступ

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О3.1. Вхід та автентифікація | [auth.py](../web/backend/auth.py), [007_auth.sql](../web/migrations/007_auth.sql), [008_auth_tokens.sql](../web/migrations/008_auth_tokens.sql) | JWT Bearer, `POST /v1/auth/login`, `POST /v1/auth/logout`, `GET /v1/me`. Паролі зберігаються у вигляді хешів. `X-User-Id` більше не використовується для автентифікації. |
| О3.2. Розмежування доступу | [auth.py](../web/backend/auth.py), [cycles.py](../web/backend/cycles.py), [machines.py](../web/backend/machines.py), [staff.py](../web/backend/staff.py) | Користувач працює лише зі своїми циклами. Чужі та неіснуючі записи повертають однаковий 404. Функції персоналу доступні лише ролі `staff`, інакше - 403. |
| О3.3. CORS | [main.py](../web/backend/main.py), [test_cors.py](../web/tests/test_cors.py) | Дозволені лише явно зазначені Origin. Перевірено дозволений та заборонений Origin і OPTIONS-запити. |
| О3.4. Клієнт | [api.js](../web/frontend/api.js), [app.js](../web/frontend/app.js), [index.html](../web/frontend/index.html) | Вхід і вихід користувача, передавання Bearer-токена, перевірка доступу та відображення помилок. |
| Д3.1. Відкликання JWT | [auth.py](../web/backend/auth.py), [008_auth_tokens.sql](../web/migrations/008_auth_tokens.sql) | Після виходу токен додається до списку відкликаних у PostgreSQL і більше не приймається сервером. |
| Д3.3. Обмеження спроб входу | [auth.py](../web/backend/auth.py), [009_login_rate_limit.sql](../web/migrations/009_login_rate_limit.sql), [test_login_rate_limit.py](../web/tests/test_login_rate_limit.py) | Після п'яти невдалих спроб входу - блокування на дві хвилини. Перевірено невдалий вхід, блокування та вхід після його завершення. |

##### О3.1. Вхід та автентифікація

Для автентифікації використовується JWT Bearer. Користувачі зберігаються в PostgreSQL із хешами паролів та ролями `user` і `staff`.

Реалізовано маршрути:
- `POST /v1/auth/login` - перевірка облікових даних та видача JWT;
- `POST /v1/auth/logout` - вихід із системи та відкликання токена;
- `GET /v1/me` - отримання інформації про поточного користувача.

Токен передається в заголовку `Authorization: Bearer <token>`. Заголовок `X-User-Id`, який використовувався в ЛР1-ЛР2, більше не дозволяє авторизувати запити.

Обидва екземпляри `app-a` та `app-b` використовують спільну базу PostgreSQL, тому інформація про відкликані токени доступна обом екземплярам.

##### О3.2. Розмежування доступу

Користувач бачить і змінює лише власні цикли. Чужі та неіснуючі записи повертають однаковий 404. Функції персоналу доступні лише ролі `staff`, інакше - 403. Перевірки виконуються на сервері з урахуванням автентифікованого користувача.

##### О3.3. CORS

Дозволені лише Origin зі списку `CORS_ORIGINS`, без `*`.

Для браузерного клієнта дозволяються лише явно налаштовані Origin, зокрема `http://localhost:8083` та `http://127.0.0.1:8083`.

Клієнт передає JWT через заголовок `Authorization`. Токен зберігається в пам'яті JavaScript, а не в `localStorage`.

Bearer-токен додається клієнтом до заголовка `Authorization`, тому захист CSRF для cookie-сесій не потрібний; ризик XSS залишається.

##### О3.4. Клієнт

Реалізовано форму входу та виходу, передавання JWT, відображення помилок і сценарії перевірки доступу до чужих циклів та функцій `staff`.

##### Д3.1. Відкликання JWT

Під час виходу ідентифікатор токена (`jti`) записується в таблицю `revoked_tokens`. Відкликаний або прострочений JWT більше не дозволяє виконувати захищені запити.

##### Д3.3. Обмеження спроб входу

Невдалі спроби входу обліковуються в PostgreSQL. Після п'яти помилок протягом 10 хвилин встановлюється блокування на 2 хвилини з відповіддю 429.

Механізм перевірено автоматичними тестами в [test_login_rate_limit.py](../web/tests/test_login_rate_limit.py).

##### Перевірка ЛР3

Серверні тести:

```powershell
python -m pytest web/tests -q --tb=short
```

Результат: **81 passed**.

Тести клієнта:

```powershell
node --test web/frontend/tests/*.test.mjs
```

Результат: **21 passed**.

Перевірено автентифікацію, розмежування доступу, роботу з JWT, CORS та обмеження спроб входу.

#### ЛР4. Довгі операції, події й зовнішня система

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О4.1. Асинхронна операція | [operations.py](../web/backend/operations.py), [010_async_operations.sql](../web/migrations/010_async_operations.sql), [test_operations.py](../web/tests/test_operations.py) | Запуск циклу повертає 202, Location і Retry-After. Повтор із тим самим ключем повертає ту саму операцію. Стан доступний лише власнику. |
| О4.2. Таблиця вихідних подій і публікатор | [outbox.py](../web/backend/outbox.py), [publisher.py](../web/backend/publisher.py) | Transactional Outbox, `FOR UPDATE SKIP LOCKED`, позначення подій опублікованими після підтвердження Kafka. |
| О4.3. Обробник події | [consumer.py](../web/backend/consumer.py), [simulator.py](../web/backend/simulator.py), [simulator_server.py](../web/backend/simulator_server.py), [completion.py](../web/backend/completion.py) | Ідемпотентний зовнішній виклик, транзакційна дедуплікація, збереження результату та сповіщення. Підтвердження повідомлення після COMMIT. |
| О4.4. Відновлення після керованих відмов | [lab4_recovery.py](../web/tools/lab4_recovery.py), [recovery.json](../web/results/lr4/recovery.json) | Перевірено дві керовані відмови та відновлення без повторного зовнішнього ефекту. |
| О4.5. Клієнт асинхронної операції | [api.js](../web/frontend/api.js), [app.js](../web/frontend/app.js), [index.html](../web/frontend/index.html) | Запуск циклу, опитування стану з урахуванням Retry-After, відображення результату або причини відмови. |
| Д4.1. CloudEvents 1.0 | [event_format.py](../web/backend/event_format.py) | Події публікуються у форматі CloudEvents 1.0 зі стабільним ідентифікатором. |
| Д4.2. AsyncAPI 3.0 | [asyncapi.yaml](../web/asyncapi.yaml) | Описано канал `domain-events` та повідомлення. Валідація: 0 помилок, 0 попереджень. |
| Д4.3. Наскрізна траса | [operations.py](../web/backend/operations.py), [publisher.py](../web/backend/publisher.py), [consumer.py](../web/backend/consumer.py) | Кореляція HTTP-запиту, публікації та оброблення повідомлення за ідентифікаторами. |
| Д4.4. Проблемні повідомлення | [quarantine.py](../web/backend/quarantine.py), [011_message_quarantine.sql](../web/migrations/011_message_quarantine.sql), [quarantine.json](../web/results/lr4/quarantine.json) | Три спроби з паузами, карантин та повторне оброблення зі збереженням ідентифікатора події. |

##### **О4.1. Асинхронна операція**

Для варіанта C27 «Пральня гуртожитку» реалізовано асинхронну операцію оплати та запуску заброньованого циклу.

Створено таблиці `operation`, `outbox_event`, `processed_message` та `notification`.

Реалізовано маршрути:

- `POST /v1/cycles/{id}/starts` — створення операції запуску;
- `GET /v1/operations/{op}` — отримання стану, версії та результату операції.

Запит повертає HTTP 202 із заголовками `Location` та `Retry-After`.

Стани операції: `pending → running → succeeded | failed`.

Повторний запит із тим самим `Idempotency-Key` повертає ту саму операцію. Стан операції доступний лише власнику.

Перед запуском перевіряються термін бронювання, доступність машини, обмеження потужності поверху та можливість завершення циклу до 23:00.

Перевірено конкурентний запуск десяти машин потужністю 2 кВт на поверсі з лімітом 10 кВт: приймається не більше п'яти запусків.

##### **О4.2. Таблиця вихідних подій і публікатор**

Реалізовано шаблон Transactional Outbox. Зміна предметного стану та запис події виконуються в одній транзакції PostgreSQL.

Використовуються події `cycle.held`, `cycle.start_requested`, `cycle.started` та `cycle.finished`.

Окремий сервіс `outbox-publisher` читає події порціями через `FOR UPDATE SKIP LOCKED` і публікує їх до каналу Kafka `domain-events`.

Подія містить ідентифікатор, тип, ідентифікатор і версію сутності, час та дані події. Ключ повідомлення — ідентифікатор сутності.

Поле `published_at` оновлюється лише після підтвердження брокера. Повторна публікація зберігає початковий ідентифікатор події. HTTP-запити не надсилають повідомлення до Kafka безпосередньо.

##### **О4.3. Обробник події**

Реалізовано окремий сервіс `cycle-consumer` та зовнішній симулятор контролера пральної машини з оплатою.

Симулятор підтримує маршрути `POST /start` і `GET /effects`. Затримка відповіді становить 2–5 секунд, імовірність відхилення оплати — 10%.

Зовнішній виклик виконується поза локальною транзакцією з обмеженим часом очікування. Ключем ідемпотентності є ідентифікатор операції.

Стан операції, предметні зміни, позначка дедуплікації `(handler, event_id)` та сповіщення фіксуються однією транзакцією. Повідомлення Kafka підтверджується після COMMIT.

У разі успіху цикл переходить у `running`. У разі відхилення оплати операція переходить у `failed`, бронювання скасовується, машина та потужність звільняються. Тимчасова недоступність зовнішньої системи призводить до повторної спроби.

Після завершення тривалості циклу машина та потужність звільняються, створюються подія `cycle.finished` і сповіщення.

##### **О4.4. Відновлення після керованих відмов**

Перевірено дві керовані відмови:

- `publisher_before_send` — завершення процесу публікатора до надсилання повідомлення;
- `after_external_before_commit` — завершення процесу обробника після зовнішнього ефекту, але до COMMIT.

Запуск експерименту:

```bash
python web/tools/lab4_recovery.py
```

Результати:

| Показник | Успішна операція з відмовами | Відхилена оплата |
|---|---|---|
| Стан операції | succeeded | failed |
| Зовнішні ефекти | 1 | 0 |
| Сповіщення на результат запуску | 1 | 1 |
| Оброблені повідомлення | 1 | 1 |
| Події cycle.started | 1 | 0 |
| Стан циклу | running | cancelled |
| Стан машини | running | available |
| Використана потужність | 2000 Вт | 0 Вт |
| Перезапуски публікатора | 1 | 0 |
| Перезапуски обробника | 1 | 0 |

Результат: **O4.4: ALL CHECKS PASSED**.

Після перезапуску подія не втрачається, операція завершується, повторний виклик симулятора не створює повторного зовнішнього ефекту.

Результати збережено у [recovery.json](../web/results/lr4/recovery.json).

##### **О4.5. Клієнт асинхронної операції**

Клієнт підтримує запуск заброньованого циклу та опитування стану операції за адресою `Location` з урахуванням `Retry-After`.

Відображаються поточний стан, успішний запуск або причина відмови. Повторні запити використовують той самий ключ ідемпотентності.

Збережено механізми автентифікації та контролю доступу з ЛР3.

Перевірено автоматизованими тестами та браузерним сценарієм. Результат браузерної перевірки: [browser-check.png](../web/results/lr4/browser-check.png).

##### **Д4.1. CloudEvents 1.0**

Повідомлення Kafka відповідають формату CloudEvents 1.0 та містять атрибути `specversion`, `id`, `source`, `type`, `subject`, `time`, `datacontenttype` і `data`.

Додатково передаються версія сутності та ідентифікатор HTTP-запиту за його наявності. Повторна публікація не змінює ідентифікатор події.

##### **Д4.2. AsyncAPI 3.0**

Створено контракт [asyncapi.yaml](../web/asyncapi.yaml) версії 3.0.0, який описує канал `domain-events`, структуру повідомлень та операції публікації й отримання.

Перевірено за допомогою AsyncAPI CLI.

Результат: **0 errors, 0 warnings, 1 info**. Інформаційне повідомлення стосується наявності новішої версії специфікації.

##### **Д4.3. Наскрізна траса**

Для зв'язування HTTP-запиту, публікації повідомлення та його оброблення використовуються `request_id`, `operation_id` та `event_id`.

Ідентифікатори передаються між компонентами системи та записуються до структурованих журналів.

Траса формується з журналів nginx, Web API, публікатора та обробника за ідентифікаторами однієї операції. Для збереження результату використовується файл `web/results/lr4/trace.log`.

##### **Д4.4. Проблемні повідомлення**

Реалізовано три спроби оброблення повідомлення з паузою 2 секунди між спробами.

Після вичерпання спроб повідомлення зберігається в таблиці `message_quarantine` разом із причиною помилки та початковим ідентифікатором.

Перевірено сценарій тимчасової недоступності симулятора та повторного оброблення повідомлення після його відновлення.

Запуск експерименту:

```bash
python web/tools/lab4_quarantine.py
```

| Показник | Результат |
|---|---|
| Кількість спроб до карантину | 3 |
| Початковий та повторний event_id | Однакові |
| Стан карантину після оброблення | resolved |
| Стан операції | succeeded |
| Зовнішні ефекти | 1 |
| Сповіщення на результат запуску | 1 |

Результати збережено у [quarantine.json](../web/results/lr4/quarantine.json). Повторне оброблення не створює дубльованих зовнішніх ефектів і сповіщень.

##### **Запуск ЛР4**

З кореня репозиторію:

```bash
export JWT_SECRET="${JWT_SECRET:-$(openssl rand -hex 32)}"
docker compose up -d --build nginx simulator outbox-publisher cycle-consumer
```

Запуск клієнта в окремому терміналі:

```bash
python -m http.server 8083 --directory web/frontend
```

Адреси:

- Web API — http://localhost:8080
- Браузерний клієнт — http://localhost:8083
- Симулятор — http://localhost:8084

##### **Перевірка ЛР4**

Серверні тести:

```bash
TEST_DATABASE_URL="postgresql+psycopg://app:app@127.0.0.1:5434/laundry_web" \
python -m pytest web/tests -q --tb=short
```

Результат: **113 passed**.

Тести клієнта:

```bash
docker run --rm -v "$PWD:/project" -w /project \
node:24-alpine node --test web/frontend/tests/*.mjs
```

Результат: **26 passed**.

Регресійні тести DPC-частини:

```bash
TEST_DATABASE_URL="postgresql://app:app@127.0.0.1:5433/app" \
PYTHONPATH=api python -m pytest api/tests -q --tb=short
```

Для Windows див. команди запуску DPC-тестів у розділі 6.2, ЛР4.

Результат: **86 passed**.

Загалом успішно виконано 225 тестів, включно з перевірками попередніх лабораторних робіт.

Перевірено асинхронний запуск циклів, ідемпотентність, збереження предметних інваріантів, публікацію та оброблення подій, відновлення після відмов, роботу клієнта й карантину.

ЛР4 перевірено автономно для Web-частини. Регресійні тести DPC пройдено успішно. Наскрізна інтеграція розподілу потужності між Web і DPC потребує окремої спільної перевірки.

#### ЛР5. Сповіщення через WebSocket

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О5.1 | `web/backend/ws_tickets.py`, `web/backend/ws.py`, `web/migrations/012_ws_tickets.sql`, `web/nginx/nginx.conf` | `web/tools/lab5_auth.py` - PASS |
| О5.2 | `web/backend/notification_publisher.py`, `web/backend/ws_consumer.py`, `web/backend/ws_connections.py`, `web/migrations/013_notification_outbox.sql` | `web/tools/lab5_delivery.py` - PASS |
| О5.3 | `web/backend/notifications.py`, `web/frontend/notifications.js`, `web/migrations/014_notification_positions.sql` | `web/frontend/tests/notifications.test.mjs`, `web/tools/lab5_recovery.py` - PASS |
| О5.4 | `web/frontend/app.js`, `web/frontend/api.js`, `web/frontend/index.html`, `web/frontend/style.css`, `web/frontend/notifications.js` | `web/tools/lab5_recovery.py`, `web/results/lr5/recovery.png` - PASS |
| Д5.4 | `web/tools/lab5_load.py` | `web/results/lr5/load-100.json` - 100 активних з'єднань, вимірювання пам'яті. PASS |
| Д5.5 | `web/backend/server.py` (до ЛР6 - `web/Dockerfile`), `web/nginx/nginx.conf` | `web/tools/lab5_heartbeat.py`, `web/results/lr5/heartbeat.json` - PASS |
| Д5.6 | `web/backend/ws_connections.py`, `web/backend/ws.py` | `web/tools/lab5_slow_client.py`, `web/results/lr5/slow-client.json` - PASS |
| Д5.7 | `web/nginx/nginx.conf` | `web/tools/lab5_balancing.py`, `web/results/lr5/balancing.json` - PASS |

##### О5.1. Авторизоване підключення

- `POST /v1/ws-tickets` - отримання одноразового квитка зі строком дії 30 с.
- `/v1/ws?ticket=...` - встановлення WebSocket-з'єднання.
- Квитки зберігаються у PostgreSQL у вигляді хешів та використовуються одноразово.
- Перед підключенням перевіряються квиток, `Origin` та стан JWT-сесії.
- З'єднання прив'язане до користувача та ідентифікатора JWT-сесії (`jti`).
- Після виходу JWT відкликається через `revoked_tokens`. Обидва шлюзи перевіряють стан сесії та закривають відповідні з'єднання кодом `1008`.

Перевірка:

```bash
python web/tools/lab5_auth.py
```

Результат: `O5.1 tests: ALL PASSED`.

##### О5.2. Доставка через два шлюзи

Сповіщення зберігаються у PostgreSQL у межах транзакції предметної операції. Сервіс `notification-publisher` публікує їх у Kafka-топік `notifications`.

Шлюзи використовують незалежні групи споживачів:

- `app-a` - `laundry-notifications-app-a`;
- `app-b` - `laundry-notifications-app-b`.

Кожен шлюз надсилає сповіщення локальним WebSocket-з'єднанням відповідного користувача. Повторно отримане сповіщення не застосовується клієнтом удруге.

Перевірка:

```bash
python web/tools/lab5_delivery.py
```

Підтверджено доставку двом клієнтам одного користувача через різні шлюзи, відсутність дублікатів та ізоляцію сповіщень користувачів.

Результат: `O5.2 tests: ALL PASSED`.

##### О5.3. Стрічка сповіщень і відновлення

Реалізовано маршрути:

- `GET /v1/me/notifications/head` - отримання поточної межі стрічки;
- `GET /v1/me/notifications?after=&until=&limit=` - читання історії.

Послідовні позиції сповіщень призначаються транзакційно в межах користувача за допомогою таблиці `notification_head`.

Алгоритм відновлення:

1. Встановлення WebSocket-підписки.
2. Буферизація нових сповіщень.
3. Читання межі та історії до неї.
4. Застосування накопичених сповіщень без дублікатів.
5. Після розриву - повторне підключення з новим квитком та дочитування історії від останньої застосованої позиції.

Додатково історія перевіряється кожні 5 секунд для виявлення пропущених сповіщень.

Перевірка:

```bash
node --test web/frontend/tests/notifications.test.mjs
python web/tools/lab5_recovery.py
```

Перевірено буферизацію, дедуплікацію, порядок позицій, повторне підключення та відновлення пропущених сповіщень.

##### О5.4. Клієнт сповіщень

У Web-клієнті додано блок «Мої сповіщення», який відображає:

- стан WebSocket-з'єднання;
- останню застосовану позицію;
- історію та нові сповіщення;
- номер машини та циклу;
- час створення сповіщення.

Реалізовано автоматичне перепідключення та дочитування пропущених сповіщень. Міграція `015_notification_cycle_details.sql` доповнює раніше створені сповіщення номерами машин і циклів.

Запуск клієнта:

```bash
python -m http.server 8083 --directory web/frontend
```

Перевірка:

```bash
python -m pip install playwright
python -m playwright install chromium
python web/tools/lab5_recovery.py
```

Результат: `O5.3/O5.4: ALL CHECKS PASSED`.

Свідчення: [recovery.png](../web/results/lr5/recovery.png).

##### Д5.4. Дослідження навантаження

Встановлено 100 одночасних WebSocket-з'єднань.
Споживання пам'яті контейнерів виміряно за допомогою `docker stats`.

| Шлюз | З'єднання | До навантаження, MiB | Під навантаженням, MiB | Приріст, MiB |
|---|---:|---:|---:|---:|
| app-a | 50 | 68,50 | 76,54 | 8,04 |
| app-b | 50 | 70,61 | 79,32 | 8,71 |
| Разом | 100 | 139,11 | 155,86 | 16,75 |

Усі 100 з'єднань залишилися активними.

Перевірка:

```bash
python web/tools/lab5_load.py
```

Результат: [load-100.json](../web/results/lr5/load-100.json).

##### Д5.5. Контроль з'єднання

Налаштування heartbeat Uvicorn:

- `--ws-ping-interval 10`;
- `--ws-ping-timeout 5`.

Після ЛР6 ті самі значення задано в `web/backend/server.py` (`ws_ping_interval`, `ws_ping_timeout`).

Налаштування nginx:

- `proxy_http_version 1.1`;
- `proxy_set_header Upgrade $http_upgrade`;
- `proxy_set_header Connection "upgrade"`;
- `proxy_read_timeout 60s`;
- `proxy_send_timeout 60s`.

Інтервал heartbeat (10 с) менший за час очікування проксі (60 с).

Під час експерименту справне з'єднання залишалося активним протягом 67,09 с. З'єднання клієнта, який не відповідав на PING, закрито через 5 с після надсилання PING із кодом 1011.

Перевірка:

```bash
python web/tools/lab5_heartbeat.py
```

Результат: [heartbeat.json](../web/results/lr5/heartbeat.json).

### Д5.6. Повільний клієнт

Для кожного WebSocket-з'єднання використовується обмежена черга `asyncio.Queue(maxsize=100)`.

При переповненні черга вилучається з реєстру та очищується. З'єднання закривається кодом 1013 після завершення поточного надсилання.

Контрольований тест з імітацією повільного клієнта підтвердив:

- максимальний розмір буфера - 100 повідомлень;
- виявлення переповнення;
- закриття з'єднання кодом 1013;
- продовження доставки сповіщень іншим клієнтам.

Дочитування історії після повторного підключення перевірено інтеграційним тестом О5.3.

Перевірка:

```bash
python -m web.tools.lab5_slow_client
```

Результат: [slow-client.json](../web/results/lr5/slow-client.json).

### Д5.7. Балансування з'єднань

Для балансування WebSocket-з'єднань nginx використовує алгоритм `least_conn`.

| Етап | app-a | app-b | Разом |
|---|---:|---:|---:|
| До перезапуску | 10 | 10 | 20 |
| Після перезапуску app-a | 0 | 10 | 10 |
| Після повторного підключення | 10 | 10 | 20 |

Підтверджено, що наявні з'єднання не мігрують між шлюзами. Підключення до app-a були розірвані, а підключення до app-b залишилися активними.

Після відновлення шлюзу клієнти встановили нові з'єднання.

Перевірка:

```bash
python web/tools/lab5_balancing.py
```

Результат: [balancing.json](../web/results/lr5/balancing.json).

##### Підсумкове регресійне тестування

| Компонент | Пройдено тестів | Помилки | Час виконання, с |
|---|---:|---:|---:|
| Web Backend | 113 | 0 | 16,84 |
| Web Frontend | 27 | 0 | 2,28 |
| DPC Backend | 92 | 0 | 6,76 |
| **Разом** | **232** | **0** | **25,88** |

Усі автоматизовані тести пройдено успішно.
Контракти OpenAPI та AsyncAPI валідні.
Перевірки О5.1-О5.4 та Д5.4-Д5.7 виконано успішно.
Регресійних помилок після реалізації Web ЛР5 не виявлено.

#### ЛР6. Зміна системи та поступове оновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О6.1. Планована зміна картки | [programs.py](../web/backend/programs.py), [backfill.py](../web/backend/backfill.py), міграції [016](../web/migrations/016_program_power_expand.sql), [017](../web/migrations/017_program_power_validate.sql), [018](../web/migrations/018_program_power_contract.sql) | [test_lab6.py](../web/tests/test_lab6.py); дослід повернення - [rollback.json](../web/results/lab6/rollback.json) |
| О6.2. Сумісність версій | [event_format.py](../web/backend/event_format.py) (`schema_version`), збережені запити й події - [fixtures/lab5](../web/tests/fixtures/lab5) | [test_compat.py](../web/tests/test_compat.py): 23 запити попередньої версії з прапорцем і без, події обох форматів |
| О6.3. Коректне завершення | [server.py](../web/backend/server.py), [drain.py](../web/backend/drain.py), [ws.py](../web/backend/ws.py), [consumer.py](../web/backend/consumer.py), `GET /ready` у [main.py](../web/backend/main.py) | [test_lab6.py](../web/tests/test_lab6.py); дослід із SIGTERM - [drain.json](../web/results/lab6/drain.json) |
| О6.4. Оновлення під навантаженням | [lab6.py](../web/tools/lab6.py), [compose.lab6.yaml](../web/compose.lab6.yaml), [nginx.conf](../web/nginx/nginx.conf) | [rolling.json](../web/results/lab6/rolling.json): 9 739 запитів, 2 технічних помилок |
| Д6.1. Запис рішення | [adr-001-program-power.md](../docs/web/adr-001-program-power.md) | Альтернативи, ціна, межа й перевірки |
| Д6.2. Канаркове оновлення | [routing/canary.conf](../web/nginx/routing/canary.conf), сервіс `app-canary` | [canary.json](../web/results/lab6/canary.json): справна й зіпсована канарка |
| Д6.3. Сервіс прапорців | [flags_server.py](../web/backend/flags_server.py), [flags.py](../web/backend/flags.py), сервіс `flags` | [test_lab6.py](../web/tests/test_lab6.py); [flags.json](../web/results/lab6/flags.json) |

Д6.4 (кілька вузлів) не виконувався: стенд працює на одному комп'ютері.

Попередня версія (N) - коміт `87bb196` (стан після ЛР5), нова (N+1) - поточна. Досліди йдуть на окремому
стенді `laundry-lab6` з іншими портами й власною базою, робочий стенд вони не змінюють:

```bash
python web/tools/lab6.py images     # образи laundry-web:lab5 (git archive 87bb196) і laundry-web:lab6
python web/tools/lab6.py all        # усі досліди
python web/tools/lab6.py down       # прибрати стенд
```

##### О6.1. Програми різної потужності й тривалості

Зміна з картки C27: «програми прання й сушіння різної потужності та тривалості. Запит клієнта
попередньої версії без вибору програми використовує попередні параметри циклу».

Раніше програми відрізнялися тривалістю й ціною, а потужність завжди була потужністю машини.
Додано програми з власною потужністю:

| Програма | Машина | Тривалість | Ціна | Потужність |
|---|---|---|---|---|
| `eco_wash` | пральна | 90 хв | 40,00 грн | 1200 Вт |
| `delicate_wash` | пральна | 40 хв | 45,00 грн | 1500 Вт |
| `eco_dry` | сушильна | 70 хв | 30,00 грн | 1000 Вт |

Запит без `program` дає `standard_wash` (60 хв, 50 грн) або `standard_dry` (45 хв, 40 грн) з потужністю
машини, тобто попередні параметри. Потужність зберігається в циклі (`cycle.program_power_w`); запуск,
відмова оплати й завершення беруть `coalesce(program_power_w, machine.power_w)`, тому поверх резервує
й звільняє одне число. Чому саме так - [ADR-001](../docs/web/adr-001-program-power.md).

План зміни:

| Крок | Дія | Команда | Чи можна повернути N |
|---|---|---|---|
| 1. Розширення | Необов'язкова колонка, ширший перелік програм | `docker compose up -d` застосовує 016 і 017 | Так, N колонки не бачить |
| 2. Оновлення | Обробник і публікатори, потім app-a, app-b | розд. О6.4 | Так |
| 3. Дозаповнення | Порціями по 1000 рядків, поки система працює | `docker compose exec app-a python -m web.backend.backfill` | Так |
| 4. Старих процесів немає | Повторити дозаповнення й перевірити: 0 порожніх | `... -m web.backend.backfill --check` | Так, але тоді дозаповнити ще раз |
| 5. Нова поведінка | Увімкнути прапорець | `docker compose exec flags python -m web.backend.flags_server set program_power on` | **Ні**, поки є активні цикли нових програм |
| 6. Скорочення | `NOT NULL`, далі прибрати `coalesce` і прапорець | `WEB_MIGRATE_TO=018 docker compose run --rm web-migrate` | **Ні** |

Друге дозаповнення потрібне, бо N могла створити рядки без значення вже після першого. Команду можна
перервати й запустити знову. Міграція 018 не входить у звичайний запуск, а якщо порожні рядки є,
відхиляється цілком.

**Межа повернення - вмикання прапорця (крок 5).** До нього достатньо запустити попередні образи app-a,
app-b, обробника й публікаторів; схему бази змінювати назад не треба.

Стан даних після повернення:

- цикли, створені N+1, лишаються й читаються; колонка `program_power_w` лишається, N її ігнорує;
- нові рядки N мають у ній NULL, тому перед кроком 5 дозаповнення треба повторити.

Після кроку 5 вимкнений прапорець лише закриває нові бронювання. Уже створений `eco_wash` нікуди не
зникає, а N під час його завершення звільнила б 2000 Вт замість 1200. Якщо все ж треба повернути N,
спершу вимикають прапорець і чекають, поки активних циклів нових програм не лишиться. Після 018 N не
може створити цикл узагалі, тож помилки виправляють лише новою версією. Видалити нові цикли чи колонку -
це втрата даних, а не повернення.

Дослід `python web/tools/lab6.py rollback` проходить усі кроки й перевіряє межу з обох боків:

- N після повернення читає цикли N+1, бронює й запускає; її нові рядки мають NULL (1);
- 018 до другого дозаповнення відхилено, база не змінилася;
- обробник N не зміг завершити `eco_wash`: спроба звільнити 2000 Вт із зарезервованих 1200 дала
  `Floor power accounting mismatch`, цикл лишився `running`. N+1 завершив його й звільнив 1200 Вт;
- N після 018 відповідає на бронювання вільної машини `409 machine_busy` і нічого не записує. Це неправда:
  будь-яке порушене обмеження N видає за зайняту машину. У N+1 за 409 вважається лише порушення
  унікальності, решта - 500.

Останній пункт важливий і для О6.4: якби 018 застосували рано, відмови N виглядали б предметними й не
потрапили б у технічні помилки.

##### О6.2. Сумісність версій

`python web/tools/lab6.py capture` записав зі справжньої попередньої версії 23 запити клієнта з
відповідями й повідомлення Kafka. `test_compat.py` повторює їх на новому коді (без контейнерів) двічі: з
вимкненим і ввімкненим прапорцем. Код стану, заголовки, поля й типи мають збігтися, а програма,
тривалість, ціна, версія, код помилки - ще й за значенням. Нове поле у відповіді дозволене.

```bash
python -m pytest web/tests/test_compat.py -q
```

| Хто читає | Що читає | Результат | Де перевірено |
|---|---|---|---|
| Сервер N+1 | Запити клієнта N | Ті самі відповіді, додано `power_w` | `test_saved_client_requests` |
| Сервер N+1 | Запит без `program` | Попередні параметри циклу | `test_booking_without_program_uses_previous_parameters` |
| Клієнт N | Відповіді N+1 | Невідоме поле ігнорується (`pickCycle`) | `api.test.mjs` |
| Клієнт N+1 | Сервер N без `/v1/programs` | 404 - чотири попередні програми | `versions.test.mjs` |
| Сервер N+1 | Рядки N (`program_power_w` = NULL) | Потужність машини | `test_rows_of_previous_version_are_read_and_filled` |
| Сервер N | База після 016-017 і рядки N+1 | Працює | `lab6.py rolling`, `rollback` |
| Сервер N | База після 018 | **Не може бронювати** | `lab6.py rollback` |
| Обробник N+1 | Подія N (CloudEvents, без `schema_version`) | Обробляється один раз | `test_saved_event_is_processed_once` |
| Обробник N+1 | Подія до CloudEvents (з карантину) | Обробляється один раз | той самий тест |
| Обробник N | Подія N+1, прапорець вимкнено | Обробляється | `lab6.py rollback` |
| Обробник N | Активний цикл нової програми | **Несумісно**: звільнить не ту потужність | `lab6.py rollback` |
| Обробник N+1 | Подія з невідомою `schema_version` | Карантин (Д4.4), а не мовчазна обробка | `test_unknown_schema_version_is_not_processed_silently` |

Старий розбір подій лишається: повідомлення попередньої версії можуть повернутися з карантину командою
`replay` будь-коли. Версію пише той, хто створює подію, тому публікатор іншої версії її не спотворює.

##### О6.3. Коректне завершення

Після SIGTERM сервер (`python -m web.backend.server`):

1. `/ready` відповідає 503 `draining`, до відповідей додається `Connection: close`. `/health` лишається 200:
   процес живий, перезапускати його не треба.
2. Нові WebSocket отримують 503 ще до використання квитка, і nginx передає їх іншому шлюзу. Відкриті
   закриваються кодом 1012 не разом, а у випадкові моменти протягом кількох секунд.
3. Через `DRAIN_DELAY_S` (5 с) закривається сокет, що слухає порт. Саме це, а не `/ready`, фізично
   припиняє приймання: nginx отримує відмову в з'єднанні й одразу йде до іншого екземпляра.
4. Розпочаті запити завершуються, найдовше `SHUTDOWN_TIMEOUT_S` (15 с, більше за бюджет запиту 12 с).
5. Зупиняються фонові потоки, закривається пул з'єднань, код виходу 0. Docker чекає 35 с
   (`stop_grace_period`), тож SIGKILL не потрібен.

Обробник після сигналу не бере нових повідомлень, поточне доводить до запису в базу й лише тоді
підтверджує. Сигнал під час паузи між спробами лишає повідомлення непідтвердженим: його обробить
наступний процес. Публікатори завершують розпочату порцію. До ЛР6 ці три процеси SIGTERM ігнорували (PID 1
без власного обробника), і Docker убивав їх після очікування.

Дослід `python web/tools/lab6.py drain`:

| Спостереження | Результат |
|---|---|
| `/ready` = 503, `/health` = 200 | з 1,0 с після команди зупинки |
| Нових з'єднань немає | з 5,9 с |
| Бронювання, розпочате до закриття сокета | 201 на 6,4 с, уже після закриття |
| Повна зупинка | 9,6 с, код виходу 0 |
| WebSocket | 6 з 12 були на app-a: усі закрито кодом 1012 між 0,85 і 2,63 с, перепідключення до 2,0 с |
| Обробник під час зовнішнього виклику | Розпочата операція `succeeded`, наступна лишилась `pending`; зупинка 5,5 с |
| Після перезапуску обробника | Обидві операції завершено, по одному зовнішньому ефекту й сповіщенню |

##### О6.4. Поступове оновлення під навантаженням

`python web/tools/lab6.py rolling` починає з чистої бази й двох екземплярів N, додає 20 000 старих циклів і під
навантаженням виконує розширення схеми, оновлення обробників, app-a, app-b, ще одну заміну app-a (вже
N+1) і дозаповнення.

- **Навантаження.** 12 потоків клієнта N: список машин, список циклів, бронювання, зміна програми,
  скасування, частина циклів запускається. Ще 8 WebSocket-клієнтів слухають сповіщення.
- **Правило підрахунку.** Рахується кожен HTTP-запит, автоматичних повторів немає (вони приховали б
  помилки). Технічна помилка - розрив, тайм-аут, 5xx, 429 або неочікуваний 4xx. Відмови
  `409 machine_busy` і `409 floor_power_limit` - правила пральні, вони рахуються окремо.

Результат ([rolling.json](../web/results/lab6/rolling.json)): 9 739 запитів за 155,6 с, технічних помилок 2 (0,021 %, допуск 0,5 %).
Предметні відмови: 538 x 409 machine_busy. Затримка p50 95,1 мс, p95 235,9 мс.

| Крок | Тривалість, с | Запитів | Помилок |
|---|---:|---:|---:|
| Міграції 016, 017 | 5,4 | 538 | 0 |
| Обробник і публікатори -> N+1 | 44,6 | 4500 | 0 |
| app-a: N -> N+1 | 10,0 | 570 | 1 |
| app-b: N -> N+1 | 11,6 | 683 | 1 |
| app-a: N+1 -> N+1 | 12,7 | 829 | 0 |
| Дозаповнення 21 194 рядків | 6,6 | 451 | 0 |

WebSocket: 20 закриттів (код 1012 - 20), найдовша перерва 2,6 с, отримано 21 сповіщень.
Помилки: `PATCH cycles 502` на кроці 3; `POST cycles 502` на кроці 4. Обидві - під час зупинки процесу N: він розриває з'єднання, яким nginx
щойно надіслав запит (`Connection reset by peer` у журналі nginx), а POST і PATCH nginx сам не повторює.
Заміна N+1 -> N+1 на кроці 5 помилок не дала: там діє О6.3. Клієнт О2.4 повторює такий POST із тим самим
ключем, тут повтори вимкнено навмисно.
Крок 2 довгий, бо процеси N не реагують на SIGTERM і Docker чекає весь `stop_grace_period`.

Кінець оновлення - не лише HTTP: кожна операція завершилась успішно з одним зовнішнім ефектом, `used_w`
поверхів збігається з активними циклами, усі сповіщення отримано по порядку без пропусків і дублів.

Щоб це працювало, змінено три речі: nginx перечитує адреси контейнерів із DNS Docker (`resolve`), сервер
тримає незайняті з'єднання довше за nginx (75 с проти 60 с), клієнт сповіщень перепідключається після
випадкової паузи, а не рівно через 2 с.

Оновити робочий стенд, по одному сервісу:

```bash
docker compose build app-a app-b cycle-consumer outbox-publisher notification-publisher flags
docker compose run --rm web-migrate
docker compose up -d --no-deps cycle-consumer outbox-publisher notification-publisher flags
docker compose up -d --no-deps --wait app-a
docker compose up -d --no-deps --wait app-b
```

Під час першого переходу з ЛР5 спершу треба перестворити nginx (`docker compose up -d --no-deps nginx`):
у нього змінилися конфігурація й том, і це коротка перерва. Далі nginx не чіпають.

##### Д6.2. Канаркове оновлення

`routing/canary.conf` спрямовує 10 % сесій на `app-canary`. Частка береться за хешем токена, тому
користувач лишається на одній версії. Умова зупинки: після 50 запитів канарки помилок понад 1 %.
Перемикання - `nginx -s reload`, без розриву запитів.

| Канарка | Запитів | Частка канарки | Помилок канарки | Помилок основних | Рішення |
|---|---:|---:|---:|---:|---|
| Справна | 2100 | 5,4 % | 0 з 114 | 0 | лишити через 12,7 с |
| Зіпсована | 1050 | 6,4 % | 14 з 67 | 0 | зупинити через 4,1 с |

Після рішення «зупинити» канарка не отримала жодного запиту. Перемикання маршруту не розірвало жодного
запиту.

Зіпсована версія має тайм-аут інструкції бази 1 мс. `/health` і `/ready` у неї зелені, тож дефект видно лише
на справжньому трафіку. Канарка зменшує кількість зачеплених користувачів, але не до нуля.

##### Д6.3. Сервіс прапорців

Сервіс `flags` зберігає прапорці на томі й віддає їх через `GET /flags`. Змінити прапорець можна лише командою
всередині контейнера, порт назовні не відкрито. Екземпляри читають значення раз на секунду у фоні,
запити беруть його з пам'яті.

```bash
docker compose exec flags python -m web.backend.flags_server list
docker compose exec flags python -m web.backend.flags_server set program_power on
```

Дослід `python web/tools/lab6.py flags`: зміна видна на обох екземплярах через 0,7-1,1 с без перезапуску.
Коли сервіс зупинено, діє останнє відоме значення; процес, що стартував без сервісу, вважає прапорець
вимкненим.

Близько секунди екземпляри можуть бачити різні значення. Для `program_power` це безпечно: гірший
випадок - 422 на бронювання нової програми, і він не зберігається під ключем ідемпотентності.

### 6.2. Розподілені та паралельні обчислення

#### ЛР1. Сервіс із чергою та модель виконання

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О1.1. Приймання запитів і стани | [api/app/cycle_starts.py](../api/app/cycle_starts.py) — HTTP-маршрути та керування станами; [migrations/001_cycle_starts.sql](../migrations/001_cycle_starts.sql) — таблиці PostgreSQL | [Тести](../api/tests/test_cycle_starts.py): 14 пройдено. Перевірено HTTP 202, GET-маршрути, переходи станів та оброблення помилок. `done` і `rejected` підтверджено з PostgreSQL. |
| О1.2. Обмежена черга й перевантаження | [api/app/admission.py](../api/app/admission.py): `asyncio.Queue(maxsize=QUEUE_CAPACITY)`, бронювання місця однією дією, 429 з `Retry-After`; використання в маршруті - [api/app/cycle_starts.py](../api/app/cycle_starts.py) | [Тести](../api/tests/test_admission.py) без бази. Дослід «Заповнена черга» ([розділ 7](#7-досліди)): місткість 50 не перевищена, усі 600 відповідей 429 мають `Retry-After`, відхилені запити не записані в базу, p95 `/health` - 7,8 мс. Файли в [results/o12-queue-full/](../results/o12-queue-full/) |
| О1.3. Пул обробників | [api/app/workers.py](../api/app/workers.py): рівно `WORKERS` корутин; повільна оплата - [api/app/payment.py](../api/app/payment.py); запуск пулу - [api/app/main.py](../api/app/main.py) | [Тести](../api/tests/test_workers.py) без бази. Дослід «Пул обробників і час етапів» ([розділ 7](#7-досліди)): одночасно обробляється не більше 1 і 4 запитів, 30 запитів - 14,2 с і 4,2 с. Файли в [results/o13-o15-pool/](../results/o13-o15-pool/) |
| О1.4. Синхронізований доступ до спільного ресурсу | [api/app/resource.py](../api/app/resource.py): `start_cycle()` і `release_cycle()`, режими `unprotected` і `locked` (`pg_advisory_xact_lock` для машини, `SELECT FOR UPDATE` для поверху) | [Тести](../api/tests/test_resource.py) на окремих даних PostgreSQL: без синхронізації відтворено подвійне бронювання машини й перевищення ліміту потужності, із синхронізацією інваріанти збережено; оплата виконується поза критичною секцією. Дослід: без синхронізації порушення у 20 з 20 раундів, із синхронізацією - у 0 з 20, [summary.json](../results/o14-resource/summary.json) |
| О1.5. Час виконання й метрики | [api/app/timing.py](../api/app/timing.py): чотири позначки `time.perf_counter()` і перцентилі етапів; перша видача - `GET /v1/cycle-starts/{id}` у [api/app/cycle_starts.py](../api/app/cycle_starts.py); `/metrics` - [api/app/metrics.py](../api/app/metrics.py) | [Тести](../api/tests/test_timing.py) без бази. Той самий дослід: до читання 0 позначок видачі, після - по одній на запит, порядок позначок не порушено. [summary.json](../results/o13-o15-pool/summary.json) |


##### О1.1. Приймання запитів і стани

Реалізовано HTTP-маршрути в [api/app/cycle_starts.py](../api/app/cycle_starts.py):

- `POST /v1/cycle-starts` - приймає запит, зберігає його в PostgreSQL зі станом `queued` і повертає HTTP 202 із заголовком `Location`.
- `GET /v1/cycle-starts/{id}` - повертає поточний стан запиту та результат оброблення.
- `GET /v1/floor-power/{id}` - повертає ліміт, використану й доступну потужність поверху.

**Переходи станів:** `queued → processing → done | rejected | failed`.

- `done` - успішне виконання;
- `rejected` - порушення предметного правила;
- `failed` - технічна помилка оброблення.

Методи `DbStore.mark_processing()` і `DbStore.finish()` забезпечують переходи лише з допустимих попередніх станів. Дані зберігаються в таблицях `cycle_start` і `floor_power`, створених SQL-міграціями.

###### Перевірка

```powershell
python -m pytest api/tests/test_cycle_starts.py -v
```

Результат - **14 passed**. Перевірено маршрути, авторизацію, валідацію запитів, переходи станів та оброблення помилок.

Додатково виконано перевірку з Docker Compose і PostgreSQL:

- Запит на 2000 Вт для поверху 3: `202 → queued → done`.
- Запит на 5000 Вт для поверху 2 (ліміт 4000 Вт): `202 → queued → rejected`, причина - `floor 2 power limit exceeded`.
- Після відхилення потужність поверху залишилася незмінною: `used_w = 0`, `invariant_ok = true`.

Стан `failed` перевірено автоматичними тестами з імітацією помилок оплати та оброблення.

##### О1.2. Обмежена черга й перевантаження

Запити `POST /v1/cycle-starts` від Web потрапляють в обмежену чергу місткості
`QUEUE_CAPACITY` (типово 50). Код - [api/app/admission.py](../api/app/admission.py).

**Примітив синхронізації.** Сервіс api працює в одному циклі подій asyncio, тому використано
`asyncio.Queue(maxsize=QUEUE_CAPACITY)`. Обробник пулу О1.3 бере запит через
`await queue.get()`. Якщо черга порожня, корутина обробника призупиняється: вона не
крутиться в циклі перевірок і не займає процесор, а чекає в списку очікувачів черги.
Коли маршрут кладе новий запит, черга будить рівно одного обробника, решта спить далі.
Поки обробники чекають, цикл подій продовжує приймати HTTP-запити.

**Перевантаження.** Маршрут ніколи не чекає місця в черзі. Якщо місця немає, запит одразу
отримує 429 у форматі Problem Details із заголовком `Retry-After` (`RETRY_AFTER_S`, типово 1 с)
і в чергу не потрапляє, рядок у базі для нього не створюється. Тому пам'ять не росте, а
приймання інших запитів і `/health` не блокуються.

**Перевірка й зайняття місця - одна дія.** Маршрут спочатку бронює місце (`reserve()`), потім
записує рядок у базу і лише тоді кладе запит у чергу (`commit()`). Між перевіркою «чи є
місце» і бронюванням немає `await`, а цикл подій перемикає корутини лише на `await`. Тому
два запити не можуть одночасно зайняти одне останнє місце. Якби перевіряти місце, потім
писати в базу і тільки потім класти в чергу, за час запису в базу інші запити могли б
зайняти чергу, і прийнятий запит довелося б відкочувати. Заброньовані місця враховуються в
місткості: `довжина черги + броні <= QUEUE_CAPACITY`. Якщо запис у базу не вдався або
такий `cycle_id` уже приймали, бронь повертається (`release()`).

Параметри:

| Змінна | Типово | Що задає |
|---|---|---|
| `QUEUE_CAPACITY` | 50 | Місткість черги |
| `RETRY_AFTER_S` | 1 | Значення `Retry-After` у відповіді 429, секунди |
| `WORKERS` | 4 | Кількість обробників (О1.3) |

У `/metrics` додано об'єкт `queue`: `capacity`, `length`, `reserved`, `max_depth`
(найбільша зайнятість черги разом із бронями з моменту запуску), `accepted` і `refused_429`.

###### Перевірка

Тести [api/tests/test_admission.py](../api/tests/test_admission.py) не потребують бази:

```bash
python -m pytest api/tests -q
```

Перевірено, що:
- з 200 одночасних запитів на чергу місткістю 5 приймається рівно 5, решта отримують відмову, а черга разом із бронями жодного разу не перевищує 5;
- відхилений запит не змінює черги;
- бронь повертається, якщо запис у базу не вдався, а місце, звільнене обробником, знову доступне;
- обробник на порожній черзі чекає і прокидається одразу після появи запиту;
- маршрут повертає 202, поки є місце, далі 429 з `Retry-After` і `application/problem+json`, а відхилений запит не записується в базу;
- `/health` відповідає, коли черга заповнена.

Дослід «Заповнена черга» описано в [розділі 7](#7-досліди).


##### О1.3. Пул обробників

Під час запуску api створює рівно `WORKERS` корутин (типово 4), які читають одну чергу О1.2.
Код - [api/app/workers.py](../api/app/workers.py), клас `WorkerPool`.

Що обробник робить із кожним запитом:

1. Чекає на `await queue.get()`. Порожня черга процесор не займає.
2. Ставить стан `processing`.
3. Чекає оплату - повільний виклик із картки, 200-700 мс ([api/app/payment.py](../api/app/payment.py)).
4. Виконує предметну зміну - виділяє потужність поверху (О1.4). Критична секція є лише тут, оплата до неї не входить.
5. Записує кінцевий стан `done`, `rejected` або `failed` і бере наступний запит. Помилка одного запиту обробника не зупиняє.

**Чому оплата не блокує приймання.** Оплата - це `await asyncio.sleep(...)`. На час очікування
корутина віддає керування циклу подій, і він приймає нові запити та виконує інших обробників.
Звичайний `time.sleep` зупинив би весь сервіс. Окремі процеси тут не потрібні: обробник майже весь
час чекає, а не рахує. Для обчислень у ЛР2 використано процеси.

Кількість обробників задає змінна `WORKERS`. `PAYMENT_MIN_MS`, `PAYMENT_MAX_MS` і
`PAYMENT_FAIL_RATE` (частка збоїв оплати) змінюють повільний виклик.

###### Перевірка

```bash
python -m pytest api/tests/test_workers.py api/tests/test_timing.py -v
```

Результат - **9 passed**. Для О1.3 перевірено, що одночасно обробляється рівно `WORKERS` запитів,
кожен запит отримує кінцевий стан, а повільна оплата не блокує цикл подій.

##### О1.4. Синхронізований доступ до спільного ресурсу

Реалізовано синхронізований доступ до спільних ресурсів системи: потужності електромережі поверху та зайнятості пральних і сушильних машин.

У файлі `api/app/resource.py` реалізовано функцію `start_cycle()`, яка перевіряє наявність активного циклу для машини та доступну потужність поверху перед запуском нового циклу.

Для демонстрації проблем конкурентного доступу передбачено два режими:

- `unprotected` — робота без синхронізації, у якій можна відтворити порушення інваріантів;
- `locked` — захищений режим із використанням `pg_advisory_xact_lock` для блокування машини та `SELECT FOR UPDATE` для блокування поверху.

Перевірка умов і зміна ресурсу виконуються в межах однієї транзакції. Це забезпечує атомарність операції та запобігає одночасному бронюванню однієї машини і перевищенню ліміту потужності поверху.

Для перевірки створено окремі тестові дані в PostgreSQL. Тести демонструють порушення інваріантів у режимі без синхронізації та їх збереження в захищеному режимі.

Також перевірено, що повільна операція оплати завершується до початку операції виділення ресурсу.

Додатково реалізовано звільнення виділеної потужності після завершення циклу у функції `release_cycle()`. Передбачено захист від повторного звільнення ресурсу.

Тестування виконано за допомогою `pytest`.

Перевірено:
- подвійне бронювання однієї машини без синхронізації;
- перевищення ліміту потужності без синхронізації;
- запобігання подвійному бронюванню із синхронізацією;
- збереження ліміту потужності із синхронізацією;
- виконання повільної оплати поза критичною секцією;
- звільнення потужності та захист від повторного звільнення;
- оброблення запиту для невідомого циклу.

Результат тестування: 42 тести пройшли успішно (42 passed).

Дослід порівняння режимів: [tools/workload/o14_resource.py](../tools/workload/o14_resource.py). У кожному
раунді 10 запитів одночасно викликають `start_cycle()` на окремому тестовому поверсі 90 (перед раундом
очищується, після досліду видаляється). Сценарій «машина» - 10 запитів на одну машину, сценарій
«поверх» - 10 запитів по 1000 Вт на різні машини при ліміті поверху 4000 Вт. По 20 раундів на
кожний режим і сценарій.

| Показник | `unprotected` | `locked` |
|---|---:|---:|
| Машина: раундів із порушенням | 20 з 20 | 0 з 20 |
| Машина: прийнято запитів у раунді (мін-макс) | 8-10 | 1-1 |
| Машина: активних циклів на одній машині (макс.) | 10 | 1 |
| Поверх: раундів із порушенням | 20 з 20 | 0 з 20 |
| Поверх: прийнято запитів у раунді (мін-макс) | 10-10 | 4-4 |
| Поверх: зайнята потужність при ліміті 4000 Вт (макс.) | 10000 Вт | 4000 Вт |
| Час раунду, медіана / макс., мс (машина) | 77,9 / 139,3 | 5,1 / 8,4 |
| Час раунду, медіана / макс., мс (поверх) | 63,3 / 88,2 | 13,0 / 52,6 |

Без синхронізації всі запити читають однаковий стан (машина вільна, `used_w = 0`), тому кожний
вирішує, що ресурс доступний, і на машині одночасно опиняється до 10 циклів, а потужність поверху
перевищує ліміт у 2,5 раза. Із синхронізацією `pg_advisory_xact_lock` і `SELECT FOR UPDATE`
серіалізують перевірку й зміну: машину отримує рівно один запит, на поверх - рівно 4 запити по 1000 Вт.
Час у режимі `unprotected` більший лише через штучне вікно 50 мс (`_UNPROTECTED_RACE_WINDOW_S`), яким
відтворюється гонка; самі блокування додають мілісекунди.

Запуск (стенд піднято, `docker compose up -d`):

```bash
mkdir -p results/o14-resource
docker compose exec -T api python - < tools/workload/o14_resource.py > results/o14-resource/summary.json
```

Свідчення: [results/o14-resource/summary.json](../results/o14-resource/summary.json).

##### О1.5. Час виконання й метрики

Для кожного запиту api ставить чотири позначки монотонним годинником `time.perf_counter()`. Він
не стрибає, коли змінюють системний час. Код - [api/app/timing.py](../api/app/timing.py).

| Позначка | Коли ставиться |
|---|---|
| `received` | Маршрут отримав `POST /v1/cycle-starts`, до бази й черги |
| `started` | Обробник узяв запит із черги |
| `finished` | Оброблення завершено |
| `delivered` | Перший `GET`, який повернув кінцевий стан. Якщо результат ще не читали, позначки немає. Повторні `GET` її не змінюють |

| Інтервал | Від чого до чого | Що означає |
|---|---|---|
| `queue_wait_ms` | `received` -> `started` | Очікування в черзі |
| `processing_ms` | `started` -> `finished` | Оплата й виділення потужності |
| `delivery_wait_ms` | `finished` -> `delivered` | Результат готовий, але його ще не прочитали |
| `service_ms` | `received` -> `finished` | Повне виконання запиту в сервісі |

Перші три інтервали повертає `GET /v1/cycle-starts/{id}` в об'єкті `timing`. Порядок позначок
`received <= started <= finished <= delivered` перевіряється для кожного запиту, порушення рахує
`order_errors`.

**Що є в `GET /metrics`:**

| Поле | Значення |
|---|---|
| `queue_length` | Довжина черги |
| `processing` | Скільки запитів зараз в обробленні |
| `rejected_429` | Скільки запитів відхилено через повну чергу |
| `stages_ms` | p50, p95 і p99 для кожного інтервалу. Поруч указано сам інтервал (`interval`) і вибірку (`sample`): останні 1000 запитів цього процесу api |
| `latency_ms` | p50, p95 і p99 часу HTTP-відповіді |

**Час відповіді HTTP - не час виконання.** `POST` відповідає 202 одразу після запису в базу й чергу,
а оплата ще попереду. Тому `latency_ms` і `service_ms` - різні величини, і їх не можна порівнювати
як одну.

Позначки живуть у пам'яті процесу. Після перезапуску api вони зникають, бо значення монотонного
годинника різних процесів не порівнюються.

###### Перевірка

Тести - та сама команда, що в О1.3. Для О1.5 перевірено, що до кінцевого стану позначки видачі
немає, її ставить лише перше читання, позначки йдуть по порядку, а `/metrics` називає інтервал і
вибірку. Дослід «Пул обробників і час етапів» описано в [розділі 7](#7-досліди).


#### ЛР2. Паралельний чисельний розрахунок

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О2.1. Паралельне інтегрування | [api/app/integral.py](../api/app/integral.py) - функція картки, первісна, методи, поділ без пропусків і перекриття; [api/app/parallel.py](../api/app/parallel.py) - пул процесів, локальні суми, об'єднання; [api/app/compute.py](../api/app/compute.py) - `POST /v1/compute` | [Тести](../api/tests/test_compute.py): 1, 2 і 4 процеси дають той самий результат у межах допуску, кожну частину рахує окремий процес, частини покривають усі точки рівно один раз. Дослід «Точність»: усі 9 розрахунків (3 методи x 1, 2, 4 процеси) мають відносну похибку не більше 3·10^-14 при допуску 10^-6. [o21.csv](../results/lr2/accuracy/o21.csv) |
| О2.2. Дослідження точності | Тестова функція `exp` і порядок `kahan` у [integral.py](../api/app/integral.py) | [Тести](../api/tests/test_integral.py): на [0; 16] функція картки інтегрується точно; на exp(t/4) відношення похибок для n і 2n - 4 і 16. Дослід: порядок збіжності 2,00 (прямокутники, трапеції) і 4,00 (Сімпсон). [o22.csv](../results/lr2/accuracy/o22.csv) |
| О2.3. Прискорення та причина обмеження | Час по складниках і профілювання частин (`profile`) у [parallel.py](../api/app/parallel.py); сценарій [tools/workload/lr2.py](../tools/workload/lr2.py) | Apple M1 (4 + 4 ядра): T1 = 4,70 с, S4 = 3,43, E4 = 0,86. Гіпотеза про нерівномірність частин підтверджена: 16 частин замість 4 дали S4 = 3,60, E4 = 0,90. [speedup-baseline](../results/lr2/speedup-baseline/), [speedup-profile](../results/lr2/speedup-profile/), [speedup-parts16](../results/lr2/speedup-parts16/) |
| О2.4. Спільна сума та локальні результати | Режими `mode`: `none`, `lock`, `local` у [parallel.py](../api/app/parallel.py) (`_part`) | [Тести](../api/tests/test_compute.py): `lock` і `local` у межах допуску. Дослід: без синхронізації загублено 0,20-0,24 % суми для 2 процесів і 0,59-0,67 % для 4, `lock` і `local` - точно. [shared-sum](../results/lr2/shared-sum/) |
| Д2.4. Порядок сумування | `order`: `sequential`, `pairwise`, `kahan` - клас `Accumulator` у [integral.py](../api/app/integral.py) | [Тест](../api/tests/test_integral.py) на мільйоні доданків 0,1. Таблиця для n і 2n - [d24.csv](../results/lr2/accuracy/d24.csv) |
| Д2.6. Скасування розрахунку | `async`, `GET` і `DELETE /v1/compute/{id}` у [compute.py](../api/app/compute.py); перевірка сигналу між порціями в [parallel.py](../api/app/parallel.py) | [Тести](../api/tests/test_compute.py): після `DELETE` активних частин 0 менш ніж за 1 с, стан `cancelled`, результату немає. Дослід: 0,030-0,035 с. [cancel](../results/lr2/cancel/) |

Усі досліди ЛР2 запускає [tools/workload/lr2.py](../tools/workload/lr2.py) (розділ 7).

##### Що рахується

Розділ 4 картки C27: потужність пральні впродовж дня
P(t) = P0 + P1·sin²(πt/16) кВт, де t - години від 8:00, проміжок [0; 16] (з 8:00 до 24:00).
Інтеграл - енергія пральні за день, кВт·год. Картка не задає чисел, тому взято
P0 = 3 кВт (базове навантаження: освітлення, вентиляція, черговий режим машин) і P1 = 9 кВт
(додаткове навантаження в пік); їх можна змінити змінними `COMPUTE_P0_KW` і `COMPUTE_P1_KW`.

Еталон - через первісну F(t) = (P0 + P1/2)·t - (4·P1/π)·sin(πt/8): F(16) - F(0) = (3 + 4,5)·16 = **120 кВт·год**.

##### О2.1. Паралельне інтегрування

`POST /v1/compute` приймає `a`, `b`, `n`, `workers`, `method` (`midpoint`, `trapezoid`,
`simpson`) і `order` (`sequential`, `pairwise`, `kahan`) і повертає `value`, `reference`,
`error`, `rel_error`, `wall_s`, `workers`, а також складники часу й опис частин.

Схема розрахунку:

1. **Послідовно.** Перевірка параметрів, створення пулу з `workers` процесів.
2. **Послідовно.** Поділ номерів точок сітки на `workers` суміжних частин
   `[k·N/p; (k+1)·N/p)`: межа кожної частини - початок наступної, тож пропусків і перекриття
   немає. N = n для прямокутників і n + 1 вузлів для трапецій і Сімпсона.
3. **Паралельно.** Кожен процес обчислює суму зважених значень функції у своїх точках. Вага
   залежить від глобального номера вузла (1/2 на кінцях для трапецій; 1, 4, 2, ..., 4, 1 для
   Сімпсона), тому поділ не змінює набору доданків.
4. **Послідовно.** Батьківський процес отримує суми частин, складає їх у порядку номерів
   частин (не в порядку завершення, тож результат не залежить від того, хто закінчив першим),
   множить на h (на h/3 для Сімпсона) і порівнює з еталоном. Пул завершується.

Послідовна частина - кроки 1, 2 і 4: запуск і завершення пулу, поділ, передавання параметрів
частинам і об'єднання p чисел. Обсяг послідовної роботи не залежить від n.

Процеси, а не потоки: обчислення - чистий Python, і в потоках інтерпретатор CPython
виконував би їх по черзі. Пул створюється з методом запуску `forkserver`
(`COMPUTE_START_METHOD`). Розрахунок іде в окремому потоці api (`asyncio.to_thread`), тому
цикл подій і далі приймає запити, а `/health` відповідає під час розрахунку.

Перевірка (n = 1 000 000, [0; 16], 120 кВт·год):

| Метод | p | Значення, кВт·год | Відносна похибка |
|---|---|---|---|
| midpoint | 1 / 2 / 4 | 119,999999999999 / 120,000000000000 / 120,000000000000 | 1,2·10^-14 / 2,5·10^-15 / 1,2·10^-15 |
| trapezoid | 1 / 2 / 4 | 120,000000000000 / 120,000000000001 / 119,999999999998 | 3,4·10^-15 / 1,1·10^-14 / 1,3·10^-14 |
| simpson | 1 / 2 / 4 | 120,000000000002 / 119,999999999997 / 119,999999999999 | 1,4·10^-14 / 2,8·10^-14 / 6,3·10^-15 |

Усі результати в межах допуску 10^-6. Невеликі відмінності між p - це округлення: суми
частин складаються в іншому порядку.

```bash
python -m pytest api/tests -q
curl -X POST http://localhost:8000/v1/compute -H "Authorization: Bearer dev-token" \
  -H "Content-Type: application/json" -d '{"a": 0, "b": 16, "n": 20000000, "workers": 4}'
```

##### О2.2. Дослідження точності

**Межа похибки методу** на [a; b] з кроком h:
прямокутники - (b - a)·h²/24·max|f''|, трапеції - (b - a)·h²/12·max|f''|,
Сімпсон - (b - a)·h⁴/180·max|f⁗|. Для функції картки
f(t) = P0 + P1/2 - (P1/2)·cos(πt/8), тому max|f''| = P1·π²/128 ≈ 0,69 і max|f⁗| = P1·π⁴/8192 ≈ 0,11.

**Чому на [0; 16] похибка методу дорівнює нулю.** f - це стала плюс косинус із періодом 16,
а проміжок - рівно один період. Сума значень cos(πt/8) у n рівновіддалених точках повного
періоду дорівнює нулю для n ≥ 2, тому прямокутники й трапеції дають точне значення, а
Сімпсон, як комбінація трапецій для n і n/2, - для n ≥ 4. Межі з формул вище (наприклад,
1,2·10^-4 для прямокутників при n = 1000) - лише оцінки зверху, а фактична похибка
1,4·10^-14 - це округлення. Тому для порядку збіжності потрібна інша тестова функція, а не
лише інший проміжок: на exp(t/4) (`"function": "exp"`) похибка методу ніде не зникає.
Основний розрахунок теми лишився без змін (типово `function` = `card`).

**Допуск округлення.** Сума N додатних доданків має похибку округлення не більше ніж
приблизно N·u відносно результату, u = 2^-53 ≈ 1,1·10^-16. Для найбільшого дозволеного
n = 2·10^8 це 2,2·10^-8, для n дослідів прискорення (4·10^7) - 4,4·10^-9. Допуск 10^-6 більший
за обидві оцінки щонайменше в 45 разів і водночас покриває межу методу для функції картки на
[0; 16] уже з n = 1000 (9,9·10^-7 відносно 120). Фактичні похибки округлення значно менші за
оцінку N·u (до 5·10^-14), бо помилки округлення окремих додавань частково компенсуються.

Похибки для n і 2n (4 процеси, порядок `kahan`, щоб округлення не заважало):

| Функція | Метод | n | Похибка | Межа методу | e(n)/e(2n) | Порядок |
|---|---|---|---|---|---|---|
| exp(t/4) | midpoint | 1000 / 2000 | -1,43·10^-4 / -3,57·10^-5 | 5,8·10^-4 / 1,5·10^-4 | 4,00 | 2,00 |
| exp(t/4) | trapezoid | 1000 / 2000 | 2,86·10^-4 / 7,15·10^-5 | 1,2·10^-3 / 2,9·10^-4 | 4,00 | 2,00 |
| exp(t/4) | simpson | 100 / 200 | 3,05·10^-6 / 1,91·10^-7 | 1,2·10^-5 / 7,8·10^-7 | 16,00 | 4,00 |
| P(t) картки | усі три | 1000 / 2000 (Сімпсон 100 / 200) | 0 - 1,4·10^-14 | 3,9·10^-7 - 2,4·10^-4 | - | - |

Порядок збіжності log2(e(n)/e(2n)) збігся з теоретичним: 2 для прямокутників і трапецій,
4 для Сімпсона. Похибки на exp(t/4) менші за межі методу й щонайменше в 10^4 разів більші
за межу округлення, тож відношення не спотворене округленням. Знаки похибок прямокутників і
трапецій протилежні, а за модулем похибка трапецій удвічі більша - як і передбачає теорія.

##### О2.3. Прискорення та причина обмеження

**Середовище.** MacBook Air, Apple M1: 8 фізичних ядер - 4 продуктивні (P) і 4 енергоефективні
(E), без Hyper-Threading, тому логічних процесорів теж 8; macOS 15.6.1. Сервіс api працює в
Docker Desktop, контейнер бачить 8 процесорів; Python 3.14, пул `forkserver`.

**Що входить у час.** T_p - поле `wall_s` відповіді: запуск пулу (спільні об'єкти й p процесів,
очікування, поки стартують усі), передавання частин, обчислення, отримання сум, об'єднання й
завершення пулу. HTTP і JSON не входять; повний час із боку клієнта теж записано
(`client_s` у `runs.csv`). Кожну складову вимірює `time.perf_counter` у батьківському процесі
та в частинах.

**Умови.** n = 40 000 000, `midpoint`, [0; 16]; T1 = 4,70 с > 1 с. Для кожного p 5 вимірювань;
p чергуються в кожному повторі (1, 2, 4, 1, 2, 4, ...), тож повільна зміна стану машини діє на
всі p однаково. Перший прогрівальний запуск не враховано. Комп'ютер на живленні від мережі,
інші важкі програми закрито.

| p | T_p, с (медіана) | Розкид, с | Вимірювань | S_p = T1/T_p | E_p = S_p/p |
|---|---|---|---|---|---|
| 1 | 4,701 | 0,514 | 5 | 1,00 | 1,00 |
| 2 | 2,401 | 0,562 | 5 | 1,96 | 0,98 |
| 4 | 1,371 | 0,224 | 5 | 3,43 | 0,86 |

Складники часу (медіани), с:

| p | Запуск пулу | Передавання частин | Найдовша частина | Найкоротша частина | Отримання | Завершення пулу | Поза обчисленням |
|---|---|---|---|---|---|---|---|
| 1 | 0,015 | 0,000 | 4,681 | 4,681 | 0,002 | 0,004 | 0,020 |
| 2 | 0,025 | 0,000 | 2,374 | 2,323 | 0,000 | 0,003 | 0,028 |
| 4 | 0,028 | 0,001 | 1,342 | 1,271 | 0,000 | 0,002 | 0,029 |

**Профілювання.** Окремий запуск із cProfile у кожній частині
(`lr2.py speedup --label profile --profile --repeats 1`; профайлер сповільнює розрахунок
більш ніж удвічі, тому ці часи не входять у таблицю прискорення). У кожній частині понад 99 %
часу - обчислення: функція `terms` (значення P(t) у точках порції) - 1,71 с власного часу,
`math.sin` - 0,89 с, сумування - 0,15 с (p = 4, частина 0). Очікувань і обміну даними
всередині частин немає. Частини при p = 4 тривали 2,83; 2,84; 2,89 і 2,97 с - різниця до 5 %
при однаковій кількості точок.

Що з цього видно:
- Послідовна частина (запуск і завершення пулу, об'єднання) - 0,029 с, тобто 2 % від T4. За
  законом Амдала вона дозволила б S4 ≈ 3,9, тож головним обмеженням вона не є.
- Розрахунок закінчується, коли закінчиться найповільніша частина. При p = 4 найдовша
  частина на 5,5 % довша за найкоротшу (1,342 проти 1,271 с), і решта процесів цей час простоює.
- Навіть найкоротша частина (1,271 с) довша за T1/4 = 1,170 с: коли працюють чотири процеси,
  кожна точка рахується приблизно на 9 % повільніше, ніж в одному процесі.

**Гіпотеза.** Частина втрат при p = 4 - нерівномірність частин за статичного поділу: процеси,
що закінчили раніше, простоюють до кінця найповільнішої частини. Якщо поділити ту саму роботу
на більше дрібніших частин, процес, що звільнився, візьме наступну частину, і простій
скоротиться до часу однієї невеликої частини. Прогноз: T4 зменшиться приблизно на ту
різницю частин (до 5 %), E4 зросте з 0,86 до близько 0,9.

**Змінено один параметр** - кількість частин: 4 частини на процес (`parts` = 4·p), тобто 16 для
p = 4. Задача (n, метод, проміжок) і точність ті самі, профайлер вимкнено:
`lr2.py speedup --label parts16 --parts-per-worker 4`.

| p | T_p, с (медіана) | Розкид, с | Вимірювань | S_p | E_p |
|---|---|---|---|---|---|
| 1 | 4,566 | 0,173 | 5 | 1,00 | 1,00 |
| 2 | 2,337 | 0,071 | 5 | 1,95 | 0,98 |
| 4 | 1,267 | 0,047 | 5 | 3,60 | 0,90 |

**Висновок.** Гіпотезу підтверджено: T4 зменшився з 1,371 до 1,267 с (на 7,6 %), E4 зріс з 0,86 до
0,90, а розкид при p = 4 зменшився з 0,224 до 0,047 с. При p = 2 зміни немає (E2 = 0,98 в обох
серіях), бо там частини й так майже рівні (2,374 проти 2,323 с). T1 у другій серії на 3 %
менший (4,57 проти 4,70 с), але це в межах розкиду першої серії (0,51 с); S_p кожної серії
рахується від її власного T1.

Решта втрат (E4 = 0,90) - сповільнення кожної точки, коли одночасно працюють чотири процеси.
Профіль не показує в програмі ні очікувань, ні спільних даних між частинами, тож причина поза
кодом розрахунку. Імовірні причини - спільні ресурси кластера продуктивних ядер M1 (частота
кластера й спільний кеш L2), розподіл процесорів віртуальної машини Docker між ядрами P і E
та пасивне охолодження MacBook Air. Окремо ці причини не перевірялися, і параметрами програми
їх не усунути.

Для серії з 16 частинами таблицю складників не наведено: частин більше, ніж процесів, тому
«передавання частин» там означає очікування частини в черзі пулу, а «найдовша частина» - одну
з 16 частин, а не роботу процесу.

##### О2.4. Спільна сума та локальні результати

Параметр `mode`:
- `local` (типово) - кожна частина повертає свою суму, складання - лише в батьківському процесі.
  Спільних змінних немає.
- `lock` - частини після кожної порції з `batch` точок додають суму порції до спільної
  змінної під блокуванням (`multiprocessing.Lock`).
- `none` - те саме без блокування. Лише для досліду.

Спільна змінна - `multiprocessing.RawValue("d")` у спільній пам'яті: звичайна змінна в кожному
процесі своя, і додавання в дочірніх процесах батьківський процес не побачив би.
`total.value += s` - це три кроки: прочитати, додати, записати. Якщо два процеси прочитали те
саме старе значення, запис другого затирає додавання першого, і порція губиться. Доданки
додатні, тому втрата оновлень лише зменшує суму.

Дослід: n = 4 000 000, порція 100 точок, тобто 40 000 додавань до спільної суми; кожен режим
і кожне p - 3 повтори.

| Режим | p | Значення, кВт·год (медіана) | Загублено суми | Загублено додавань (приблизно) | У допуску | Час, с (медіана) |
|---|---|---|---|---|---|---|
| none | 1 | 120,000000000 | 0 | 0 | 3 з 3 | 0,562 |
| none | 2 | 119,716283651 | 0,20-0,24 % | 79-95 з 40 000 | 0 з 3 | 0,294 |
| none | 4 | 119,254917735 | 0,59-0,67 % | 235-267 з 40 000 | 0 з 3 | 0,169 |
| lock | 1 | 120,000000000 | 0 | 0 | 3 з 3 | 0,561 |
| lock | 2 | 120,000000000 | 0 | 0 | 3 з 3 | 0,297 |
| lock | 4 | 120,000000000 | 0 | 0 | 3 з 3 | 0,171 |
| local | 1 | 120,000000000 | 0 | 0 | 3 з 3 | 0,472 |
| local | 2 | 120,000000000 | 0 | 0 | 3 з 3 | 0,247 |
| local | 4 | 120,000000000 | 0 | 0 | 3 з 3 | 0,149 |

Без синхронізації з одним процесом втрат немає, а з 2 і 4 процесами вони є в кожному
повторі й ростуть із кількістю процесів, бо частіше збігаються «прочитати - записати» різних
процесів. Кількість втрат від запуску до запуску різна - вона залежить від планування процесів.
`lock` і `local` дають еталон у межах допуску. `local` найшвидший: у ньому немає звертань до
спільної пам'яті й блокування; `lock` майже не повільніший за `none`, бо блокування береться
лише раз на 100 точок. Тому основний режим - `local`.

##### Д2.4. Порядок сумування

`order`: `sequential` - зліва направо; `pairwise` - попарне дерево (усередині порції пари
сусідів, порції об'єднуються так само попарно); `kahan` - компенсоване сумування Кехена.
Той самий порядок використовується і для об'єднання сум частин.

| n | Порядок | Похибка, кВт·год | Відносна похибка |
|---|---|---|---|
| 10 000 000 | sequential | -3,4·10^-12 | 2,9·10^-14 |
| 10 000 000 | pairwise | 0 | 0 |
| 10 000 000 | kahan | 0 | 0 |
| 20 000 000 | sequential | -6,2·10^-12 | 5,2·10^-14 |
| 20 000 000 | pairwise | 0 | 0 |
| 20 000 000 | kahan | 0 | 0 |

`midpoint`, [0; 16], 4 процеси. Для функції картки похибка методу на [0; 16] нульова (О2.2),
тож у таблиці лише округлення. За послідовного сумування воно росте з n (приблизно вдвічі при
подвоєнні n), попарне й компенсоване дали точне число 120. Попарне й компенсоване потребують
більше операцій на доданок; у цьому досліді час вимірювався один раз, тому для порівняння
швидкості він не використовується.

##### Д2.6. Скасування розрахунку

З `"async": true` `POST /v1/compute` одразу повертає 202 і `Location`; `GET /v1/compute/{id}`
показує стан (`running`, `done`, `cancelled`, `failed`) і `active_parts` - скільки частин
ще обчислюється. `DELETE /v1/compute/{id}` встановлює спільну подію скасування
(`multiprocessing.Event`). Частини перевіряють її після кожної порції з 100 000 точок
(`COMPUTE_PORTION`; одна порція - близько 12 мс) і завершуються, лічильник активних частин
зменшується, стан стає `cancelled`, результат не видається.

Дослід: n = 200 000 000, 4 процеси, скасування через 0,5 с після того, як працюють усі 4 частини,
3 повтори: `DELETE` - 202, активних частин 0 через 0,035; 0,030 і 0,034 с (разом з інтервалом
опитування 0,02 с), стан `cancelled`, результату немає.

#### ЛР3. Розподілена обробка в Ray і відновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О3.1. Виконання задач у Ray | `api/app/ray_tasks.py`, `api/app/main.py` | Виконання задач у кластері Ray, успішне завершення запитів: усі 10 запитів О3.2 і 60 запитів Д3.4 (0 мс) - `done`. [o32-in-flight.json](../results/lr3/o32-in-flight.json) |
| О3.2. Обмеження незавершених задач | `api/app/config.py`, `api/app/workers.py`, `api/app/ray_tasks.py` | 10 запитів завершено, максимальна кількість незавершених задач - 2 при ліміті 2. [o32-in-flight.json](../results/lr3/o32-in-flight.json) |
| О3.3. Атомарне приймання ефекту | `api/app/resource.py`, `migrations/006_cycle_start_effects.sql` | Повторна доставка ефекту не змінює ресурс повторно. [o33-effects.txt](../results/lr3/o33-effects.txt) |
| О3.4. Відмова та відновлення | `api/app/ray_tasks.py`, `api/app/faults.py` | Керована відмова, автоматичний повтор задачі, збереження інваріанта. [o34-failure.json](../results/lr3/o34-failure.json), [o34-logs.txt](../results/lr3/o34-logs.txt) |
| Д3.3. Ідемпотентність HTTP API | `api/app/cycle_starts.py`, `migrations/007_idempotency_keys.sql` | Перевірка одночасних повторів та конфлікту ключа. [d33-idempotency.txt](../results/lr3/d33-idempotency.txt) |
| Д3.4. Повільний приймач | `api/app/ray_tasks.py`, `tools/workload/lr3_backpressure.py` | Порівняння пропускної здатності, p95 та частки 429. [0 мс](../results/lr3/d34-delay-0ms.txt), [1500 мс](../results/lr3/d34-delay-1500ms.txt) |

##### О3.1. Виконання задач у Ray

У режимі `EXECUTION=ray` оброблення прийнятих запитів виконується розподіленими задачами Ray.

Виконавець імітує оплату та передає результат внутрішньому приймачу ефектів API.
Предметний ресурс змінюється приймачем у PostgreSQL.

Для системних відмов виконавця налаштовано `max_retries=3`.
Ключ ефекту `cycle_id` залишається незмінним під час повторів.

##### О3.2. Обмеження кількості незавершених задач

Параметр `IN_FLIGHT_LIMIT` обмежує кількість одночасно незавершених задач Ray. Решта запитів очікують у черзі ЛР1.

Результати досліду:

- прийнято 10 запитів;
- успішно завершено 10 запитів;
- `ray_in_flight_limit = 2`;
- `ray_in_flight_peak = 2`;
- максимальна глибина черги - 8;
- після завершення черга порожня.

Обмеження кількості незавершених задач не порушено. Свідчення: [o32-in-flight.json](../results/lr3/o32-in-flight.json).

##### О3.3. Атомарне приймання ефекту

Ключ ефекту зберігається в таблиці `cycle_start_effect`.

Перевірка наявності ефекту, зміна предметного ресурсу
та збереження рішення виконуються в одній транзакції PostgreSQL.

При повторній доставці повертається раніше збережене рішення без повторного виділення потужності.

Перевірку виконано за допомогою `tools/workload/lr3_effects.py`: повторна доставка вже прийнятого ефекту двічі повертає збережене рішення `done`, потужність поверху, кількість ефектів (1) і виділень (1) не змінюються. Свідчення: [o33-effects.txt](../results/lr3/o33-effects.txt).

##### О3.4. Відмова та відновлення

Керована відмова активується файлом `/faults/after_effect_before_ack`.

Після фіксації ефекту виконавець аварійно завершується. Ray автоматично повторює задачу, а приймач розпізнає
раніше збережений ефект.

Результати досліду:

- перший виконавець: PID 642;
- повторний виконавець: PID 701;
- у журналі зафіксовано `fault.hit` та `effect.replayed`;
- кінцевий стан запиту - `done`;
- кількість записів ефекту - 1;
- кількість виділень потужності - 1;
- потужність поверху 3 до досліду - 634000 Вт;
- потужність після досліду - 636000 Вт (запит на 2000 Вт додано один раз);
- інваріант збережено.

Свідчення: [o34-failure.json](../results/lr3/o34-failure.json) (перевірки), [o34-logs.txt](../results/lr3/o34-logs.txt) (журнал `fault.hit`, повтор задачі, `effect.replayed`).

##### Д3.3. Ідемпотентність HTTP API

Заголовок `Idempotency-Key` використовується для розпізнавання повторних HTTP-запитів.

Ключі зберігаються в таблиці `cycle_start_idempotency`.
Запити з однаковим ключем серіалізуються за допомогою блокування PostgreSQL.

За результатами тесту `tools/workload/lr3_idempotency.py`:

- 8 одночасних однакових запитів: один HTTP 202, сім HTTP 200;
- кількість унікальних ID - 1;
- повторний запит з тим самим тілом - HTTP 200;
- той самий ключ з іншим тілом - HTTP 409;
- кінцевий стан - `done`;
- потужність збільшилася на 2000 Вт;
- інваріант збережено.

Свідчення: [d33-idempotency.txt](../results/lr3/d33-idempotency.txt).

##### Д3.4. Повільний приймач і зворотний тиск

Затримка приймача задається параметром `RECEIVER_DELAY_MS`.

Умови досліду: 60 запитів, інтенсивність 4 запити/с,
місткість черги 10, ліміт незавершених задач Ray - 2.

| Показник | 0 мс | 1500 мс |
|---|---:|---:|
| Прийняті запити (202) | 60 | 25 |
| Відхилені запити (429) | 0 | 35 |
| Завершені запити | 60 | 25 |
| Пропускна здатність, зап/с | 3,71 | 0,92 |
| P95 повного виконання, мс | 1707,251 | 12488,913 |
| Частка 429, % | 0 | 58,33 |
| Максимальна глибина черги | 6 | 10 |
| Максимальна кількість задач Ray | 2 | 2 |

При уповільненні приймача пропускна здатність зменшується, а запити довше очікують у черзі.

Після заповнення черги нові запити отримують HTTP 429.
Таким чином, механізм зворотного тиску не допускає необмеженого накопичення запитів.

Дослід відтворюється за допомогою `tools/workload/lr3_backpressure.py`. Свідчення: [d34-delay-0ms.txt](../results/lr3/d34-delay-0ms.txt), [d34-delay-1500ms.txt](../results/lr3/d34-delay-1500ms.txt).

Пункти Д3.1 та Д3.2 не обрано.

##### Запуск дослідів ЛР3

Усі досліди ЛР3 запускає один сценарій (стенд уже піднято, `docker compose up -d`):

```bash
python3 -m venv .venv-lr3 && .venv-lr3/bin/pip install httpx
.venv-lr3/bin/python tools/workload/lr3_all.py          # усі досліди
.venv-lr3/bin/python tools/workload/lr3_all.py d34      # лише вибрані: o32 d33 o33 o34 d34
```

Сценарій перезапускає `ray-head`, `ray-worker` і `api` з умовами досліду (`EXECUTION=ray`,
`QUEUE_CAPACITY=10`, `IN_FLIGHT_LIMIT=2`, `RECEIVER_DELAY_MS` 0 або 1500), О3.2 і О3.4 виконує сам,
Д3.3, О3.3 і Д3.4 - сценаріями `lr3_*.py`, а наприкінці повертає `api` до значень із `.env`.
Результати й підсумок перевірок - у [results/lr3/](../results/lr3/) ([summary.json](../results/lr3/summary.json)).

Docker Desktop має обмежену пам'ять (на MacBook Air M1 - 3,8 ГБ), тому перед запуском варто зупинити
сервіси, не потрібні для ЛР3 (Spark, Kafka, Grafana, Prometheus, частину Web): інакше `ray-head` не
запускає сервер клієнтів (`Starting Ray client server failed`). Після дослідів - `docker compose up -d`.

#### ЛР4. Пакетний звіт у Spark

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О4.1. Підготовка даних | [laundry_data.py](../spark/jobs/laundry_data.py) | 500 000 рядків у Parquet, seed = 27, гарячий ключ — 40 %. [Параметри набору](../results/lr4/dataset-large.json). |
| О4.2. Пакетний звіт | [report.py](../spark/jobs/report.py), [reports.py](../api/app/reports.py) | Звіт завантаження машин за годинами та API оновлення звіту. |
| О4.3. Порівняння з еталоном | [laundry_reference.py](../spark/jobs/laundry_reference.py) | 300 груп, точний збіг цілих показників, допуск 1e-9 для дробових. [Результати](../results/lr4/core-check.json). |
| О4.4. Дослідження перекосу | [lr4_experiments.py](../tools/workload/lr4_experiments.py) | Фізичні плани, метрики стадій, порівняння способів обробки гарячого ключа. |
| О4.5. Відновлення після відмови | [lr4_failure.py](../tools/workload/lr4_failure.py) | Примусове завершення активного executor. Після відновлення звіт збігається з еталоном. |
| Д4.1. Salting та AQE | [report.py](../spark/jobs/report.py) | Порівняння обох способів на однаковому наборі даних. |
| Д4.2. Broadcast Join | [report.py](../spark/jobs/report.py) | Порівняння Broadcast Hash Join і Sort Merge Join. |
| Д4.3. Атомарна публікація | [report.py](../spark/jobs/report.py), [lr4_failure.py](../tools/workload/lr4_failure.py) | Під час оновлення доступний попередній звіт. Часткових результатів не виявлено. |
| Д4.4. Кількість partitions | [lr4_experiments.py](../tools/workload/lr4_experiments.py) | Порівняння 8, 16 та 32 розділів. |

##### О4.1. Підготовка даних

Створено генератор синтетичної історії циклів прання та довідника гуртожитків у форматі Parquet.

| Параметр | Значення |
|---|---:|
| Малий набір | 5 000 рядків |
| Великий набір | 500 000 рядків |
| Кількість гуртожитків | 20 |
| Seed | 27 |
| Кількість рядків гарячого ключа | 200 000 |
| Частка гарячого ключа | 40 % |
| Розмір великого набору | 8,664 MiB |

Параметри генерації збережено в [dataset-small.json](../results/lr4/dataset-small.json) та [dataset-large.json](../results/lr4/dataset-large.json).

##### О4.2–О4.3. Пакетний звіт та еталон

У Spark реалізовано об'єднання історії циклів із довідником гуртожитків та групування за гуртожитком і годиною.

Цикли, що перетинають межу години, розподіляються між відповідними часовими інтервалами. Інтервали мають вигляд [початок, кінець).

Звіт містить кількість циклів, суму хвилин завантаження, середню тривалість завантаження та частку використання машин.

Реалізовано маршрути:

- `POST /v1/reports/main/refresh` — асинхронне оновлення звіту;
- `GET /v1/reports/main` — стан обчислення та опублікований звіт;
- `GET /v1/reports/main/reference` — незалежний еталон.

Еталон обчислюється засобами Python без використання Spark. Цілі показники порівнюються точно, дробові — з допуском 1e-9.

На малому наборі отримано 300 груп та 202 405 хвилин завантаження. Результати повністю збігаються з еталоном.

Свідчення: [core-check.json](../results/lr4/core-check.json).

##### О4.4, Д4.1, Д4.2, Д4.4. Дослідження продуктивності

Експерименти виконано на однаковому наборі з 500 000 рядків. Перед запуском сформульовано [гіпотези](../results/lr4/experiments/hypotheses.json).

| Режим | Partitions | Час обчислення, с | Загальний час, с | Збіг з еталоном |
|---|---:|---:|---:|---|
| Baseline | 16 | 11,358 | 35,424 | Так |
| Salting | 16 | 14,522 | 37,175 | Так |
| AQE | 16 | 12,729 | 32,593 | Так |
| Broadcast | 16 | 10,663 | 30,622 | Так |
| Baseline | 8 | 8,616 | 29,913 | Так |
| Baseline | 32 | 10,189 | 30,229 | Так |

У фізичному плані Exchange відповідає за перерозподіл даних між розділами. Часткова агрегація дозволяє обчислювати локальні суми та лічильники перед їх об'єднанням.

У базовому режимі максимальна кількість прочитаних записів однією задачею відповідної shuffle-стадії становила 215 792, медіана — 23 686.

Після застосування Salting максимальна кількість зменшилася до 71 536 записів, медіана становила 27 541. Перекіс зменшився, однак загальний час обчислення зріс, імовірно через додаткові витрати на обробку.

AQE за використаних параметрів не забезпечив зменшення цього перекосу. Broadcast Join показав менший час обчислення порівняно з базовим Sort Merge Join.

Найменший виміряний час отримано для 8 partitions — 8,616 с. Результати є показниками окремих експериментальних запусків і не означають універсальної переваги певної конфігурації.

Свідчення:

- [Підсумки експериментів](../results/lr4/experiments/summary.json);
- [Фізичний план Baseline](../results/lr4/experiments/baseline-p16-plan.txt);
- [Фізичний план Broadcast](../results/lr4/experiments/broadcast-p16-plan.txt);
- [Метрики Baseline](../results/lr4/experiments/baseline-p16-stages.txt);
- [Метрики Salting](../results/lr4/experiments/salt-p16-stages.txt);
- [Метрики AQE](../results/lr4/experiments/aqe-p16-stages.txt).

##### О4.5, Д4.3. Відновлення та атомарна публікація

Під час формування звіту примусово завершено executor, який виконував дві активні задачі. Spark відновив обчислення, а кінцевий результат збігся з еталоном.

Новий звіт записується в окремий каталог. Після завершення обчислень покажчик на актуальний звіт оновлюється атомарно.

Результати перевірки:

- 51 читання попереднього звіту;
- 3 читання нового звіту;
- 0 часткових результатів;
- відновлення після втрати executor — успішне;
- збіг з еталоном — підтверджено.

Свідчення: [executor-failure.json](../results/lr4/executor-failure.json).

##### Перевірка ЛР4

Серверні та регресійні тести DPC.

**Linux / macOS (Bash):**

```bash
TEST_DATABASE_URL="postgresql://app:app@127.0.0.1:5433/app" PYTHONPATH=api python -m pytest api/tests -q --tb=short
```

**Windows (PowerShell, Python 3.14):**

```powershell
$env:TEST_DATABASE_URL = "postgresql://app:app@127.0.0.1:5433/app"
$env:PYTHONPATH = "api"
$env:COMPUTE_START_METHOD = "spawn"

python -c "import asyncio, pytest; asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy()); raise SystemExit(pytest.main(['api/tests', '-q', '--tb=short', '--durations=5']))"

Remove-Item Env:TEST_DATABASE_URL
Remove-Item Env:PYTHONPATH
Remove-Item Env:COMPUTE_START_METHOD
```

У Windows використовується `spawn` замість `forkserver`,
а для асинхронного підключення psycopg - `SelectorEventLoop`.
Після тестування змінні середовища видаляються.
У Python 3.14 можливі попередження про застарілий API.

Результат: **92 passed**.

Повторення експериментів:

```bash
python tools/workload/lr4_experiments.py
```

Перевірка відновлення та атомарної публікації:

```bash
python tools/workload/lr4_failure.py
```

Усі шість експериментальних конфігурацій підтвердили збіг звіту з незалежним еталоном. Перевірку відновлення після втрати executor пройдено успішно. Контракт OpenAPI валідний.

#### ЛР5. Потокова обробка, запізнення й відновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О5.1. Сценарії джерела та дублікати подій | Подія, генератор і еталон - [tools/generator/telemetry.py](../tools/generator/telemetry.py); усунення дублів `dropDuplicatesWithinWatermark(["event_id"])` у [spark/jobs/stream.py](../spark/jobs/stream.py) (`DEDUP=on`) | [Тести](../api/tests/test_panel.py) генератора й еталона. Дослід «Дублікати»: 41 повтор із 720 подій; з усуненням дублів - 720 врахованих подій і 0 розбіжностей з еталоном, без усунення - 761 подія і 17 із 20 вікон відрізняються. [duplicates/summary.json](../results/lr5/duplicates/summary.json) |
| О5.2. Агрегування за часом події | Правила вікон - [spark/jobs/panel_rules.py](../spark/jobs/panel_rules.py); потокова задача [stream.py](../spark/jobs/stream.py); таблиці [008_stream_panel.sql](../migrations/008_stream_panel.sql); `GET /v1/panel` - [api/app/panel.py](../api/app/panel.py) | Базовий дослід: усі 20 вікон (2 поверхи x 10 хв) фіналізовані й збігаються з еталоном, 5 вікон вище порогу 90 %. Останні вікна фіналізує подія-такт. [base/summary.json](../results/lr5/base/summary.json), [base/panel.json](../results/lr5/base/panel.json) |
| О5.3. Вплив допустимого запізнення | `WATERMARK_SECONDS` у [stream.py](../spark/jobs/stream.py); сценарій `late` генератора; дослід `lateness` у [tools/workload/lr5.py](../tools/workload/lr5.py) | W = 10 с: відкинуто 24 з 720 подій (3,33 %), 13 вікон відрізняються від еталона. W = 90 с: 0 відкинутих, збіг з еталоном, результат пізніше на ~79 с часу подій. [lateness/summary.json](../results/lr5/lateness/summary.json) |
| О5.4. Відновлення без повторного результату | Контрольна точка `/data/checkpoints/<STREAM_NAME>`, ідемпотентний приймач `write_batch` (облік `stream_batches` + upsert `panel_windows`) і керована відмова `after-write` у [stream.py](../spark/jobs/stream.py) | Аварія після запису мікропакета 12: після перезапуску мікропакет повторено й пропущено (`replays = 1`); `docker compose kill stream`: перезапуск з тієї самої контрольної точки. В обох випадках 20 вікон, по одному рядку на вікно, збіг із запуском без відмови. [recovery/summary.json](../results/lr5/recovery/summary.json) |
| О5.5. Порівняння з пакетним розрахунком | Пакетна задача [spark/jobs/panel_batch.py](../spark/jobs/panel_batch.py) (ті самі правила `panel_rules.py`); `POST /v1/panel/batch/refresh`, `GET /v1/panel/batch` у [panel.py](../api/app/panel.py) | Сценарій `duplicates` у межах допустимого запізнення: потік і пакет дали ті самі 20 вікон з тими самими значеннями, обидва збігаються з еталоном. [batch/summary.json](../results/lr5/batch/summary.json), [batch/batch.json](../results/lr5/batch/batch.json) |

Усі досліди ЛР5 запускає [tools/workload/lr5.py](../tools/workload/lr5.py) (розділ 7).

##### Подія та показник панелі

Тема Kafka `machine-telemetry` (1 партиція, тож порядок надходження зберігається). Подія:

```json
{"event_id": "m003-1791792010000", "floor_id": 1, "machine_id": 3, "power_w": 2000,
 "event_time": "2026-10-12T08:00:10.000Z"}
```

- `event_id` - стабільний ідентифікатор: номер машини й мітка часу в мілісекундах. Повтор
  тієї самої події має той самий `event_id`, тому за ним прибираються дублі.
- `event_time` - час вимірювання (UTC, ISO 8601 з `Z`). Вікна рахуються саме за ним, а не за
  часом надходження в Kafka.

Контрольні дані картки C27: кожна машина надсилає вимірювання кожні 10 с у спільні моменти,
неактивна машина надсилає 0 Вт. Поверх 1 - машини 1-10 (ліміт 10 000 Вт), поверх 2 - машини
11 і 12 (ліміт 4000 Вт). Цикл машини: нагрівання 2000 Вт 2 хв, прання 600 Вт 3 хв, віджим
1200 Вт 1 хв; новий цикл стартує, лише якщо номінальні 2000 Вт вміщуються в ліміт поверху.
Генератор детермінований (seed = 27): 10 хв з 08:00 до 08:10 - 720 подій
(12 машин x 60 моментів).

Показник панелі: вікно 1 хв `[початок; кінець)`, ключ `floor_id`, **середня сумарна потужність
поверху**. Рахується у два кроки:

1. сума `power_w` поверху в кожен 10-секундний момент (`window(event_time, "10 seconds")`);
2. середнє цих сум за хвилину (`window(window_time(moment), "1 minute")`).

Подія точно на межі хвилини належить наступному вікну. Поріг панелі - 90 % ліміту поверху
(`over_threshold`).

Сценарії доставки:

| Сценарій | Що відбувається | Для чого |
|---|---|---|
| `normal` | Події в порядку часу подій | О5.2, О5.4 |
| `duplicates` | 5 % подій надсилаються ще раз через 1-30 с після оригіналу (41 повтор) | О5.1, О5.5 |
| `late` | 10 % подій надходять пізніше на 1-60 с (68 подій) - контролер машини, за карткою, передає дані до 1 хв пізніше | О5.3 |

Генератор також будує незалежний еталон панелі засобами Python (без Spark). Дробові значення
порівнюються з допуском 1e-9, цілі - точно.

##### О5.2. Фіналізація вікон і подія, що просуває межу часу подій

Обидва оператори агрегування працюють у режимі `append` з `withWatermark("event_time", W)`.
У цьому режимі вікно потрапляє в результат **один раз** - коли межа часу подій (watermark =
найбільший побачений `event_time` мінус W) пройшла кінець вікна, тобто вікно вже не зміниться.
Тому `GET /v1/panel` повертає лише фіналізовані вікна, а незавершеної хвилини в панелі немає.

Після останнього вимірювання (08:09:50) нових подій немає, і межа часу подій зупинилася б на
08:09:50 - W. Тоді останні вікна не фіналізувалися б ніколи. Тому сценарій завершується
**подією-тактом**: `floor_id = 0`, `machine_id = 0`, `power_w = 0`, `event_time` = кінець
даних + 3 хв (08:13:00). Вона просуває межу до 08:13:00 - W, і всі вікна даних закриваються.
Вікна такту приймач відкидає (`data_only`), у панель і еталон вони не входять.

Такт відкидається саме після агрегування, а не фільтром перед ним: під час перевірки фільтр
`floor_id <> 0` Spark переніс у плані нижче за `withWatermark`, такт не доходив до межі часу
подій, і з `DEDUP=off` фіналізувалися лише 16 вікон із 20.

Базовий дослід (`normal`, W = 60 с): 721 повідомлення (720 подій + такт), 20 вікон, усі збігаються
з еталоном. Межа часу подій наприкінці - 08:12:00 (= 08:13:00 - 60 с). Вікна 08:08 і 08:09
записано в мікропакеті 31 - уже після такту. Вище порогу 90 %:

| Поверх | Вікно | Середня потужність, Вт | Поріг, Вт |
|---|---|---:|---:|
| 1 | 08:01-08:02 | 10 000 | 9000 |
| 1 | 08:06-08:07 | 9067 | 9000 |
| 1 | 08:07-08:08 | 10 000 | 9000 |
| 2 | 08:01-08:02 | 4000 | 3600 |
| 2 | 08:09-08:10 | 4000 | 3600 |

`GET /v1/panel` до кожного вікна додає `limit_w`, `threshold_w`, `over_threshold`, а також стан
потоку: межу часу подій, кількість вхідних рядків, відкинутих подій, записаних і повторених
мікропакетів.

##### О5.1. Дублікати

Дубль - подія з тим самим `event_id`. `dropDuplicatesWithinWatermark(["event_id"])` тримає в стані
лише ідентифікатори в межах допустимого запізнення; далі межа часу подій їх очищає, тож стан
не росте безмежно. Повтор приходить через 1-30 с, а W = 60 с, тому кожен повтор потрапляє в
горизонт усунення дублів.

| Режим | Надіслано | Враховано подій | Вікон з розбіжностями | Збіг з еталоном |
|---|---:|---:|---:|---|
| `DEDUP=on` | 762 (720 + 41 повтор + такт) | 720 | 0 з 20 | Так |
| `DEDUP=off` | 762 | 761 | 17 з 20 | Ні |

Без усунення дублів у 17 вікнах змінилася кількість подій, а в 12 із них - і середня
потужність (наприклад, поверх 1, 08:00: 8333 Вт замість 7667 Вт). У 5 вікнах повторились
лише вимірювання неактивних машин (0 Вт), тож сума не змінилася, але кількість подій - так.

##### О5.3. Вплив допустимого запізнення

**Очікування до запуску.** Сценарій `late`: 68 із 720 подій надходять на 1-60 с пізніше. При
великому W = 90 с жодна подія не буде відкинута, бо всі запізнення менші за 90 с, але результат
з'явиться пізніше приблизно на 90 - 10 = 80 с часу подій. При малому W частина подій буде
відкинута, і вікна з ними матимуть менше подій.

Межа часу подій оновлюється лише між мікропакетами (`TRIGGER_S = 2` с, тобто при прискоренні
x10 - приблизно 20 с часу подій). Крім того, рядок відкидається тоді, коли за межею вже
кінець його 10-секундного моменту, а не сам час події. Тому подія відкидається, лише якщо
запізнюється приблизно більше ніж на W + 30 с. Спершу було взято W = 30 с: поріг тоді ~60 с,
що дорівнює найбільшому запізненню сценарію, і у двох запусках відкинуто 2 і 0 подій - залежно
від того, як події розподілилися між мікропакетами. Тому для порівняння взято W = 10 с і W = 90 с.

Обидва запуски - та сама послідовність (`late`, seed = 27, порядок надходження перевірено),
1 партиція, той самий темп подання.

| W, с | Запізнілих подій | Запізнення > W | Враховано | Відкинуто | Частка відкинутих | Вікон з розбіжностями | Затримка результату, с (медіана / макс.) | Те саме в часі подій, с |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 68 | 56 | 696 | 24 | 3,33 % | 13 з 20 | 4,5 / 22,3 | 45 / 223 |
| 90 | 68 | 0 | 720 | 0 | 0,00 % | 0 з 20 | 12,4 / 28,2 | 124 / 282 |

Затримка - від надсилання першої події після кінця вікна до запису вікна в базу (`written_at`).
Кількість відкинутих подій Spark (`numRowsDroppedByWatermark`) збіглася з тією, якої не вистачає
в панелі (24 = 720 - 696).

**Чому подія поблизу межі ще може бути врахована.** При W = 10 с запізнення більше за W мали
56 подій, а відкинуто лише 24. Межа часу подій, з якою порівнюються рядки мікропакета,
обчислена за попереднім мікропакетом, тобто відстає від найбільшого побаченого часу ще на
довжину мікропакета. А рядок відкидається, лише коли вже закрите його 10-секундне вікно-момент.
Подія, яка запізнилася трохи більше ніж на W, приходить, поки її момент ще відкритий, і
потрапляє в результат.

**Висновок.** Більше допустиме запізнення - повніший результат (жодної втраченої події), але
вікна в панелі з'являються пізніше: на ~79 с часу подій при різниці W 80 с. Для картки (дані
до 1 хв пізніше) типове значення W = 60 с.

##### О5.4. Відновлення без повторного результату

Контрольна точка задачі - `/data/checkpoints/<STREAM_NAME>` у томі `data`. Spark записує в неї
зсуви Kafka кожного мікропакета до обробки і позначку `commit` - після. Якщо процес упаде між
записом у базу та позначкою `commit`, після перезапуску Spark виконає той самий мікропакет
(той самий `batch_id`) ще раз.

Приймач `foreachBatch` ідемпотентний. В одній транзакції PostgreSQL:

1. `INSERT INTO stream_batches (stream, batch_id) ... ON CONFLICT DO UPDATE SET replays = replays + 1`;
2. якщо `replays > 0` - мікропакет уже записаний, нічого не робиться (`stream.batch_replayed`);
3. інакше - upsert вікон у `panel_windows` за ключем `(floor_id, window_start)`.

Навіть якби облік мікропакетів не спрацював, upsert за ключем вікна не дає другого рядка того
самого вікна.

| Відмова | Як вмикається | Запусків задачі | Повторених мікропакетів | Вікон | Збіг із запуском без відмови |
|---|---|---:|---:|---:|---|
| `after-write` | Файл `/data/faults/stream-crash` на 40 % подання; процес завершується одразу після транзакції | 2 | 1 (мікропакет 12, пропущено) | 20, по одному на вікно | Так |
| `kill` | `docker compose kill stream` на 60 % подання, потім `docker compose up -d stream` | 2 | 0 | 20, по одному на вікно | Так |

При `kill` процес зупинився між мікропакетами, тому повторювати не було чого: Spark продовжив
із зсувів, записаних у контрольній точці. Обидва результати збігаються і з еталоном.

Ввімкнути відмову вручну:

```bash
docker compose exec stream sh -c 'echo after-write > /data/faults/stream-crash'
docker compose logs stream | grep -E 'stream.fault|stream.batch_replayed'
```

Файл видаляється, щойно відмова спрацює, тож після перезапуску задача працює звичайно.

##### О5.5. Порівняння з пакетним розрахунком

`POST /v1/panel/batch/refresh` (202, `Location: /v1/panel/batch`) запускає через spark-runner
пакетну задачу [panel_batch.py](../spark/jobs/panel_batch.py). Вона читає всю тему від початку до
кінця, прибирає дублі `dropDuplicates(["event_id"])` і рахує вікна функцією `windows()` з того
самого [panel_rules.py](../spark/jobs/panel_rules.py). Результат пишеться в окремий каталог запуску,
а покажчик `current.json` замінюється атомарно (`os.replace`). `GET /v1/panel/batch` повертає
вікна, параметри розрахунку й стан задачі.

Сценарій `duplicates` (усі повтори в межах допустимого запізнення):

| | Потік | Пакет |
|---|---|---|
| Вхідних повідомлень | 762 | 762 |
| Після усунення дублів | 720 + такт | 721 (720 + такт) |
| Вікон | 20 | 20 |
| Ключі та межі вікон | ті самі | ті самі |
| Розбіжностей значень (допуск 1e-9) | - | 0 |
| Збіг з еталоном | Так | Так |
| Час | вікна з'являються по ходу потоку | 15,7 с роботи Spark (18,4 с задача разом із запуском) |

Різниця підходів: потік дає вікна по ходу надходження й мусить відкидати занадто запізнілі
події; пакет бачить усі події одразу, тому нічого не відкидає, але результат готовий лише
після обробки всього набору.

##### Перевірка ЛР5

Стенд (із кореня; з `.env`, скопійованим із `.env.example`, або без нього - значення ЛР5 однакові):

```bash
export JWT_SECRET="$(openssl rand -hex 32)" POSTGRES_PORT=5440
docker compose up -d --build
```

Досліди (потрібен `uv`; кожен дослід перезапускає `stream`, створює тему заново й очищає таблиці
панелі):

```bash
uv run tools/workload/lr5.py base         # О5.2
uv run tools/workload/lr5.py duplicates   # О5.1
uv run tools/workload/lr5.py lateness     # О5.3 (W = 10 с і 90 с)
uv run tools/workload/lr5.py recovery     # О5.4
uv run tools/workload/lr5.py batch        # О5.5
```

Кожен дослід пише `results/lr5/<дослід>/summary.json` і завершується з кодом 0, лише якщо всі
його перевірки виконано. Усі п'ять пройдено.

Серверні тести:

```bash
PYTHONPATH=api python -m pytest api/tests -q --tb=short
```

Результат: **97 passed, 6 skipped** (пропущені тести потребують `TEST_DATABASE_URL`).
Контракт [openapi.yaml](../openapi.yaml) з маршрутами `/v1/panel`, `/v1/panel/batch`,
`/v1/panel/batch/refresh` валідний (Redocly lint).

#### ЛР6. Координація виконавців

Роль картки C27 - **балансувальник потужності поверху**: вирішує, які цикли, що чекають на старт,
отримують потужність поверху. Захищений запис - **дозвіл старту циклу**. Без перевірки покоління два
балансувальники разом можуть дозволити більше за ліміт поверху - саме це показує дослід без захисту.

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О6.1. Отримання ролі через оренду etcd | [coordinator/main.py](../coordinator/main.py) (`Role.campaign`, `_keep`, `wait_for_free_role`), [coordinator/etcd.py](../coordinator/etcd.py); `GET /v1/coordinator` - [api/app/coordination.py](../api/app/coordination.py) | Дослід «Перехід ролі»: 5 разів `stop` і 5 разів `kill`, роль переходила щоразу, покоління зростало. Від зупинки до ролі: `stop` - 0,043 с (медіана), `kill` - 4,42 с (після закінчення оренди). [failover/summary.json](../results/lr6/failover/summary.json) |
| О6.2. Захист ресурсу перевіркою покоління | Покоління - `create_revision` ключа ролі; реєстрація й перевірка - `register_generation`, `grant_permit`, `decide` у [coordination.py](../api/app/coordination.py); таблиці - [009_coordination.sql](../migrations/009_coordination.sql) | [Тести](../api/tests/test_coordination.py): застаріле, незареєстроване й відсутнє покоління відхиляються (409), реєстрація лише більшого покоління. У дослідах ресурс відхилив запис старого власника (`stale-generation`) |
| О6.3. Старий власник після паузи, перевірка історії | Керована затримка `hold_before_permit` у [main.py](../coordinator/main.py); `GET /v1/history`, `GET /v1/history/check` - `check_history` у [coordination.py](../api/app/coordination.py); дослід - [tools/workload/lr6.py](../tools/workload/lr6.py) | З захистом (`FENCING=on`, поверх 2): запис старого покоління 126 після реєстрації 128 відхилено, 4000 з 4000 Вт, перевірка `ok = true`. Без захисту (`FENCING=off`, тестовий поверх 4): запис прийнято, 6000 Вт при ліміті 4000, перевірка `ok = false`. [pause/](../results/lr6/pause/), [unprotected/](../results/lr6/unprotected/) |

##### О6.1. Роль через оренду etcd

Обидва координатори (`coordinator-a`, `coordinator-b`) однакові й працюють одночасно. Роль бере той,
хто створив ключ `/roles/floor-balancer`:

1. координатор отримує оренду (lease) зі строком `LEASE_TTL_S = 5` с;
2. одна транзакція etcd: якщо ключа немає (`create_revision == 0`) - записати ключ зі своїм ім'ям і
   цією орендою; інакше - нічого не змінювати. Тож навіть за одночасної спроби ключ створить лише
   один координатор;
3. власник продовжує оренду кожні TTL/3 ≈ 1,67 с в окремому потоці. Якщо оренда вже минула (etcd
   повертає TTL 0) або від останнього вдалого продовження минуло TTL, координатор вважає роль
   втраченою (`role.lost`) і не пише нових дозволів;
4. без ролі координатор стежить за ключем (watch) з ревізії після останньої зміни ключа, тож
   видалення ключа не губиться навіть між читанням і початком спостереження, і бере роль одразу;
5. штатна зупинка (SIGTERM від `docker compose stop`) відкликає оренду - ключ зникає одразу.

`GET /v1/coordinator` повертає власника (значення ключа), покоління (`create_revision`), залишок
оренди і покоління, зареєстроване на ресурсі:

```json
{"role": "floor-balancer", "key": "/roles/floor-balancer", "owner": "coordinator-a", "generation": 126,
 "lease_ttl_s": 4, "registered": {"generation": 126, "owner": "coordinator-a"}, "fencing": true}
```

**Від якої до якої події виміряно перехід.** Обидві точки - за годинником Docker (журнали контейнерів і
їхній стан - один годинник віртуальної машини): від зупинки старого власника до `role.acquired`
(ключ створено) і `generation.registered` (покоління прийнято ресурсом) у журналі нового. Зупинка -
для `stop` запис `coordinator.stopped` (оренду вже відкликано), для `kill` - `State.FinishedAt`
контейнера. Окремо подано час від виклику команди Docker на хості: він містить і саму команду, яка
в Docker Desktop триває 0,5-5 с.

| Зупинка | Повторів | Від зупинки до ролі, с | Від зупинки до реєстрації покоління, с | Від виклику команди до нового власника в API, с | Сама команда, с |
|---|---:|---:|---:|---:|---:|
| `stop` | 5 | 0,043 / 0,020 / 0,098 | 0,175 / 0,099 / 0,619 | 1,778 / 1,124 / 5,439 | 1,629 / 1,038 / 4,936 |
| `kill` | 5 | 4,420 / 3,530 / 5,191 | 4,559 / 3,751 / 5,293 | 5,065 / 4,101 / 5,860 | 0,728 / 0,555 / 0,889 |

(медіана / мін / макс). Покоління щоразу зростало: 218 -> 220 -> ... -> 238.

Після `stop` роль переходить за десятки мілісекунд: оренду відкликано, другий координатор отримує
подію видалення через watch. Після `kill` процес не встигає відкликати оренду, ключ зникає, лише
коли оренда закінчиться: від TTL мінус час від останнього продовження (5 - 1,67 ≈ 3,3 с) до TTL
(5 с) плюс період, з яким etcd перевіряє строки оренд. Виміряно 3,53-5,19 с - у цих межах.

##### О6.2. Покоління й перевірка на ресурсі

Покоління - `create_revision` ключа ролі: ревізія etcd, у якій ключ створено. Ревізії в кластері лише
зростають, тож кожне нове захоплення ролі має більше покоління (не час і не випадкове число).

Ресурс - PostgreSQL сервісу api ([009_coordination.sql](../migrations/009_coordination.sql)):

| Таблиця | Зміст |
|---|---|
| `role_generation` | Зареєстроване покоління ролі (один рядок, лише зростає) |
| `permit_request` | Цикли, що чекають на дозвіл: машина, поверх, потужність, початок слоту |
| `start_permit` | Дозволи старту циклу - захищений запис |
| `coordination_log` | Історія: реєстрації поколінь і спроби дозволів, прийняті й відхилені, з поколінням, зареєстрованим на той момент |

- `POST /v1/coordinator/generations` - новий власник реєструє покоління; приймається лише більше за
  зареєстроване (інакше 409 `stale-generation`).
- `POST /v1/permits` - дозвіл старту циклу з поколінням. В одній транзакції: блокування рядка ролі
  (`SELECT ... FOR UPDATE`), перевірка покоління, дозвіл, рядок історії. Приймається лише поточне
  зареєстроване покоління; менше - 409 `stale-generation`, більше - 409 `unregistered-generation`,
  без зареєстрованого - 409 `no-registered-generation`.

Блокування рядка ролі впорядковує реєстрацію й дозволи: дозвіл бачить або старе покоління, або вже
нове, а порядок рядків історії (`seq`) збігається з порядком цих транзакцій. Ліміт поверху ресурс
навмисно не перевіряє - рішення про потужність ухвалює балансувальник. Тому захист у цьому записі
дає лише покоління, і досліди показують саме його дію.

Координатор теж перевіряє, що роль у нього, перед записом, але між цією перевіркою й записом
процес може стати на паузу. Тому вирішальна перевірка - на ресурсі.

##### О6.3. Старий власник після паузи

Сценарій (`python3 tools/workload/lr6.py pause`, однаковий для режиму без захисту):

1. координатори зупинено, таблиці ЛР6 очищено, першим стартує `coordinator-a` (A), потім `coordinator-b` (B);
2. цикл C1 (слот 08:00, 2000 Вт) - A дає дозвіл, на поверсі вільно 2000 з 4000 Вт;
3. вмикається керована затримка `hold_before_permit`, додається цикл C2 (слот 08:10, 2000 Вт): A
   ухвалює рішення про C2, перевіряє роль і тримає рішення 3 с перед записом;
4. щойно в журналі A з'являється `fault.hit`, `docker compose pause coordinator-a` на 9 с (> TTL 5 с);
   під час паузи додається цикл C3 з раннішим слотом (07:55, 2000 Вт);
5. оренда A минає, B бере роль, реєструє нове покоління й дозволяє C3 (раніший слот) - поверх заповнено;
6. `docker compose unpause coordinator-a`: A дописує дозвіл C2 зі старим поколінням.

Журнали координаторів (UTC, дослід з захистом):

| Час | Координатор | Подія |
|---|---|---|
| 10:29:34.102 | A | `permit.granted` C1, покоління 126 |
| 10:29:35.452 | A | `permit.decided` C2, вільно 2000 Вт |
| 10:29:35.736 | A | `fault.hit hold_before_permit` - далі пауза контейнера |
| 10:29:40.636 | B | `role.acquired`, покоління 128 |
| 10:29:40.698 | B | `generation.registered` 128 (попереднє 126) |
| 10:29:41.297 | B | `permit.granted` C3 - поверх заповнено |
| 10:29:45.757 | A | `role.lost`, `lease-expired` (від останнього продовження 10,46 с) |
| 10:29:45.965 | A | `permit.fenced` C2: `stale-generation`, зареєстроване 128 |

| Режим | Поверх | Пауза, с | Новий власник через, с | Покоління A / B | Запис A (C2) після паузи | Дозволено / ліміт, Вт | `GET /v1/history/check` |
|---|---:|---:|---:|---|---|---:|---|
| `FENCING=on` | 2 | 9,46 | 4,46 | 126 / 128 | відхилено, 409 `stale-generation` | 4000 / 4000 | `ok = true` |
| `FENCING=off` | 4 (тестовий) | 10,48 | 4,83 | 130 / 132 | прийнято | 6000 / 4000 | `ok = false`: прийнятий запис покоління 130 після реєстрації 132, поверх 4 понад ліміт |

Без захисту A втратив роль (`role.lost` о 10:30:54.602) і все одно записав дозвіл C2 через секунду
(10:30:55.601): перевірку ролі він уже пройшов до паузи. Це і є проміжок між перевіркою й дією, який
закриває лише перевірка покоління на ресурсі.

Перевірка історії - одна команда:

```bash
curl -s -H "Authorization: Bearer dev-token" localhost:8000/v1/history/check
```

`ok` - сума дозволів кожного поверху не перевищує ліміту (`invariant_ok`) і немає прийнятих дозволів
покоління, меншого за вже зареєстроване на момент запису (`stale_accepted`). `GET /v1/history`
повертає всі операції в порядку `seq`. Режим без захисту - лише параметр запуску api
(`FENCING=off`) і лише на тестовому поверсі 4; сценарій потім повертає `FENCING=on` і очищає
таблиці ЛР6.

##### Перевірка ЛР6

```bash
export JWT_SECRET="$(openssl rand -hex 32)" POSTGRES_PORT=5440
docker compose up -d --build
python3 tools/workload/lr6.py all          # або failover | pause | unprotected | check
PYTHONPATH=api python -m pytest api/tests -q
```

Кожен дослід пише `results/lr6/<дослід>/summary.json` і журнали обох координаторів
(`coordinator-a.jsonl`, `coordinator-b.jsonl`) і завершується з кодом 0, лише якщо всі перевірки
виконано. Усі три пройдено. Серверні тести: **102 passed, 8 skipped** (пропущені потребують
`TEST_DATABASE_URL`; тести ЛР6 з PostgreSQL проходять з ним). Контракт [openapi.yaml](../openapi.yaml) з
маршрутами `/v1/coordinator`, `/v1/coordinator/generations`, `/v1/permits`, `/v1/permit-requests`,
`/v1/history`, `/v1/history/check` валідний (Redocly lint).

## 7. Досліди

Одна команда для запуску перевірок виконаних пунктів. Порівняльні режими – лише для виконаних дослідів. Якщо потрібна попередня реалізація, вкажіть коміт або образ. Режими з вимкненим захистом запускаються на окремих тестових даних.

Для кожного описаного досліду – лише доречні поля, а спільні умови можна зазначити один раз.

| Дослід | Режим і команда | Що видно / посилання на результат |
|---|---|---|
| Одночасні бронювання (Web О2.1) | `python web/tools/lab2.py o21` | 50 запитів на 10 машин через обидва екземпляри: 10 x 201, 40 x 409, у базі по одному активному циклу на машину. [o21-concurrent-booking.json](../web/results/lab2/o21-concurrent-booking.json) |
| Ідемпотентність (Web О2.2) | `python web/tools/lab2.py o22` | Повтори ключа на обох екземплярах - той самий цикл, інше тіло - 422, без ключа - 400. [o22-idempotency.json](../web/results/lab2/o22-idempotency.json) |
| Втрачена відповідь (Web О2.3) | `python web/tools/lab2.py o23` | 502, потім збережений 201 через інший екземпляр; один цикл; `fault.hit` у журналі. [o23-lost-response.json](../web/results/lab2/o23-lost-response.json) |
| Ліміт частоти (Web Д2.1) | `python web/tools/lab2.py d21` | 130 змін за вікно: 100 пропущено, 30 x 429 з `Retry-After`. [d21-rate-limit.json](../web/results/lab2/d21-rate-limit.json) |
| Блокування чи умовний запис (Web Д2.2) | `python web/tools/lab2.py d22` (перезапускає app-a, app-b з `BOOKING_MODE=lock` і `conditional`) | Обидва зберігають інваріант; `lock`: p50 458 мс, p95 665 мс, 70 зап/с; `conditional`: p50 400 мс, p95 525 мс, 89 зап/с. [d22-two-ways.json](../web/results/lab2/d22-two-ways.json) |
| Умовна зміна й повторне скасування (Web Д2.4, Д2.5) | `python web/tools/lab2.py d24 d25` | 428 / 200 / 412; повторне скасування не звільняє машину вдруге. [d24-if-match.json](../web/results/lab2/d24-if-match.json), [d25-repeat-cancel.json](../web/results/lab2/d25-repeat-cancel.json) |
| Межі ресурсів (Web Д2.6) | `python web/tools/lab2.py d26` (перезапускає app-a, app-b з пулом 1) | 2 x 503 `db_statement_timeout`, 10 x 503 `db_pool_exhausted`, усі з `Retry-After`. [d26-resource-limits.json](../web/results/lab2/d26-resource-limits.json) |
| План запиту (Web Д2.7) | `python web/tools/plan_d27.py` | 100 000 циклів: `Seq Scan` + `Sort` 14,1 мс / 1435 буферів -> `Index Scan` 0,23 мс / 27 буферів. [web/results/d27-plan/](../web/results/d27-plan/) |
| Поступове оновлення (Web О6.1, О6.4) | `python web/tools/lab6.py rolling` | 9 739 запитів під час оновлення, технічних помилок 2, сповіщення без пропусків. [rolling.json](../web/results/lab6/rolling.json) |
| Повернення попередньої версії (Web О6.1) | `python web/tools/lab6.py rollback` | До прапорця N повертається; після нього й після 018 - ні. [rollback.json](../web/results/lab6/rollback.json) |
| Завершення за SIGTERM (Web О6.3) | `python web/tools/lab6.py drain` | Розпочатий запит - 201, WebSocket - 1012, код виходу 0. [drain.json](../web/results/lab6/drain.json) |
| Канарка (Web Д6.2) | `python web/tools/lab6.py canary` | Зіпсовану версію зупинено за 4,1 с. [canary.json](../web/results/lab6/canary.json) |
| Прапорці (Web Д6.3) | `python web/tools/lab6.py flags` | Зміна без перезапуску, робота без сервісу. [flags.json](../web/results/lab6/flags.json) |
| Заповнена черга (DPC О1.2) | Із кореня проєкту: `docker compose up -d --build postgres migrate api`, далі `python3 tools/workload/o12_queue_full.py --base http://localhost:8000 --token dev-token --clients 20 --seconds 30 --run 14` | Черга заповнилася до 50 і жодного разу не перевищила 50; 600 відповідей 429, усі з `Retry-After`; p95 `/health` - 7,8 мс. Файли в [results/o12-queue-full/](../results/o12-queue-full/) |
| Пул обробників і час етапів (DPC О1.3, О1.5) | `python tools/workload/o13_o15_pool.py` (перезапускає api з `WORKERS=1` і `WORKERS=4`) | 30 запитів: 14,2 с з одним обробником, 4,2 с з чотирма; повне виконання p95 - 12,72 с і 3,14 с. Файли в [results/o13-o15-pool/](../results/o13-o15-pool/) |
| Точність (DPC О2.1, О2.2, Д2.4) | `python3 tools/workload/lr2.py accuracy` | 3 методи x 1, 2, 4 процеси - відносна похибка до 3·10^-14 при допуску 10^-6; на exp(t/4) порядок збіжності 2,00 і 4,00; послідовне сумування - округлення 5·10^-14, попарне й компенсоване - 0. [results/lr2/accuracy/](../results/lr2/accuracy/) |
| Прискорення (DPC О2.3) | `python3 tools/workload/lr2.py speedup --label baseline`, профіль - `--label profile --profile --repeats 1`, перевірка гіпотези - `--label parts16 --parts-per-worker 4` | T1 = 4,70 с; S2 = 1,96, S4 = 3,43 (E4 = 0,86); з 16 частинами S4 = 3,60 (E4 = 0,90). [speedup-baseline](../results/lr2/speedup-baseline/), [speedup-profile](../results/lr2/speedup-profile/), [speedup-parts16](../results/lr2/speedup-parts16/) |
| Спільна сума (DPC О2.4) | `python3 tools/workload/lr2.py shared-sum` | Без синхронізації загублено 0,20-0,24 % суми (2 процеси) і 0,59-0,67 % (4); `lock` і `local` - точно. [results/lr2/shared-sum/](../results/lr2/shared-sum/) |
| Скасування (DPC Д2.6) | `python3 tools/workload/lr2.py cancel` | Активних частин 0 через 0,030-0,035 с після `DELETE`, стан `cancelled`, результату немає. [results/lr2/cancel/](../results/lr2/cancel/) |
| Базовий потік (DPC О5.2) | `uv run tools/workload/lr5.py base` | `normal`, W = 60 с: 20 з 20 вікон фіналізовані й збігаються з еталоном, 5 вікон вище порогу 90 %; останні вікна закриває подія-такт. [results/lr5/base/](../results/lr5/base/) |
| Дублікати (DPC О5.1) | `uv run tools/workload/lr5.py duplicates` | 41 повтор: з `DEDUP=on` - 720 подій, 0 розбіжностей; з `DEDUP=off` - 761 подія, 17 із 20 вікон відрізняються. [results/lr5/duplicates/](../results/lr5/duplicates/) |
| Допустиме запізнення (DPC О5.3) | `uv run tools/workload/lr5.py lateness` | `late`, 68 запізнілих подій: W = 10 с - відкинуто 24 (3,33 %), 13 вікон відрізняються; W = 90 с - 0 відкинутих, результат пізніше на ~79 с часу подій. [results/lr5/lateness/](../results/lr5/lateness/) |
| Відновлення потоку (DPC О5.4) | `uv run tools/workload/lr5.py recovery` | `after-write`: мікропакет 12 повторено й пропущено; `kill`: перезапуск з контрольної точки. Обидва - 20 вікон, по одному рядку, збіг із запуском без відмови. [results/lr5/recovery/](../results/lr5/recovery/) |
| Потік і пакет (DPC О5.5) | `uv run tools/workload/lr5.py batch` | `duplicates`: потік і `GET /v1/panel/batch` - ті самі 20 вікон і значення, 0 розбіжностей; пакет - 15,7 с роботи Spark. [results/lr5/batch/](../results/lr5/batch/) |
| Перехід ролі (DPC О6.1) | `python3 tools/workload/lr6.py failover` | 5 x `stop`, 5 x `kill`: роль переходила щоразу, покоління зростало. Від зупинки до ролі: `stop` 0,043 с, `kill` 4,42 с (медіани; `kill` - після закінчення оренди 5 с). [results/lr6/failover/](../results/lr6/failover/) |
| Старий власник після паузи (DPC О6.3) | `python3 tools/workload/lr6.py pause` | Пауза A 9,46 с; B взяв роль через 4,46 с з поколінням 128; запис A з поколінням 126 відхилено (409 `stale-generation`); 4000 з 4000 Вт; `GET /v1/history/check` - `ok = true`. [results/lr6/pause/](../results/lr6/pause/) |
| Без захисту (DPC О6.3) | `python3 tools/workload/lr6.py unprotected` | `FENCING=off`, тестовий поверх 4: запис A з поколінням 130 прийнято після реєстрації 132; 6000 Вт при ліміті 4000; перевірка історії - `ok = false`. [results/lr6/unprotected/](../results/lr6/unprotected/) |
| Навантаження (Web Д5.4) | `python web/tools/lab5_load.py` | 100 активних з'єднань, приріст пам'яті 16,75 MiB. [Результат](../web/results/lr5/load-100.json) |
| Heartbeat (Web Д5.5) | `python web/tools/lab5_heartbeat.py` | Виявлення несправного з'єднання за 5 с. [Результат](../web/results/lr5/heartbeat.json) |
| Повільний клієнт (Web Д5.6) | `python -m web.tools.lab5_slow_client` | Буфер обмежено 100 повідомленнями, код закриття 1013. [Результат](../web/results/lr5/slow-client.json) |
| Балансування (Web Д5.7) | `python web/tools/lab5_balancing.py` | Розподіл 10/10, відновлено всі 20 з'єднань. [Результат](../web/results/lr5/balancing.json) |

Сценарії Web ЛР2 - [web/tools/lab2.py](../web/tools/lab2.py), лише стандартна бібліотека Python.
Умови: стенд із кореня (`docker compose up -d --build`), Windows 11, Rancher Desktop
(WSL, 18 ядер, 16 ГБ), PostgreSQL 17, демодані з `002_seed_data.sql`, гілка `web/lab2`.
`python web/tools/lab2.py` запускає О2.1, О2.2, О2.3, Д2.1, Д2.4, Д2.5, `--full` - ще й
Д2.2 і Д2.6, що перезапускають екземпляри з іншими параметрами й наприкінці повертають
типові. Код виходу 0 - лише якщо всі перевірки пройдено. Сценарії скидають бронювання
демоданих (усі `held` -> `cancelled`).

Докладний опис досліду «Блокування чи умовний запис».

| Поле | Зміст |
|---|---|
| Пункт і твердження | Web Д2.2. Обидва способи зберігають інваріант «машина в одному циклі»; порівнюються затримка й пропускна здатність |
| Версія й умови | Гілка `web/lab2`; app-a, app-b за nginx, `RATE_LIMIT=0` (ліміт частоти не втручається), пул 10, умови вище |
| Відтворення | `python web/tools/lab2.py d22`. Для кожного режиму 3 раунди: скидання бронювань, 50 потоків (10 машин x 5 запитів, студенти 1 і 2, різні ключі) стартують через бар'єр |
| Прогноз | Обидва дадуть рівно 10 x 201. Умовний запис швидший, бо запити до однієї машини не стоять у черзі на `FOR UPDATE` |
| Вимірювання (медіана 3 раундів) | `lock`: 10 x 201 і 40 x 409 у кожному раунді, p50 458 мс, p95 665 мс, 70 зап/с. `conditional`: те саме за кодами, p50 400 мс, p95 525 мс, 89 зап/с |
| Висновок | Інваріант тримають обидва. Умовний запис на ~13 % швидший за p50 і ~27 % за пропускною здатністю. Основний режим - `lock` (обґрунтування - О2.1, Д2.2). Абсолютні затримки великі, бо 50 запитів одночасно обробляє один процес uvicorn на кожному екземплярі; один запит без конкурентів через nginx займає 30-45 мс |

Докладний опис досліду «Заповнена черга».

| Поле | Зміст |
|---|---|
| Пункт і твердження | DPC О1.2. Переповнена черга не росте понад місткість, зайвим запитам одразу повертається 429 з `Retry-After`, відхилені запити не приймаються в оброблення, а `/health` під навантаженням відповідає швидко |
| Версія й умови | Гілка `dpc/o1.2-bounded-queue`; сервіси api і postgres у контейнерах Docker Desktop на одному комп'ютері - MacBook Air, macOS 15.6.1, Apple Silicon, 8 ядер; `QUEUE_CAPACITY=50`, `WORKERS=4`, повільна оплата 200-700 мс, `RETRY_AFTER_S=1`; поверх 3 з лімітом 1 000 000 000 Вт, тому всі прийняті запуски завершуються `done` |
| Відтворення | Команда з таблиці вище. Перед початком черга порожня. 20 клієнтів 30 с безперервно подають `POST /v1/cycle-starts` з новими `cycle_id` (`run * 1 000 000 + n`); після 429 клієнт чекає `Retry-After`. Окремий клієнт кожні 0,1 с вимірює `GET /health`, ще один кожні 0,5 с читає `/metrics` |
| Прогноз | Обробники встигають оплачувати приблизно 4 / 0,45 с ≈ 9 запитів за секунду, а клієнти подають більше, тому черга швидко заповниться й далі триматиметься біля межі. Довжина черги разом із бронями не більша за 50. Кожен 429 має `Retry-After`. p95 `/health` не перевищує 100 мс, бо `/health` не звертається ні до черги, ні до бази |
| Вимірювання | 906 запитів: 306 прийнято (202), 600 відхилено (429), інших відповідей немає. Найбільша довжина черги - 50 (і за вибірками `/metrics`, і за лічильником `max_depth`), тобто місткість не перевищено. Усі 600 відповідей 429 мають `Retry-After: 1`. Лічильники сервісу збіглися з клієнтом (`accepted` +306, `refused_429` +600), тобто в чергу потрапили лише прийняті запити. `/health`: 279 вимірювань, p50 - 4,0 мс, p95 - 7,8 мс, p99 - 14,1 мс, максимум - 17,8 мс |
| Свідчення | [summary.json](../results/o12-queue-full/summary.json) (умови, підсумки й перевірки), [health.csv](../results/o12-queue-full/health.csv), [submits.csv](../results/o12-queue-full/submits.csv), [metrics.jsonl](../results/o12-queue-full/metrics.jsonl). Сценарій завершується з кодом 0, лише якщо всі перевірки О1.2 виконано |
| Висновок | За цього навантаження черга не перевищила місткості, відмови надходили одразу з `Retry-After`, а `/health` з великим запасом уклався в поріг 100 мс. p95 - це час HTTP-відповіді `/health` (від надсилання до прочитаного тіла) на постійному з'єднанні, а не час виконання запиту на запуск циклу |

Докладний опис досліду «Пул обробників і час етапів».

| Поле | Зміст |
|---|---|
| Пункт і твердження | DPC О1.3, О1.5. Одночасно обробляється рівно `WORKERS` запитів, повільна оплата не блокує приймання нових, а час відповіді на `POST` не дорівнює часу виконання запиту |
| Версія й умови | Гілка `dpc/o1.3-o1.5-experiment`; api і postgres у контейнерах на одному комп'ютері з Windows 11, 18 логічних процесорів; решта стенда теж працювала; `EXECUTION=local`, `QUEUE_CAPACITY=50`, оплата 200-700 мс без збоїв; поверх 3 з великим лімітом, кожен запит має власну машину |
| Відтворення | Команда з таблиці вище. По 3 прогони для `WORKERS=1` і `WORKERS=4`. У прогоні 20 запитів подаються одразу, ще 10 - по одному, поки обробники зайняті. Стани не читаються, доки оброблення не завершиться. Через 1 с кожен запит читається двічі |
| Прогноз | Середня оплата - 0,45 с. Один обробник: 30 x 0,45 = 13,5 с. Чотири: приблизно 3,4 с і ще трохи на хвіст, коли частина обробників уже вільна |
| Вимірювання: пул | Одночасно в обробленні не більше 1 і 4 запитів. Усі 30 запитів (медіана 3 прогонів): 14,18 с і 4,22 с, тобто у 3,4 раза швидше. Усі 180 запитів прийнято (202) і завершено як `done`. Запити, подані під час оплати, отримали 202 не пізніше ніж за 85 мс, а найкоротша оплата триває 200 мс |
| Вимірювання: етапи, 90 запитів на кожне значення | `WORKERS=1`: черга p50 / p95 - 6,73 / 12,43 с, оброблення - 0,46 / 0,70 с, повне виконання p50 / p95 / p99 - 7,20 / 12,72 / 13,79 с. `WORKERS=4`: черга - 1,68 / 2,57 с, оброблення - 0,51 / 0,71 с, повне виконання - 2,17 / 3,14 / 3,33 с |
| Вимірювання: HTTP і видача | Відповідь на `POST` за вимірюванням клієнта: p95 116 мс і 155 мс. До першого читання позначок видачі 0, після - рівно 30 на прогін. Друге читання нічого не змінило. Порушень порядку позначок немає |
| Свідчення | [summary.json](../results/o13-o15-pool/summary.json) (умови, підсумки, вміст `/metrics` і перевірки), [requests.csv](../results/o13-o15-pool/requests.csv) (кожен запит). Сценарій завершується з кодом 0, лише якщо всі перевірки пройдено |
| Висновок | Прогноз підтвердився. Більше обробників скорочують очікування в черзі, а саме оброблення майже не змінюється: його задає оплата. `POST` відповідає за частки секунди, хоча запит виконується секунди, тому ці перцентилі показано окремо |

Досліди DPC ЛР2 - [tools/workload/lr2.py](../tools/workload/lr2.py), лише стандартна бібліотека
Python. Умови: із кореня `docker compose up -d --build postgres migrate api`, MacBook Air
(Apple M1, 4 + 4 ядра), macOS 15.6.1, Docker Desktop (контейнер api бачить 8 процесорів),
гілка `dpc/lab2-parallel-integration`. Кожен сценарій пише `summary.json` і CSV у
`results/lr2/<дослід>/`, друкує таблиці й завершується з кодом 0, лише якщо всі його
перевірки виконано.

Докладний опис досліду «Прискорення».

| Поле | Зміст |
|---|---|
| Пункт і твердження | DPC О2.3. Паралельний розрахунок на 4 процесах прискорюється майже в 4 рази; відомо, що саме забирає решту |
| Версія й умови | Гілка `dpc/lab2-parallel-integration`, умови вище; n = 40 000 000, `midpoint`, [0; 16], пул `fresh` (новий на кожен розрахунок) |
| Відтворення | Команди з таблиці вище. Для p = 1, 2, 4 по 5 вимірювань, p чергуються в кожному повторі, прогрівальний запуск не враховано. T_p - `wall_s` сервісу: запуск пулу, передавання частин, обчислення, отримання, об'єднання, завершення пулу |
| Прогноз | Послідовна частина мала (запуск пулу й об'єднання p чисел), тож S4 буде близько 3,5-3,9. Частини однакові за кількістю точок, але можуть різнитися за часом |
| Вимірювання | T1 = 4,701 с (розкид 0,514), T2 = 2,401 (0,562), T4 = 1,371 (0,224); S2 = 1,96, S4 = 3,43; E2 = 0,98, E4 = 0,86. Поза обчисленням при p = 4 - 0,029 с. Найдовша частина при p = 4 - 1,342 с, найкоротша - 1,271 с. Профіль: понад 99 % часу частини - обчислення P(t), очікувань немає. З 16 частинами: T4 = 1,267 с (0,047), S4 = 3,60, E4 = 0,90 |
| Свідчення | [speedup-baseline](../results/lr2/speedup-baseline/), [speedup-profile/profile.json](../results/lr2/speedup-profile/profile.json), [speedup-parts16](../results/lr2/speedup-parts16/); `runs.csv` - кожне вимірювання з усіма складниками часу, `bench_runs.csv` - вхід `tools/bench_table.py` |
| Висновок | Послідовна частина (2 % від T4) не є головним обмеженням. Частину втрат давала нерівномірність частин: дрібніший поділ зменшив T4 на 7,6 %. Решта (E4 = 0,90) - сповільнення кожної точки, коли працюють чотири процеси одночасно; у коді причини немає, імовірно це спільні ресурси ядер M1 і віртуальна машина Docker (розділ 6.2, О2.3) |

Досліди DPC ЛР5 - [tools/workload/lr5.py](../tools/workload/lr5.py) (залежність `confluent-kafka`
вказана в самому сценарії, запуск через `uv run`). Умови: стенд із кореня
(`docker compose up -d --build`), MacBook Air (Apple M1, 4 + 4 ядра), macOS 15.6.1, Docker
Desktop, Spark 4.2.0, тема `machine-telemetry` з 1 партицією, гілка `dpc/lab5-streaming`.
Події подаються у 10 разів швидше за реальний час (`--speed 10`: 10 хв даних - 78 с),
мікропакет - кожні 2 с. Перед кожним запуском сценарій зупиняє `stream`, створює тему заново,
очищає таблиці панелі й запускає `stream` з новою контрольною точкою.

Докладний опис досліду «Допустиме запізнення».

| Поле | Зміст |
|---|---|
| Пункт і твердження | DPC О5.3. Менше допустиме запізнення відкидає частину запізнілих подій і змінює результат; більше - зберігає всі події, але видає вікна пізніше |
| Версія й умови | Гілка `dpc/lab5-streaming`, умови вище; сценарій `late` (seed 27): 68 із 720 подій на 1-60 с пізніше; W = 10 с і W = 90 с, `DEDUP=on` |
| Відтворення | `uv run tools/workload/lr5.py lateness`. Обидва запуски отримують ту саму послідовність у тому самому порядку (перевіряється) |
| Прогноз | W = 90 с: 0 відкинутих, результат пізніше приблизно на 80 с часу подій. W = 10 с: відкидаються події із запізненням приблизно понад W + 30 с (межа оновлюється раз на мікропакет, ~20 с часу подій, і перевіряється за кінцем 10-секундного моменту) |
| Вимірювання | W = 10 с: запізнення > W у 56 подій, відкинуто 24 (3,33 %), враховано 696, 13 вікон відрізняються від еталона (у 10 - і середня потужність); затримка результату 4,5 / 22,3 с (медіана / макс.). W = 90 с: 0 відкинутих, 720 враховано, збіг з еталоном; 12,4 / 28,2 с. Лічильник Spark `numRowsDroppedByWatermark` = 24 збігся з нестачею в панелі |
| Свідчення | [lateness/summary.json](../results/lr5/lateness/summary.json) - усі розбіжності за вікнами, стан потоку й перевірки |
| Висновок | Прогноз підтвердився: при W = 90 с результат повний, але пізніший на ~79 с часу подій. При W = 10 с відкинуто менше подій, ніж мали запізнення > W (24 з 56): межа часу подій відстає на мікропакет, а рядок відкидається лише тоді, коли закрито його 10-секундний момент. Перша спроба з W = 30 с дала 2 і 0 відкинутих подій - поріг (~60 с) збігся з найбільшим запізненням сценарію |

Досліди DPC ЛР6 - [tools/workload/lr6.py](../tools/workload/lr6.py), лише стандартна бібліотека Python.
Умови: стенд із кореня (`docker compose up -d --build`), MacBook Air (Apple M1, 4 + 4 ядра),
macOS 15.6.1, Docker Desktop, etcd 3.7.2 (один вузол), `LEASE_TTL_S = 5`, гілка
`dpc/lab6-coordination`. Сценарій сам зупиняє, призупиняє й запускає координатори, очищає таблиці ЛР6
і для досліду без захисту перезапускає api з `FENCING=off`, а потім повертає `FENCING=on`.

Докладний опис досліду «Старий власник після паузи».

| Поле | Зміст |
|---|---|
| Пункт і твердження | DPC О6.2, О6.3. Після паузи довшої за оренду старий власник не може записати дозвіл старту циклу: ресурс відхиляє його старе покоління. Без цієї перевірки два балансувальники разом дозволяють більше ліміту поверху |
| Версія й умови | Гілка `dpc/lab6-coordination`, умови вище; поверх 2 (ліміт 4000 Вт) з захистом і тестовий поверх 4 (ліміт 4000 Вт) з `FENCING=off`; три цикли по 2000 Вт |
| Відтворення | `python3 tools/workload/lr6.py pause` і `python3 tools/workload/lr6.py unprotected`. Керована затримка `hold_before_permit` гарантує, що пауза припадає між перевіркою ролі й записом дозволу |
| Прогноз | B візьме роль приблизно через 3,3-5 с після початку паузи (залишок оренди A) і заповнить поверх циклом C3. Після відновлення A з захистом отримає 409 `stale-generation`, без захисту - запис пройде, і на поверсі буде 6000 Вт |
| Вимірювання | З захистом: пауза 9,46 с, B - роль через 4,46 с, покоління 126 -> 128, запис A відхилено, 4000 / 4000 Вт, `ok = true`. Без захисту: пауза 10,48 с, B - через 4,83 с, покоління 130 -> 132, запис A прийнято, 6000 / 4000 Вт, `ok = false` (`stale_accepted`: дозвіл циклу 402 покоління 130 після реєстрації 132) |
| Свідчення | [pause/summary.json](../results/lr6/pause/summary.json), [unprotected/summary.json](../results/lr6/unprotected/summary.json) - історія ресурсу, перевірка історії, стан поверху; журнали обох координаторів поруч |
| Висновок | Прогноз підтвердився. Локальна перевірка ролі в координаторі не рятує: без захисту A записав дозвіл через секунду після того, як сам помітив втрату ролі. Інваріант зберігає лише перевірка покоління на ресурсі в одній транзакції з записом |

## 8. Межі гарантій і керовані відмови

Що підтверджують досліди й чого вони не охоплюють. Для реалізованих місць керованої відмови – команди ввімкнення, перевірки спрацювання й вимкнення та спосіб відновлення початкового стану.

**DPC О1.1.** Перевірено приймання запитів, переходи станів і збереження результатів у PostgreSQL.
Стани `done` та `rejected` підтверджено практично, `failed` - автоматичними тестами.

**DPC О1.2.** Перевірено чергу місткістю 50 з чотирма обробниками й 20 клієнтами протягом
30 с на одному комп'ютері (MacBook Air, 8 ядер, Docker Desktop). Результат не поширюється автоматично на більше
навантаження або інше середовище. Черга існує лише в пам'яті процесу api: процес не
перезапускався, тому збереження прийнятих запитів після аварії не перевірялося й пунктом
О1.2 не вимагається. Дослід використовує один екземпляр api; місткість рахується для кожного
процесу окремо.

**DPC О1.3, О1.5.** Пул перевірено для 1 і 4 обробників на одному комп'ютері, по 90 запитів на кожне
значення. За такої вибірки p99 - майже найгірший запит, тому це орієнтир, а не гарантія. Позначки часу
зберігаються лише в пам'яті: після перезапуску api інтервали незавершених і ще не прочитаних запитів
відновити не можна. `delivery_wait_ms` залежить від того, коли клієнт прочитав результат.

**DPC ЛР2.** Розрахунок перевірено для 1, 2 і 4 процесів на одному комп'ютері (MacBook Air,
Apple M1, Docker Desktop); прискорення для більшої кількості процесів і на іншому обладнанні
не вимірювалося. Допуск 10^-6 обґрунтовано для n до 2·10^8 (`COMPUTE_MAX_N`). Стан
розрахунків зберігається лише в пам'яті процесу api: після перезапуску api розрахунок і його
результат втрачаються. Одночасні розрахунки не обмежуються: кожен створює свій пул, і кілька
великих розрахунків одночасно ділитимуть ті самі ядра. Режим `none` існує лише для досліду
О2.4: скільки оновлень загубиться, залежить від планування процесів. Пул `warm` (процеси
лишаються між розрахунками) працює лише з `mode=local` і без `async`.

**DPC ЛР5.** Перевірено 10 хв даних двох поверхів (12 машин) з прискоренням x10 на одному
комп'ютері (MacBook Air, Apple M1, Docker Desktop) і темі з 1 партицією; більше партицій, вищий
темп і довші запуски не перевірялися. Затримка результату виміряна на цьому темпі й залежить від
`TRIGGER_S` і часу обробки мікропакета. Межа часу подій просувається лише новими подіями: якщо
подій немає, останнє вікно не фіналізується, тому сценарії надсилають подію-такт. Події, що
запізнилися більше ніж на W (з поправкою на мікропакет), відкидаються без повідомлення джерелу; їх
кількість видно лише в `stream_progress` і в `GET /v1/panel` (`dropped_events`). Дублі
прибираються лише в межах допустимого запізнення: повтор, що прийшов пізніше за W, буде
відкинутий як запізніла подія. Ідемпотентність запису забезпечує приймач (облік `batch_id` і
upsert за `(floor_id, window_start)`); видалення контрольної точки або зміна `STREAM_NAME`
починає потік заново з початку теми. Керована відмова `after-write`:

```bash
docker compose exec stream sh -c 'echo after-write > /data/faults/stream-crash'
docker compose logs stream | grep -E 'stream.fault|stream.batch_replayed'
docker compose exec stream rm -f /data/faults/stream-crash   # вимкнути, якщо ще не спрацювала
```

Відновлення не потрібне: файл видаляється під час спрацювання, Docker перезапускає `stream`
(`restart: unless-stopped`), і задача продовжує з тієї самої контрольної точки.

**DPC ЛР6.** Перевірено два координатори й один вузол etcd на одному комп'ютері (Docker Desktop), строк
оренди 5 с; кластер etcd з кількох вузлів, втрата мережі між координатором і etcd та Docker Swarm не
перевірялися. Перехід ролі після `kill` триває до строку оренди (виміряно до 5,19 с), і весь цей час
нових дозволів старту немає. Пауза всієї віртуальної машини Docker (наприклад, сон Mac) діє як пауза
координатора: оренда минає, роль переходить, а записи старого покоління ресурс відхиляє - під час
підготовки дослідів роль так переходила кілька разів без зупинки контейнерів. Покоління залежить від
ревізій etcd: якщо дані etcd втрачено (новий том), ревізії починаються спочатку, і нове покоління буде
меншим за зареєстроване - ресурс його не прийме, доки ревізія не перевищить зареєстроване покоління або
не буде очищено `role_generation`. Ресурс не перевіряє ліміт поверху сам (рішення ухвалює
балансувальник), тож `FENCING=off` допустимий лише на тестових даних. Керована затримка
`hold_before_permit`:

```bash
docker compose exec coordinator-a touch /faults/hold_before_permit          # увімкнути (FAULTS=on)
docker compose logs coordinator-a coordinator-b | grep -E 'fault.hit|permit.fenced'
docker compose exec coordinator-a rm -f /faults/hold_before_permit          # вимкнути, якщо не спрацювала
```

Файл видаляється під час спрацювання; після затримки координатор працює звичайно. Відновити початковий
стан ЛР6: `docker compose exec -T postgres psql -U app -d app -c "TRUNCATE start_permit, permit_request,
coordination_log, role_generation"` і `docker compose restart coordinator-a coordinator-b`.

**Web ЛР2.** Інваріант «машина в одному циклі» тримається на рівні бази (блокування рядка й
частковий унікальний індекс), тож не залежить від кількості екземплярів. Перевірено два
екземпляри й до 50 одночасних запитів на одному комп'ютері. Ідемпотентність гарантована
24 години (`IDEMPOTENCY_TTL_H`): повтор із тим самим ключем пізніше вважається новим наміром.
Ключ діє в межах користувача, тому повтор від іншого користувача з тим самим ключем -
окреме бронювання. Ліміт частоти має фіксоване вікно: на межі вікон можливий сплеск до 2x.
Ліміт потужності поверху (інваріант 2) у Web не перевіряється, це зона DPC.

Керована відмова Web `after_commit_before_response` (О2.3):

```powershell
docker compose exec app-a touch /faults/after_commit_before_response
```

Будь-яке бронювання на будь-якому екземплярі (том `/faults` спільний) завершує процес після
`COMMIT`. Спрацювання видно за рядком `fault.hit`:

```powershell
docker compose logs app-a app-b | Select-String fault.hit
```

Вимкнути, якщо ще не спрацювала:

```powershell
docker compose exec app-a rm -f /faults/after_commit_before_response
```

Відновлення не потрібне: Docker перезапускає процес (`restart: unless-stopped`), прапорець уже
видалено, а повтор із тим самим ключем повертає збережену відповідь.

**Web ЛР6.** Оновлення перевірено на одному комп'ютері з двома екземплярами й навантаженням близько
50 запитів за секунду. nginx - один і сам не оновлюється без перерви. `/ready` nginx не опитує: безкоштовна
версія не має активних перевірок, тож трафік переходить завдяки закритому сокету. Зупинка довша за 35 с
завершиться SIGKILL; тоді спрацьовує захист ЛР2 і ЛР4 (ключ ідемпотентності, непідтверджене
повідомлення). Порядок «спершу оновити всі процеси, потім прапорець» система не перевіряє.
Сервіс прапорців один, без автентифікації, доступний лише в мережі Compose.

## 9. Внесок учасників

| Учасник | Внесок у проєкт, реалізовані пункти й виконані досліди |
|---|---|
| Катерина Сорокіна | Організаційна робота, планування завдань та підготовка проєкту, Web: ЛР1: О1.1, О1.2, ЛР3: О3.1-О3.4, Д3.1, Д3.3, ЛР5: О5.1-О5.4, Д5.4-Д5.7; DPC: ЛР1: О1.1, ЛР3: О3.1-О3.4, Д3.3, Д3.4|
| Єлизавета Щирова | Web О1.3, О1.5; Web ЛР2: О2.1-О2.4, Д2.1, Д2.2, Д2.4-Д2.7 і всі досліди ЛР2; Web ЛР6: О6.1-О6.4, Д6.1-Д6.3 і всі досліди ЛР6; DPC О1.3, О1.5, дослід «Пул обробників і час етапів» |
| Марія Коростильова | Web О1.6, О1.7 (і Д1.2: клієнт на JavaScript); DPC О1.2, дослід «Заповнена черга»; DPC ЛР2: О2.1-О2.4, Д2.4, Д2.6 і всі досліди ЛР2; DPC ЛР5: О5.1-О5.5 і всі досліди ЛР5; DPC ЛР6: О6.1-О6.3 і всі досліди ЛР6; DPC ЛР3: сценарій усіх дослідів `lr3_all.py` і результати в `results/lr3`; DPC О1.4: дослід порівняння режимів `o14_resource.py` |
| Ангеліна Болібок | Web: ЛР1: О1.4, ЛР4: О4.1-О4.5, Д4.1-Д4.4; DPC: ЛР1: О1.4, ЛР4: О4.1-О4.5, Д4.1-Д4.4 |

### Використані бібліотеки

Бібліотеки, їх призначення й місце застосування в реалізованому проєкті. Перелік файлів виданого комплекту тут не повторюється.
Точні версії залежностей Web зазначені у `web/requirements.txt`, а залежності DPC зафіксовані у `api/uv.lock`.

| Бібліотека | Для чого використана | Місце застосування |
|---|---|---|
| FastAPI | HTTP-маршрути, перевірка вхідних даних | `web/backend/` |
| Uvicorn | Запуск Web-сервера | `web/backend/main.py` |
| SQLAlchemy, psycopg 3 | Підключення до PostgreSQL і SQL-запити | `web/backend/db.py` |
| pytest, httpx | Автоматичні тести маршрутів | `web/tests/` |
| Redocly CLI | Перевірка контракту OpenAPI лінтером | `web/openapi.yaml` |
| nginx | Балансувальник least_conn перед двома екземплярами | `web/nginx/nginx.conf` |
| Node.js (`node:test`) | Тести клієнта без браузера | `web/frontend/tests/` |
| PyJWT | Створення та перевірка JWT-токенів для автентифікації | `web/backend/auth.py` |
| PostgreSQL pgcrypto | Хешування та перевірка паролів користувачів | `web/migrations/007_auth.sql`, `web/backend/auth.py` |
| websockets | Клієнти WebSocket у досліді оновлення | `web/tools/lab6.py` |
| Playwright | Автоматизована перевірка Web-клієнта та відновлення сповіщень | `web/tools/lab5_recovery.py` |
