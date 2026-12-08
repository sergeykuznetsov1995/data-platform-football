# Чек-лист допуска новых/спящих источников в Bronze и перехода Bronze → Silver

Этот документ фиксирует минимальный инженерный порог для двух переходов:
1. Включение или возврат в работу спящего источника (`capology`, `sofifa`, `matchhistory`) либо добавление нового источника в Bronze.
2. Плановый переход принятого Bronze-источника в слой Silver по эталону ClubElo (`#2041–#2044`).

> Напоминание по [AGENTS.md](../../AGENTS.md): текущий фокус платформы — Bronze. Задачи по Bronze не тянут за собой Silver/Gold; перевод в Silver открывается отдельной задачей и разрешением владельца.

---

## 1. Допуск спящих (`capology`, `sofifa`, `matchhistory`) и новых источников в Bronze

Перед тем как включать DAG или выпускать расписание в production, источник должен закрыть 5 обязательных пунктов:

1. **Изолированный транспорт и versioned runbook**
   - Выделенный транспортный профиль/контур и лимиты без влияния на общий стек и чужие источники.
   - Актуальный runbook (`deploy/<source>/README.md` или `docs/operations/<source>-production.md`) и ссылка на него в [карте источников](README.md).
2. **Базовая надёжность raw/state/ресурсов (Strangler SDK + CI guardrails)**
   - Новый и изменяемый код использует thin opt-in примитивы без переписывания стабильных legacy-парсеров:
     - [atomic_state.py](../../scrapers/base/atomic_state.py) — атомарная запись state/checkpoint (`atomic_write_json`, `atomic_write_text`, `atomic_write_bytes`);
     - [safe_raw.py](../../scrapers/base/safe_raw.py) — защита от path traversal (`safe_join_under`) и gzip-бомб (`safe_gzip_decompress`);
     - [resource_guards.py](../../scrapers/base/resource_guards.py) — гарантированное закрытие соединений и курсоров (`managed_resource`, `managed_cursor`, `managed_connection`);
     - [dag_env.py](../../scrapers/base/dag_env.py) — передача Jinja-шаблонов в `BashOperator` через `env=safe_dag_env({...})` без прямой интерполяции в shell-команду.
   - Статическая проверка [audit_scraper_guardrails.py](../../scripts/audit_scraper_guardrails.py) проходит без замечаний.
3. **Типизированные контракты Bronze и offline-тесты**
   - Явные parser/table контракты в `scrapers/<source>/`.
   - Offline unit-тесты без живой сети/Trino/S3.
   - Источник зарегистрирован в [select_tests_by_diff.py](../../scripts/select_tests_by_diff.py) (`KNOWN_SOURCES` и, при наличии кросс-тестов на `configs/<source>/**`, в `CONFIG_EXTRA_TESTS`).
4. **Компактный handoff и единый контур приёмки**
   - Создан компактный паспорт `/root/handoffs/<source>-latest.md` по [шаблону handoff](HANDOFF-TEMPLATE.md) (`<!-- handoff-meta ... -->`, объём `<= 15 КБ`), чтобы источник корректно отображался на `/status/` и в утренней сводке.
   - В issue оформлена секция «Приёмка» по [стадиям сдачи](READINESS.md).
5. **Bounded E2E / canary перед штатным расписанием**
   - Явное разрешение владельца на первый live/paid запуск (если применимо).
   - Подтверждённый bounded E2E/canary с receipt, readback и DQ одного запуска и одного Git SHA до снятия паузы с расписания.

---

## 2. Чек-лист перехода Bronze → Silver (эталон ClubElo `#2041–#2044`)

Переход в Silver выполняется пошагово (`C1 → C2/C3 → C4`) и не блокирует работу других источников в Bronze:

1. **Предусловие (Gate 0)**
   - Bronze-секция принята: есть свежий receipt, readback и пройденные DQ-проверки; нет открытых блокеров целостности данных.
   - Есть отдельная задача/одобрение владельца на открытие Silver для конкретного источника.
2. **Шаг C1 — Core schema по Silver Charter §8**
   - Определена декларация `configs/medallion/<source>_silver/core_schema.yaml` (пример: [core_schema.yaml](../../configs/medallion/clubelo_silver/core_schema.yaml)), зафиксированы grain, natural key, context-колонки, `season` (`varchar` slug) и `_silver_created_at`.
   - Источник зарегистрирован в `CORE_SCHEMAS` внутри [audit_silver_charter.py](../../scripts/audit_silver_charter.py).
   - Соблюдены [Silver charter](../decisions/silver-charter.md) и [правила имён](../decisions/canonical-naming.md).
3. **Шаги C2/C3 — SQL-трансформы**
   - Файлы размещены как `dags/sql/silver/<source>_<entity>_<grain>.sql[.j2]` по [SQL-памятке](../../dags/sql/silver/README.md).
   - Внутри только `SELECT` без DDL/partitioning; таблицу создаёт runner.
   - Нет запрещённых rollup-агрегаций вверх по grain (`*_match` → `*_season`) — аналитические агрегаты уходят в Gold.
   - При наличии `xref_*` JOIN строго ограничен по `league` и `season`; сохранены natural-key дедупликация и completeness guard при замене partition.
4. **Шаг C4 — Оркестрация, аудит и приёмка**
   - Статический аудит `python3 scripts/audit_silver_charter.py --check` (Layer A) возвращает `0` без unsanctioned `ERROR`.
   - Схемный аудит `python3 scripts/audit_silver_charter.py --schema --table ...` (Layer B в Trino) подтверждает соответствие колонок и типов `core_schema.yaml`.
   - Пройдены offline unit-тесты DAG/SQL и выполнен один bounded E2E + readback на фиксированном Git SHA.
   - Секции, не переведённые в Silver, продолжают штатно собираться и приниматься в Bronze без взаимной блокировки.
