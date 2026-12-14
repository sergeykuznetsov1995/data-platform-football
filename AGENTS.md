# Data Platform Football

Airflow собирает публичные футбольные источники в Bronze Iceberg. Хранилище — SeaweedFS S3,
каталог — Lakekeeper, запросы — Trino. Цель проекта — полная и надёжная история Bronze
(решения ревью 14.12.2026, [эпик #2678](https://github.com/sergeykuznetsov1995/data-platform-football/issues/2678)).
Silver/Gold заморожены: их не меняют и не чинят под изменения Bronze без явной задачи.

## Приоритеты

- **Сырьё — источник истины.** Сохранённые ответы источника важнее typed Bronze: таблицы
  пересобираются из raw (replay), поэтому ошибку разбора можно исправить позже, а потерянный
  ответ — нет. Переразбор истории из raw — отдельная задача с разрешением владельца.
- **Прогресс измеряет [таблица покрытия](scripts/coverage_report.py)**
  (`python scripts/coverage_report.py --host-read-only`). Задача, которая не двигает её цифры
  и не защищает данные от потери, идёт в конец очереди. Правило касается выбора новой работы;
  уже выданную задачу выполняй.
- **Главные источники:** SofaScore, Transfermarkt, FotMob, WhoScored — у каждого одна
  [страница источника](docs/operations/README.md). Остальные (FBref, ESPN, Understat,
  ClubElo, Capology, SoFIFA, MatchHistory) работают как есть; их чинят только при поломке
  сбора или потере данных.
- **Планка надёжности сбора:** не потерять ответ, не получить бан, не затереть партицию.
  Аудиторские receipts, защита от подделки, реконсайлеры и многоуровневые журналы для сбора
  не требуются; они уместны только в общем writer и в операциях удаления/перезаписи.

## Вход и границы

- Начни с issue и критерия сдачи, затем открой страницу источника из
  [карты](docs/operations/README.md). Живое состояние и разрешения — в
  `/root/handoffs/<источник>-latest.md` и host AGENTS; документ в репозитории не доказывает
  состояние production. В новом clone без них допустима только локальная разработка.
- Работай в своей ветке `codex/<задача>` от свежего `origin/master` и в одном worktree на
  задачу (`.local/worktrees/<задача>`). Корень `/root/data-platform-football` держи на чистом
  `origin/master`, чужие деревья не трогай. Логи и доказательства — в
  `/root/data-platform-football/.local/tasks/<задача>/`, не внутри worktree. После merge
  worktree снимает `/root/watchdog/worktree_janitor.py`.
- Выполняй согласованный объём. Попутные правки Compose, Dockerfile, `.env`, cron и доставки
  запрещены. Секреты не читай без необходимости и не выводи.
- Смонтированный код и runtime-скрипты — production. Перед Compose сверь mounts и конфиги по
  `/root/SHARED-STACK-PROTOCOL.md`. Общие `compose up`, `make up/up-lite/down` запрещены;
  свой сервис обновляй с `--no-deps`.
- Тесты — только в своей копии через `dpf-pytest` ([TESTING.md](TESTING.md)). Lock-файлы
  напрямую не редактируй. Пломбы, completeness guard, лимиты и DQ-гейты не обходи.

## Код

- Сбор и контракты — `scrapers/<source>/`, общие задачи — `dags/utils/`, справочники —
  `configs/`. Новый код сбора строй по схеме `план → fetch → raw store → replay-парсер →
  writer` на примитивах `scrapers/base/` (`safe_raw.py`, `atomic_state.py`, `iceberg_writer.py`,
  `resource_guards.py`, `dag_env.py`); проход `scripts/audit_scraper_guardrails.py` держи
  чистым. Стабильные legacy-парсеры без поломки не переписывай.
- Bronze: append или замена партиции с completeness guard и natural-key дедупликацией.
  Допуск новых/спящих источников — по [чеклисту](docs/operations/NEW-SOURCE-AND-SILVER-CHECKLIST.md).
- Перед PR проверь потребителей изменённых функций, parser version и batch identity:
  совместимость или явная миграция. Если меняются выходные строки парсера, подними
  `PARSER_VERSION`; схемы Bronze для тестов — `tests/fixtures/bronze_schemas.json`.
- Transforms (только по явной задаче): [Silver charter](docs/decisions/silver-charter.md),
  [SQL-памятка](dags/sql/silver/README.md), [Gold-дизайн](docs/design/gold-star-schema.md),
  [правила имён](docs/decisions/canonical-naming.md).

## Риск и проверка

- **Обычная правка** (код сбора или парсера без смены схемы и `PARSER_VERSION`, тесты,
  документация, новый read-only скрипт):
  focused-тест изменённого поведения, `scripts/select_tests_by_diff.py`, `git diff --check`,
  зелёный CI. Модельное ревью не нужно; после зелёного CI PR можно слить в рамках
  разрешённой задачи.
- **Высокий риск** — общий writer и `scrapers/base/**`, удаление или перезапись данных (DML,
  чистки), изменение контракта Bronze (любая DDL/смена схемы, включая новую колонку, смена
  `PARSER_VERSION`/`SCHEMA_VERSION`, natural key или партиционирования), общий Trino/proxy-код,
  расписания и бюджеты, auth, ослабление DQ. Это же триггеры `NEEDS_OWNER` в
  [контракте автодоставки](deploy/shared/auto_deliver_contract.md).
  Нужны полный unit suite на итоговом SHA, один независимый ревьюер (DeepSeek через
  `opencode` или Antigravity CLI; до трёх раундов, только подтверждённые дефекты, при повторе
  блокера — карточка решения владельцу) и явное разрешение владельца на merge и доставку.
  Для DML/смены схемы заранее проверь восстановление данных: откат кода их не вернёт.
- Тесты — по [TESTING.md](TESTING.md): основа — «сохранённая настоящая страница → ожидаемые
  строки». Привязывай результаты проверок к Git SHA; если итоговое дерево отличается от
  проверенного, проверку повтори. Обязательные CI и защита ветки действуют для всех PR;
  изменение инструкций дополнительно проверяй в новой сессии.

## Сдача и production

- Каждая issue содержит секцию «Приёмка» по [шаблону](.github/ISSUE_TEMPLATE/task.md);
  стадии сдачи — в [READINESS](docs/operations/READINESS.md), трекер — в
  [правилах](.github/PROJECT_README.md). Если после merge нужна приёмка, не пиши
  `Closes`/`Fixes`.
- Production-действия (пауза/запуск DAG, Compose, миграции, чистки) и платные расходы — только
  с явным разрешением владельца. Автодоставка — по регламенту источника и
  [контракту](deploy/shared/auto_deliver_contract.md). Включение раздела в расписание — после
  разрешённого bounded canary с receipt, readback и DQ одного запуска.
- Идущие приёмки не сбрасывай и не закрывай без владельца; посторонний релиз серию не
  сбрасывает. Наблюдение после доставки нужно только для изменений высокого риска.
- Handoff `/root/handoffs/<источник>-latest.md` обновляй по доказательствам: компактно
  (≤ 150 строк) по [шаблону](docs/operations/HANDOFF-TEMPLATE.md), старое — в
  `/root/handoffs/archive/`. Постоянное описание источника — на его странице, не в handoff.
