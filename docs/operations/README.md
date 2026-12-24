# Карта источников и действующих инструкций

Начало работы: [AGENTS.md](../../AGENTS.md) → задача/issue и актуальный host handoff →
страница источника ниже → [проверки](../../TESTING.md) и [стадии сдачи](READINESS.md).
Документы показывают точки входа в код этой версии и не утверждают, что DAG сейчас
включён, доставлен или принят. Расписания, mounts, окна доставки и разрешения проверяются
на хосте по свежему handoff `/root/handoffs/<источник>-latest.md`.

Прогресс сбора по всем источникам: `python scripts/coverage_report.py --host-read-only`
([скрипт](../../scripts/coverage_report.py)).

## Главные источники

Решение ревью 14.12.2026 ([#2678](https://github.com/sergeykuznetsov1995/data-platform-football/issues/2678)):
развиваются только эти источники. У каждого одна страница — вход для агента; остальные
документы источника — справка, на которую она ссылается.

| Источник | Страница | Handoff на хосте |
| --- | --- | --- |
| SofaScore | [sofascore.md](sofascore.md) | `/root/handoffs/sofascore-latest.md` |
| Transfermarkt | [transfermarkt.md](transfermarkt.md) | `/root/handoffs/transfermarkt-latest.md` |
| FotMob | [fotmob.md](fotmob.md) | `/root/handoffs/fotmob-latest.md` |
| WhoScored | [whoscored.md](whoscored.md) | `/root/handoffs/whoscored-latest.md` |

## Второстепенные источники

Работают как есть; их чинят только при поломке сбора или потере данных. Новые эпики и
доработки по ним не ведутся.

| Источник | Точка входа в сбор | Контракт / описание данных | Runbook |
| --- | --- | --- | --- |
| ESPN | [current](../../deploy/espn/dags/dag_espn_current.py), [history](../../deploy/espn/dags/dag_espn_history.py), [silver](../../dags/dag_transform_espn_silver.py) | [parser contracts](../../scrapers/espn/parser_contracts.py), [реестр/transport](../../configs/espn/README.md), [silver schema](../../configs/medallion/espn_silver/core_schema.yaml) | [паспорт espn-bronze](espn-bronze-passport.md), [детали контура и доставки](../../deploy/espn/README.md) |
| FBref | [ingest](../../dags/dag_ingest_fbref.py), [backfill](../../dags/dag_backfill_fbref.py) | [typed Bronze](../../scrapers/fbref/typed_bronze.py), [поля страницы матча](fbref-match-fields.md) | [шестичасовые окна](fbref-six-hour-windows-1322.md), [maintenance lock](fbref-maintenance-lock-1322.md), [транспорт](fbref-paid-transport.md), [Silver retirement](fbref-silver-retirement-1634.md), [сводка областей страниц](fbref-page-scope-summary-1805.md) |
| Understat | [ingest](../../dags/dag_ingest_understat.py) | [table contracts](../../scrapers/understat/contracts.py) | [сбор и приёмка](understat-production.md), [автомат доставки](../../deploy/understat/README.md) |
| ClubElo | [ingest](../../dags/dag_ingest_clubelo.py) | [parser](../../scrapers/clubelo/parse.py), [daily](../../scrapers/clubelo/daily.py) | [автомат и приёмка](../../deploy/clubelo/README.md) |
| Capology | [ingest](../../dags/dag_ingest_capology.py) | [scraper](../../scrapers/capology/scraper.py) | Отдельного актуального versioned runbook нет; до live-действий получить host passport/handoff |
| SoFIFA | [ingest](../../dags/dag_ingest_sofifa.py) | [scraper](../../scrapers/sofifa/scraper.py) | Отдельного актуального versioned runbook нет; до live-действий получить host passport/handoff |
| Football-Data / MatchHistory | [ingest](../../dags/dag_ingest_matchhistory.py) | [scraper](../../scrapers/matchhistory/scraper.py) | Отдельного актуального versioned runbook нет; до live-действий получить host passport/handoff |

Легаси-DAG ESPN (`dag_ingest_espn.py` и прежний native-v2 Silver DAG) выведены из `master` (`#1515`);
действующий сбор ESPN — изолированный контур `espn-live` ([паспорт](espn-bronze-passport.md)), а актуальный
витринный [dag_transform_espn_silver.py](../../dags/dag_transform_espn_silver.py) (7 таблиц Charter §8 под `src_espn`,
`08:53 МСК`, принят в `#2707` / `#2702`) работает на общем Airflow как read-only потребитель нативного Bronze. FotMob orchestrator
создаётся только для изолированного стека; не включай его в общем scheduler.
Наличие нескольких DAG у источника не разрешает запускать все или поднимать вторую
копию работающего процесса. Не выполняй команды установки из runbook только потому,
что они присутствуют в документе.

Общие модули writer требуют контракта всех потребителей и отдельного регламента
[shared-writer](../../deploy/shared_writer/README.md); исходная постановка и риск
доставки описаны в [плане ClubElo #1465](clubelo-1465-shared-writer-delivery.md).
Датированное разрешение/ограничение в старом плане не заменяет актуальный handoff.

Transforms заморожены ([#2676](https://github.com/sergeykuznetsov1995/data-platform-football/issues/2676)):
Silver/Gold не меняют и не чинят под изменения Bronze без явной задачи. Справка для будущей
работы: [Silver charter](../decisions/silver-charter.md),
[SQL-памятка](../../dags/sql/silver/README.md), [Gold-дизайн](../design/gold-star-schema.md),
[canonical naming](../decisions/canonical-naming.md). Историческая [матрица платформы](PROD-CHECKLIST.md)
не является свежей приёмкой источников.
