# Карта источников и действующих инструкций

Начало работы: [AGENTS.md](../../AGENTS.md) → задача/issue и актуальный host handoff →
строка источника ниже → [проверки](../../TESTING.md) и [стадии сдачи](READINESS.md).
Карта показывает точки входа в код этой версии; она не утверждает, что DAG сейчас
включён, доставлен или принят. Расписания, mounts, окна доставки, PID и разрешения
проверяются на хосте по свежему handoff и паспорту источника.

| Источник | Точка входа в сбор | Контракт / описание данных | Runbook |
| --- | --- | --- | --- |
| ESPN | [current](../../deploy/espn/dags/dag_espn_current.py), [history](../../deploy/espn/dags/dag_espn_history.py) | [parser contracts](../../scrapers/espn/parser_contracts.py), [реестр/transport](../../configs/espn/README.md) | [паспорт espn-bronze](espn-bronze-passport.md), [детали контура и доставки](../../deploy/espn/README.md) |
| FBref | [ingest](../../dags/dag_ingest_fbref.py), [backfill](../../dags/dag_backfill_fbref.py) | [typed Bronze](../../scrapers/fbref/typed_bronze.py), [поля страницы матча](fbref-match-fields.md) | [шестичасовые окна](fbref-six-hour-windows-1322.md), [maintenance lock](fbref-maintenance-lock-1322.md), [транспорт](fbref-paid-transport.md), [Silver retirement](fbref-silver-retirement-1634.md), [сводка областей страниц](fbref-page-scope-summary-1805.md) |
| SofaScore | [актуалка](../../dags/dag_refresh_sofascore_all_mens.py), [история](../../dags/dag_backfill_sofascore_all_mens.py), [игроки](../../dags/dag_players_sofascore_all_mens.py), [ручной ingest](../../dags/dag_ingest_sofascore.py), [raw replay](../../dags/dag_replay_sofascore_raw.py) | [manifest](../../scrapers/sofascore/manifest.py), [конфигурация](../../configs/sofascore/README.md), [знаменатель core](../../configs/sofascore/denominator.tsv) | [контур из семи DAG, production и приёмка игроков #1374](sofascore-production.md), [offline raw replay](sofascore-raw-replay.md) |
| WhoScored | [ingest](../../dags/dag_ingest_whoscored.py), [backfill](../../dags/dag_backfill_whoscored.py) | [repository contracts](../../scrapers/whoscored/repository.py), [known-missing](../decisions/whoscored-events-backfill-known-missing.md) | [паспорт whoscored-bronze](whoscored-bronze.md), [изолированный контур и автомат](../../deploy/whoscored/README.md); церемония `#954` выведена в [архив](whoscored-production-954-retired.md) (`#1487`, `#1493`, зачистка общего стека — `#1489`) |
| Transfermarkt | [ingest](../../dags/dag_ingest_transfermarkt.py), [discovery](../../dags/dag_discover_transfermarkt_registry.py) | [core](../../scrapers/transfermarkt/core.py), [section contracts](../../scrapers/transfermarkt/section_contracts.py), [реестр](../../configs/transfermarkt/README.md) | [изолированный контур (`TM_INGEST_ENGINE=core`)](../../deploy/transfermarkt/README.md) |
| FotMob | [orchestrator](../../dags/dag_orchestrate_fotmob.py), [daily trigger](../../dags/dag_trigger_fotmob_daily.py), [backfill](../../dags/dag_backfill_fotmob.py), [c1 refresh](../../dags/dag_refresh_fotmob_c1.py) | [catalog contract](../../scrapers/fotmob/catalog_contract.py), [текущий контракт](fotmob-current-contract.md) | [изолированный контур без церемонии](fotmob-isolated-ceremony-free.md), [измеритель нагрузки Trino](fotmob-load-meter.md) |
| Understat | [ingest](../../dags/dag_ingest_understat.py) | [table contracts](../../scrapers/understat/contracts.py) | [сбор и приёмка](understat-production.md), [автомат доставки](../../deploy/understat/README.md) |
| ClubElo | [ingest](../../dags/dag_ingest_clubelo.py) | [parser](../../scrapers/clubelo/parse.py), [daily](../../scrapers/clubelo/daily.py) | [автомат и приёмка](../../deploy/clubelo/README.md) |
| Capology | [ingest](../../dags/dag_ingest_capology.py) | [scraper](../../scrapers/capology/scraper.py) | Отдельного актуального versioned runbook нет; до live-действий получить host passport/handoff |
| SoFIFA | [ingest](../../dags/dag_ingest_sofifa.py) | [scraper](../../scrapers/sofifa/scraper.py) | Отдельного актуального versioned runbook нет; до live-действий получить host passport/handoff |
| Football-Data / MatchHistory | [ingest](../../dags/dag_ingest_matchhistory.py) | [scraper](../../scrapers/matchhistory/scraper.py) | Отдельного актуального versioned runbook нет; до live-действий получить host passport/handoff |

Легаси-DAG ESPN (`dag_ingest_espn.py`, `dag_transform_espn_silver.py`) выведены из `master` (`#1515`);
действующий вход ESPN — изолированный контур `espn-live` ([паспорт](espn-bronze-passport.md)). FotMob orchestrator
создаётся только для изолированного стека; не включай его в общем scheduler.
Наличие нескольких DAG у источника не разрешает запускать все или поднимать вторую
копию работающего процесса. Не выполняй команды установки из runbook только потому,
что они присутствуют в документе.

Общие модули writer требуют контракта всех потребителей и отдельного регламента
[shared-writer](../../deploy/shared_writer/README.md); исходная постановка и риск
доставки описаны в [плане ClubElo #1465](clubelo-1465-shared-writer-delivery.md).
Датированное разрешение/ограничение в старом плане не заменяет актуальный handoff.

Transforms: [Silver charter](../decisions/silver-charter.md),
[SQL-памятка](../../dags/sql/silver/README.md), [Gold-дизайн](../design/gold-star-schema.md),
[canonical naming](../decisions/canonical-naming.md). Они не добавляют Silver/Gold
к задаче, ограниченной Bronze. Историческая [матрица платформы](PROD-CHECKLIST.md)
не является свежей приёмкой источников.
