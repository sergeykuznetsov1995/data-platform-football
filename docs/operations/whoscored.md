# WhoScored: страница источника

Главный источник по решению ревью 14.12.2026 (#2678). Живое состояние (`prod_sha`, выключатель
доставки, серии приёмки, разрешения) — `/root/handoffs/whoscored-latest.md`; эта страница его
не заменяет.

## Что собираем

- Единица покрытия — завершённый матч (`whoscored_schedule.status = 6`) с событиями Opta
  `matchCentreData`. Знаменатель — каталог старших мужских турниров
  ([catalog.py](../../scrapers/whoscored/catalog.py)); детальные события есть для турниров класса A.
- Основные таблицы `iceberg.bronze`: `whoscored_schedule`, `whoscored_matches`, `whoscored_events`,
  составы и статистика матчей, xG стадий (`whoscored_team_stage_stats`,
  `whoscored_player_stage_stats`), каталог (`whoscored_competitions/seasons/stages`) и манифест
  `whoscored_match_ingest_manifest`.
- Разбор — [parsers.py](../../scrapers/whoscored/parsers.py), запись и схемы таблиц —
  [repository.py](../../scrapers/whoscored/repository.py); схемы для тестов —
  `tests/fixtures/bronze_schemas.json`.
- Физические таблицы только дописываются; коммит — строка манифеста. Downstream и проверки
  читают только `*_current` и `*_latest_success` ([repository.py](../../scrapers/whoscored/repository.py)).
- Сырьё: `s3://${ICEBERG_WAREHOUSE}/raw/whoscored`, неизменяемые gzip-блобы по хэшу
  ([raw_store.py](../../scrapers/whoscored/raw_store.py)). Сначала raw, потом разбор; переразбор
  не обращается к сайту. Версия парсера — `whoscored-parser-v9`.

## Как устроено

- Изолированный контур `/root/whoscored-1017-runtime` вне общего стека: свой scheduler
  `whoscored-airflow-scheduler`, метабаза `whoscored-airflow-metadb`, `whoscored_flaresolverr`.
  Compose-проекты `whoscored-airflow` ([airflow.compose.yaml](../../deploy/whoscored/airflow.compose.yaml))
  и `whoscored-gw` ([gw.compose.yaml](../../deploy/whoscored/gw.compose.yaml)).
- Код смонтирован read-only из `$RUNTIME/src` (detached worktree на SHA master); в `$RUNTIME/dags` —
  копии двух DAG и [.airflowignore](../../deploy/whoscored/.airflowignore).
- Актуалка — [dag_ingest_whoscored](../../dags/dag_ingest_whoscored.py), `0 10,22 * * *` UTC,
  `max_active_runs=1`: `discover_catalog` → `ingest_matches` → `ingest_stages` (понедельник до
  12:00 UTC) → `validate_data` → `validate_bronze_freshness`. Критерий `validate_data`: ≥ 99 %
  сыгранных матчей закрыты за 24 ч ([whoscored_criterion.py](../../dags/scripts/whoscored_criterion.py)).
- История — [dag_backfill_whoscored](../../dags/dag_backfill_whoscored.py), `@continuous`, чанки до
  25 матчей, 1–4 воркера (Variable `whoscored_history_workers`, логика —
  [history.py](../../scrapers/whoscored/history.py)); уступает актуалке. Выключается Variable
  `whoscored_history_enabled=false` или паузой DAG.
- Транспорт: `--transport-policy direct_only` через резидентский пул, платного шлюза нет.
  Предохранитель `source-circuit-v1.json` ставит паузу 15 → 30 → 60 мин при блоке Cloudflare.
- Запись в Trino — учётка `src_whoscored`; `TrinoBudget` пропускает ≤ 1 коммит в 60 с на таблицу
  ([trino_budget.py](../../scrapers/whoscored/trino_budget.py)).
- Доставка автоматическая: cron `15 * * * *` запускает `/root/whoscored-auto-deliver.sh` (копия
  [auto_deliver.sh](../../deploy/whoscored/auto_deliver.sh)). Ставит `origin/master`, только если
  менялись пути WhoScored и контур свободен, проверяет импорт DAG и первый завершённый прогон
  (прирост `whoscored_matches`/`whoscored_events`); при сбое откатывается на прежний SHA.
  Состояние — `/root/watchdog/state/whoscored-*`, журнал — `/root/whoscored-deliveries/auto_deliver.log`.
  Общие правила — [контракт автодоставки](../../deploy/shared/auto_deliver_contract.md).
- **Автомат WhoScored не классифицирует `NEEDS_OWNER`:** смена схемы или `PARSER_VERSION`
  уедет в production сразу после merge. Перед merge такой правки согласуй с владельцем окно и
  при необходимости выключатель `whoscored-auto-deliver.off`.

## Как запустить и остановить

- Штатно — по расписанию и через автодоставку. Ручной trigger DAG — **требует разрешения владельца**.
- Проверка автомата без записи: `/root/whoscored-auto-deliver.sh --check`.
- Остановить автодоставку: `touch /root/watchdog/state/whoscored-auto-deliver.off`. Снятие
  выключателя — после разбора журнала, **требует разрешения владельца**.
- Откат кода контура: `/root/whoscored-auto-deliver.sh --rollback [sha]` — **требует разрешения владельца**.
- История: включение, смена `whoscored_history_enabled`/`whoscored_history_workers` и снятие паузы
  с `dag_backfill_whoscored` — **требуют разрешения владельца**.
- Установка и пересадка контура (`docker compose -p whoscored-airflow ... up -d --no-deps ...`) — по
  [deploy/whoscored/README.md](../../deploy/whoscored/README.md), **требует разрешения владельца**.
- [cleanup_whoscored_legacy_duplicates.py](../../scripts/cleanup_whoscored_legacy_duplicates.py) —
  по умолчанию `--dry-run`; `--execute` — DML, **требует разрешения владельца** и простоя writer'ов.

## Как проверить состояние

Только чтение, около 2 минут:

```bash
docker ps --filter "name=whoscored" --format "table {{.Names}}\t{{.Status}}"
docker exec whoscored_flaresolverr df -h /tmp            # норма < 50 %
head -n 5 /root/watchdog/state/whoscored-accepted /root/watchdog/state/whoscored-inflight \
  /root/watchdog/state/whoscored-auto-deliver.off 2>/dev/null || true
docker exec whoscored-airflow-metadb psql -U airflow -d airflow -c \
  "SELECT dag_id, is_paused, has_import_errors FROM dag;
   SELECT dag_id, state, start_date, end_date FROM dag_run
   WHERE dag_id IN ('dag_ingest_whoscored','dag_backfill_whoscored')
   ORDER BY start_date DESC NULLS LAST LIMIT 8;"
tail -n 20 /root/whoscored-deliveries/auto_deliver.log 2>/dev/null || true
/root/.claude/bin/trino-ro.sh "SELECT state, count(*), max(fetched_at) FROM iceberg.bronze.whoscored_match_ingest_manifest WHERE fetched_at >= current_timestamp - INTERVAL '2' DAY GROUP BY 1"
```

Признаки здоровья: контейнеры `Up (healthy)`, у DAG нет import errors, `whoscored-accepted`
совпадает с `prod_sha` из handoff, задачи актуалки завершаются `success`.

Покрытие всех источников (строка WhoScored — «завершённый матч», ~5 минут):
`python scripts/coverage_report.py --host-read-only`.

## Что нельзя

- Править `/root/whoscored-1017-runtime/{src,dags}` руками: автомат увидит грязное дерево.
- Выполнять общие `docker compose up/down`, `make up/down`; сервисы контура — поимённо с `--no-deps`.
- Удалять `whoscored-auto-deliver.off`, править `whoscored-accepted`/`whoscored-inflight` без владельца.
- Включать `dag_backfill_whoscored` или повышать число воркеров без разрешения владельца.
- Запускать ветку `{"replay": true}` в `dag_backfill_whoscored` без отдельного решения владельца.
- Обходить no-shrink guard'ы расписания, инцидентов, xG стадий и перепарса опубликованных матчей.
- Читать физические таблицы в обход `*_current`/`*_latest_success` в downstream и проверках.
- Включать платный шлюз или выполнять команды из архива церемонии `#954`.
- Ослаблять `TrinoBudget` и `max_attempts = 1`; повторять вставку вслепую после
  `TrinoAmbiguousWriteError`.
- Читать или выводить пул прокси, `.env` и пароли.

## Подробности (справка)

- [whoscored-bronze.md](whoscored-bronze.md) — паспорт: раскладка контура, инварианты, знаменатель,
  полосы, учёт байт, особенности данных.
- [deploy/whoscored/README.md](../../deploy/whoscored/README.md) — compose-проекты, тики автодоставки,
  ручные режимы, установка.
- [whoscored-events-backfill-known-missing.md](../decisions/whoscored-events-backfill-known-missing.md) —
  реестр санкционированных пропусков событий топ-5.
- [whoscored-production.md](whoscored-production.md) — заглушка списанного паспорта.
- [whoscored-production-954-retired.md](whoscored-production-954-retired.md) — архив церемонии `#954`, не runbook.
