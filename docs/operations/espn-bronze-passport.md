# Паспорт `espn-bronze` (production, эксплуатация и чек-лист)

Актуальный эксплуатационный паспорт изолированного контура **ESPN Bronze** (эпик `#1456`, задача `#1517`).
Текущий `prod_sha`, статус автодоставки, открытые окна приёмки и разрешения владельца всегда сверяются по `/root/handoffs/espn-latest.md`.
Подробные схемы таблиц, форматы журналов и процедуры первой установки — в [deploy/espn/README.md](../../deploy/espn/README.md) и [configs/espn/README.md](../../configs/espn/README.md).

---

## 1. Где прод (production footprint)

| Компонент | Фактическое расположение / имя | Назначение |
| --- | --- | --- |
| Compose-проект | `espn-live` ([airflow.compose.yaml](../../deploy/espn/airflow.compose.yaml)), `working_dir=/root/espn-deploy` | Изолированный Airflow-контур ESPN (ничего ESPN в общем `compose.yaml`) |
| Контейнеры | `espn-live-airflow-scheduler-1`, `espn-live-airflow-webserver-1`, `espn-live-airflow-metadb-1` | Scheduler, Webserver, собственная Postgres metadb |
| Тома и сети | `espn_live_state`, `espn_live_logs`, `espn_live_pgdata`; сети `espn-live_default` + внешняя `data-platform_default` | Состояние заслонки/стоп-файлов, логи, metadb; доступ к Trino и SeaweedFS |
| Смонтированный код (ro) | `/root/espn-release-<sha>/{deploy/espn/dags,scrapers,configs/espn}` → `/opt/airflow/{dags,scrapers,configs/espn}` | Активный релиз, создаваемый и переключаемый `auto_deliver.py` |
| DAG актуалки | [`dag_espn_current`](../../deploy/espn/dags/dag_espn_current.py) — `20 1,7,13,19 * * *` (UTC), пул `espn_live` (`4` слота) | Волны текущих турниров по [denominator.tsv](../../configs/espn/denominator.tsv) (`163` целевых турнира); `TASK_TIMEOUT=25 мин`, `DAGRUN_TIMEOUT=50 мин` (волна `8–11 мин`) |
| DAG истории и глубины | [`dag_espn_history`](../../deploy/espn/dags/dag_espn_history.py) — `7 * * * *` (раз в час), пул `espn_history` (`1` слот) | Исторические сезоны (`BUDGET=42 мин`, `TASK_TIMEOUT=47 мин`, `DAGRUN_TIMEOUT=48 мин`; deep Core `DEEP_BUDGET=3 мин` в начале часа и при idle) |
| Таблицы Bronze (`iceberg.bronze.`) | `espn_match`, `espn_match_lineup` (+ deep player stats), `espn_team_stats`, `espn_match_events`, `espn_plays` | Нативный Bronze, партиционирование `(competition_slug, season_year)` |
| Служебные таблицы (`iceberg.ops.`) | `espn_wave_tournament_v1`, `espn_recheck_v1`, `espn_history_queue_v1`, `espn_depth_v1`, `espn_deep_retry_v1`, `espn_deep_player_retry_v1`, `espn_request_journal_v1` | Журналы волн, перепроверок, очереди истории, карты глубины, ретраев и сетевых запросов (`espn_http_attempt_v1` выведена в PR `#2794`) |
| Витрины Silver Core | [`dag_transform_espn_silver`](../../dags/dag_transform_espn_silver.py) — `53 5 * * *` (UTC, `08:53 МСК`) на общем Airflow | 7 таблиц Silver Core под `src_espn`, читает нативный Bronze (вне compose `espn-live`; принят `24.12.2026` в `#2707`/`#2702`: `7/7 COMPLIANT`, `0` DQ) |
| Raw-хранилище | `ESPN_RAW_STORE_URI=s3://${ICEBERG_WAREHOUSE}/raw/espn` ([raw_store.py](../../scrapers/espn/raw_store.py)) | Иммутабельные content-addressed сырые JSON-ответы (`raw_uri`, `raw_sha256`, `espn-raw-v2`) |
| Автодоставка | `/root/espn-deploy/auto_deliver.py` (из [deploy/espn/auto_deliver.py](../../deploy/espn/auto_deliver.py)), cron `4-59/5 * * * *` | Автоматический прогон релиза из `master` при изменении путей контура |
| Сторож и сводка | `/root/watchdog/espn_stall_watch.py` (cron `9,24,39,54 * * * *`), `/root/watchdog/status_page.py` (обёртка `/root/watchdog/morning_report.py`) | Алерты в Telegram и строка состояния контура |

---

## 2. Что свято (защищённые объекты и инварианты)

- **Изоляция контура:** `espn-live` работает отдельно от общего Airflow; запрещено добавлять DAG сбора ESPN в общий `compose.yaml` или `dags/` (легаси `dag_ingest_espn.py` и прежний native-v2 Silver DAG выведены из `master` в `#1515`; актуальный витринный `dag_transform_espn_silver.py` работает на общем Airflow как read-only потребитель нативного Bronze).
- **Замороженный легаси Bronze:** таблицы `iceberg.bronze.espn_schedule`, `iceberg.bronze.espn_lineup`, `iceberg.bronze.espn_matchsheet` **не удалять и не переименовывать** — их читают действующие E3/Gold (`dags/sql/silver/espn_{lineup,matchsheet}.sql`, `dag_transform_e3.py`, `gold.fct_lineup`, `gold.dim_venue`).
- **Деревья релизов и состояние:** не редактировать вручную `/root/espn-release-*` и том `espn_live_state`; все изменения кода идут только через PR в `master` и штатную автодоставку.
- **Прямой транспорт (0 платных прокси-байт):** все HTTP-запросы идут напрямую с VM через единую заслонку `TransportGate` ([transport_policy.json](../../configs/espn/transport_policy.json)); полоса истории всегда уступает долгу актуалки (`live_share=0.5`, `priority_weight=1`, `weight_rule="absolute"`).
- **Запись Zero-Trino (`PyIceberg`) и read-only Trino:**
  - вся запись Bronze и `ops`-таблиц идёт напрямую через `PyIceberg` (`EspnIcebergWriter` / `PyIcebergBronzeWriter` через Lakekeeper REST и SeaweedFS S3) с кешированием каталога/FileIO и укрупнением пачек (до `160` матчей / `10` турнир-сезонов в истории, PR `#2779`);
  - выделенная учётка Trino `src_espn` (`TRINO_SRC_ESPN_PASSWORD`) обязательна без молчаливого отката и используется только для read-only проверок (`scrapers.espn.criterion`, `scripts/espn_history_host.py`, `espn_stall_watch.py`) и витрин Silver;
  - прежняя запись через Trino (`trino_budget.py`, `ready_replace.py`), локальные базы `http-attempts.sqlite3`/`pace.sqlite3`, таблица `espn_http_attempt_v1` и модули замера темпа `#1510` выведены из контура (PR `#2794`, `#2796`);
  - **не гонять тяжёлые ad-hoc сканы** во время активного тика сбора и ночной пересборки Silver Core.
- **Без `pause_all` и без отката качества:** сбой турнира отражается красной записью в `espn_wave_tournament_v1` и тревожным правилом `red:<slug>`; более бедный ответ ESPN отклоняется защитой «не хуже» (`downgrade_rejected` в [recheck.py](../../scrapers/espn/recheck.py)).

---

## 3. Проверка состояния за 2 минуты (read-only)

Выполнять с хоста без изменений состояния и без тяжёлых сканов Trino:

```bash
# 1. Контейнеры, активный SHA релиза и выключатель автодоставки
docker ps --filter "name=espn-live" --format "table {{.Names}}\t{{.Status}}"
cat /root/espn-deploy/state/accepted /root/espn-deploy/state/accepted-prev
ls -la /root/espn-deploy/state/off 2>/dev/null && cat /root/espn-deploy/state/off || echo "auto_deliver: ON"

# 2. Последние запуски DAG в собственной metadb (espn-live)
docker exec espn-live-airflow-metadb-1 psql -U airflow -d airflow -c \
  "SELECT dag_id, run_id, state, start_date, end_date
   FROM dag_run WHERE dag_id IN ('dag_espn_current','dag_espn_history')
   ORDER BY start_date DESC LIMIT 12;"

# 3. Сторож и журнал автодоставки
tail -n 15 /root/watchdog/espn_stall_watch.log
tail -n 15 /root/watchdog/espn_auto_deliver_cron.log

# 4. Критерий свежести и покрытия за вчерашние сутки UTC (только внутри espn-live)
docker exec espn-live-airflow-scheduler-1 python3 -m scrapers.espn.criterion "$(date -u -d yesterday +%F)"
```

Признаки здорового контура:
- все 3 контейнера `espn-live-airflow-*` в состоянии `Up (healthy)`, `accepted` совпадает с ожидаемым `prod_sha` из `/root/handoffs/espn-latest.md`;
- последние волны `dag_espn_current` и тики `dag_espn_history` имеют статус `success` (для `dag_espn_history` допустим быстрый `idle`, когда очередь пуста или установлен `history.off`);
- в `espn_stall_watch.log` нет активных тревог `paused`, `stall`, `red:<slug>` или `downgrade`;
- `scrapers.espn.criterion` за завершённые сутки показывает `state="measured"`, `coverage_gaps=[]`, `missing_ids=[]`.

---

## 4. Рычаги управления, мониторинг и восстановление

| Механизм | Где настроено | Поведение и восстановление |
| --- | --- | --- |
| **Строка сводки** | `/root/watchdog/status_page.py` (вызывается `/root/watchdog/morning_report.py`) | Проверяет контейнеры `espn-live-airflow-{metadb,scheduler}-1` и `dag_espn_current` без сканов Trino; старые легаси-DAG отсутствуют |
| **Сторож простоя и качества** | `/root/watchdog/espn_stall_watch.py`, state `/root/watchdog/state/espn_stall_state.json` | 4 правила: `paused` (`dag_espn_current`), `stall` (`espn_match._source_fetched_at > 36 ч`), `red:<slug>` (3 красные волны подряд), `downgrade` (`downgrade_rejected` за 24 ч). Ручная проверка: `--dry-run --state /tmp/espn-dry.json` |
| **Ступень темпа и заслонка (`TransportGate`)** | [configs/espn/transport_policy.json](../../configs/espn/transport_policy.json), state в томе `espn_live_state` | Кластеры `site` (`site.web.api.espn.com` + резерв `site.api.espn.com`) и `core` (`sports.core.api.espn.com`). Ступени `steps=[60, 120, 240, 360]`, `live_share=0.5`, лимиты `live=259 200`, `history=518 400` req/day. Жёсткий бан (`3×403/60 с` или `429`) → сброс ступени, `cooldown=900 с`, двойной сброс за час → пауза `6 ч`. Временные сбои (`> 5%` ошибок, минимум `100` логических запросов) → короткое охлаждение `error_cooldown_seconds=300 с` без 6-часовой заморозки (PR `#2782`) |
| **Пулы Airflow** | [deploy/espn/pools.json](../../deploy/espn/pools.json) | `espn_live` (`4` слота, `plan_wave` + `run_tournament`), `espn_history` (`1` слот, `run_history`). Автоматически применяются доставкой |
| **Заслонка полосы истории (мягкий стоп)** | `/opt/airflow/state/espn/history.off` (в томе `espn_live_state`) | Создаётся при необходимости остановить историю без остановки актуалки; проверяется между матчами (`dag_espn_history` завершается чисто) |
| **Заслонка автодоставки (hold)** | `/root/espn-deploy/state/off` | При наличии файла `auto_deliver.py` выходит без выкладки (причина пишется внутри файла; снимается удалением файла по завершении окна) |
| **Журнал доставок и откат** | `/root/espn-deploy/state/{accepted,accepted-prev,rejected}`, `/root/watchdog/espn_auto_deliver_cron.log` | Предыдущий принятый релиз закреплён в `accepted-prev` и остаётся на диске (`/root/espn-release-<prev>`). При сбое свежего релиза `auto_deliver.py` сам откатывается и записывает сломанный SHA в `rejected`; ручной перезапуск своего сервиса — только из `/root/espn-deploy` с `--no-deps` по разрешению владельца |
| **Запись `PyIceberg` и read-only Trino** | [trino_manager.py](../../scrapers/espn/trino_manager.py), [bronze_writer.py](../../scrapers/espn/bronze_writer.py) | Запись в Iceberg идёт через `EspnIcebergWriter` напрямую в Lakekeeper + SeaweedFS S3 (без Trino-коммитов); `EspnTrinoTableManager` под `src_espn` остаётся только read-only для критерия свежести и хостовых отчётов |

---

## 5. Процесс изменений и CI

- Изменения идут по [AGENTS.md](../../AGENTS.md) и [TESTING.md](../../TESTING.md): отдельная ветка `codex/<задача>` в изолированном worktree от `origin/master`, локальный прогон через `dpf-pytest`, проверка `scripts/audit_scraper_guardrails.py --base origin/master --check` и `scripts/select_tests_by_diff.py --base origin/master`.
- Обязательный CI — общий [.github/workflows/ci.yml](../../.github/workflows/ci.yml) (`unit-suite` по diff-selector); отдельный source CI для ESPN не требуется.
- Для high-risk правок (контракты, общий writer/Trino/CI) обязателен один цикл независимого read-only ревью (≤ 3 раунда, DeepSeek через `opencode` или Google/Antigravity CLI). Исторические обёртки Sol, доски Miro и retired acceptance-duty не требуются и не восстанавливаются (`#1517`).

---

## 6. Production checklist (`espn-bronze`, эпик `#1456`)

Матрица ниже фиксирует статус контура `espn-bronze` по доказанным вехам (Silver/Gold вне скоупа Bronze-эпика).
В декабре 2026 контур переведён на прямую запись `PyIceberg`, безопасный антибан, часовой тик истории и очищен от легаси Trino/WhoScored и замеров `#1510` (`PR #2779`, `#2782`, `#2794`, `#2796`).
Финальное закрытие чек-листа и issue `#1517` выполняется после закрытия вехи 2 (`#1512`).

| № | Критерий | Статус | Доказательство / веха |
| --- | --- | --- | --- |
| 1 | Изолированный контур `espn-live` и автодоставка из `master` | ✅ Выполнен | `#1507`, `#1508`, `/root/espn-deploy/auto_deliver.py`, релиз `7356da9e` |
| 2 | Актуалка `dag_espn_current` (`163` турнира, критерий суток `100%`, `0` пробелов) | ✅ Выполнен | `#1504`–`#1506`, `#2522` CLOSED (`2026-12-09`: `due=51/51`, `coverage_gaps=[]`, `missing_ids=[]`) |
| 3 | Норма Trino + учётка `src_espn` (3 суток `≤ 1 440` коммитов/сканов) | ✅ Выполнен | `#2130` CLOSED (`04–06.12`: max `576` commits / `206` scans), `#1557`, `#2235` |
| 4 | Сторож простоя/качества и сводка без легаси-DAG | ✅ Выполнен | `#1496`, `#2241`, `#2265`, `/root/watchdog/espn_stall_watch.py`, `/root/watchdog/status_page.py` |
| 5 | Веха 1 (Tier A `80/80`) и паритет 6 легаси-лиг | ✅ Выполнен | `#1511` CLOSED (`23 719/23 777`, `date_mismatch=0`, `score_mismatch=0`) |
| 6 | Очередь deep Core (`espn_plays` + `espn_match_lineup` stats) и матрица `146/117` | ✅ Выполнен (очередь + матрица) / ⏳ хвост в `#1512` | `#1986` CLOSED (`46/46` тиков, `163/163` в `espn_depth_v1`, `failed=0`); `#1513` матрица `146/117` подтверждена владельцем (`0/30` расхождений ключей с S3) |
| 7 | Вывод легаси `soccerdata` и старого native-v2 Silver DAG из `master` | ✅ Выполнен | `#1515` CLOSED (PR `#2619` → `ba8132d2`, CI `8/8` зелёный) |
| 8 | Веха 2: 7-суточное окно полной истории (`#1512`) и доезд residual (`#1514`) | ⏳ В работе | `#1512` запущена `09.12` (ускорение v1+v2 в PR `#2615`/`#2618`, `prod_sha=7356da9e`, `state/off` hold до `2026-12-17`); `#1514` residual сведён 1-в-1 (`waiver` оформлен `09.12`, `930` матчей доезжают через `#1512`) |
| 9 | Финальная гигиена хоста (`#1516`: старый `espn-airflow`, `espn_control`) | ⏳ Ожидает запуска команды владельцем | Архив и `pg_dump` `espn_control.sql.gz` готовы в `/root/archive/2026-12/espn-1516/`; финальные `docker rm` / `DROP SCHEMA` ждут выполнения с ПК |
| 10 | Паспорт `espn-bronze` и обновлённый `/root/handoffs/espn-latest.md` | ✅ Документ готов / ⏳ закрытие `#1517` по `#1512` | Этот документ + ссылка в [docs/operations/README.md](README.md) + чек-лист в `/root/handoffs/espn-latest.md` |
