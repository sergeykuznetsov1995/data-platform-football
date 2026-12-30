# Паспорт `whoscored-bronze` (production, эксплуатация и чек-лист)

Единственный действующий эксплуатационный паспорт источника **WhoScored Bronze** (эпик `#1457`, задача `#1493`).
Текущий `prod_sha`, состояние выключателя автодоставки, ход активных серий приёмки и разрешения владельца всегда сверяются по `/root/handoffs/whoscored-latest.md`.
Детали часового автомата доставки и compose-раскладки изолированного контура — в [deploy/whoscored/README.md](../../deploy/whoscored/README.md).

> [!NOTE]
> Прежний 3 380-строчный контракт `#954` (`direct_then_paid`, платный шлюз `whoscored_paid_gateway`, daily issuer, BuildKit provenance и `ready-v1` церемония) **выведен из эксплуатации** (`#1473`, `#1487`, `#1493`; архивная копия — [whoscored-production-954-retired.md](whoscored-production-954-retired.md)). Источниковые host-скиллы `~/.claude/skills/*-bronze` заменены версионируемыми паспортами в `docs/operations/` ([README.md](README.md)).

---

## 1. Где прод (production footprint)

| Компонент | Фактическое расположение / имя | Назначение |
| --- | --- | --- |
| Изолированный контур | `/root/whoscored-1017-runtime` (`$WHOSCORED_RUNTIME_DIR`) | Отдельный runtime вне общего стека `data-platform` (`#1473`) |
| Compose-проекты | `whoscored-airflow` ([airflow.compose.yaml](../../deploy/whoscored/airflow.compose.yaml)) и `whoscored-gw` ([gw.compose.yaml](../../deploy/whoscored/gw.compose.yaml)) | `whoscored-airflow-scheduler`, `whoscored-airflow-metadb` (том `whoscored_airflow_pgdata`), `whoscored_flaresolverr` (`tmpfs /tmp:size=2g`) |
| Смонтированный код (ro) | `$RUNTIME/src` (detached `git worktree` от `/root/data-platform-football`) → `/opt/whoscored-src:ro` | `PYTHONPATH=/opt/whoscored-src:/opt/whoscored-src/dags` (`WHOSCORED_RUNTIME_ROOT=/opt/whoscored-src`) |
| Смонтированные DAG (ro) | `$RUNTIME/dags` (копии двух DAG + [.airflowignore](../../deploy/whoscored/.airflowignore)) → `/opt/airflow/dags:ro` | Копирование через временный файл + `mv` защищает от устаревшего inode при `git checkout` (`#1263`) |
| Пул резидентских прокси | `/root/proxys_whoscored.txt` (`$WHOSCORED_PROXY_HOST_FILE`) → `/opt/airflow/proxys_whoscored.txt:ro` | Прямой резидентский пул (`--transport-policy direct_only`, без платного шлюза `#954`) |
| Состояние и журналы | `$RUNTIME/{logs,spool,circuit}` → `/opt/airflow/logs` (`source-circuit-v1.json`, `request_ledger.*.jsonl`, `request_ledger.day.json`, SQLite `TrinoBudget` и `HistoryState`) | Локальные блокировки коммитов, заслонка Cloudflare, суточный учёт байт и аренды истории |
| DAG актуалки | [`dag_ingest_whoscored`](../../dags/dag_ingest_whoscored.py) — `0 10,22 * * *` UTC (`max_active_runs=1`) | `discover_catalog` → `ingest_matches` → `ingest_stages` (понедельник до `12:00 UTC`) → `validate_data` → `validate_bronze_freshness` |
| DAG истории | [`dag_backfill_whoscored`](../../dags/dag_backfill_whoscored.py) — `@continuous` (`max_active_runs=1`, управляемая пауза + Variable `whoscored_history_enabled`) | Чанки по `25` матчей (`scrapers/whoscored/history.py`), `1..4` воркера (`whoscored_history_workers`), плюс ручная ветка `{"replay": true}` |
| Raw / Ops S3-хранилище | `s3://${ICEBERG_WAREHOUSE}/raw/whoscored` и `s3://${ICEBERG_WAREHOUSE}/ops/whoscored` ([raw_store.py](../../scrapers/whoscored/raw_store.py)) | Иммутабельные content-addressed gzip-ответы (`blobs/sha256/...`) и операционные квитанции |
| Автодоставка | `/root/whoscored-auto-deliver.sh` (копия [deploy/whoscored/auto_deliver.sh](../../deploy/whoscored/auto_deliver.sh)), cron `15 * * * *` | Выкладка `origin/master` при свободной актуалке, проверка импорта и приёмка по приросту в `iceberg.bronze` |
| Наблюдаемость и сводка | `/root/watchdog/status_page.py`, состояние доставки `/root/watchdog/state/whoscored-*` | Мониторинг контейнеров, `dag_ingest_whoscored`, `/tmp` у `whoscored_flaresolverr` и статуса доставки |

**Остатки церемонии на общем стеке (`#1489`, PR-C):** файлы `deploy/whoscored/gateway.compose.yaml`, `scrapers/whoscored/runtime_contract.{py,lock}`, `docker/images/airflow/whoscored_runtime_startup.py` и `.github/workflows/whoscored-ci.yml` в изолированном контуре не используются с `#1487` и удаляются отдельной согласованной операцией на общем стеке в `#1489`.

---

## 2. Что свято (защищённые инварианты)

- **Манифест — единственная точка коммита (`whoscored-parser-v9`):** физические таблицы бизнес-данных в `iceberg.bronze` пополняются append-only (`ws2-*` для матчей, `wsp2-*` для превью, `wss2-*` для скоупов/стадий, `wsc2-*` для каталога). Downstream-витрины Silver/Gold и проверки полноты читают **только** представления `*_current` и `*_latest_success` ([repository.py](../../scrapers/whoscored/repository.py)).
- **Raw-cache first:** каждый сетевой ответ сначала атомарно сохраняется и верифицируется в `raw/whoscored`, после чего разбирается парсером. Повторный прогон и обновление версии парсера (`v8 → v9`, `#1483`) читают сырой блоб из S3 без повторного обращения к `whoscored.com`. Для массового офлайн-переразбора без прокси и браузера используйте `run_whoscored_scraper.py replay --offline --scope <LEAGUE=SEASON>` или `--all-scopes` (опция `--only-outdated-parser`, параллельное чтение `--replay-io-workers` и разбор `--replay-parse-workers`, батч-коммиты по `500` матчей).
- **Транспорт и защита от банов:** оба DAG работают в режиме `--transport-policy direct_only` через резидентский пул (`WHOSCORED_SOURCE_POOL_SLOTS` в диапазоне `2..4`). Запуски браузерных сессий `whoscored_flaresolverr` разнесены глобальным губернатором (интервал `≥ 546 мс`), в полосе `daily` включена ротация порта при Cloudflare-челлендже (`WHOSCORED_ROTATE_POOL_ON_CHALLENGE=1`), а общий предохранитель `source-circuit-v1.json` открывает паузу `15 → 30 → 60 мин` при подтверждённом блоке. Ответы турецкой ISP-заглушки BTK и внутренняя страница Chrome `New Tab` классифицируются как временные сбои транспорта/браузера и никогда не кэшируются как данные матча (`#2473`).
- **Норма записи и чтения Trino (`#2128`):**
  - выделенная учётка `src_whoscored` (`TRINO_SRC_WHOSCORED_PASSWORD`, поле `source` различает `whoscored-current`, `whoscored-history`, `whoscored-service`);
  - общий локальный бюджет `TrinoBudget` ([trino_budget.py](../../scrapers/whoscored/trino_budget.py)) ограничивает каждую таблицу/манифест интервалом `INTERVAL = 60 с` (`≤ 1 440` коммитов/сутки и `≤ 1 440` опросов манифеста/сутки) и коалесцирует снимок `history_coverage` на 60 секунд;
  - `max_attempts = 1` + `WRITE_TIMEOUT = 45 мин` ограждения слота `commit:` при неопределённом обрыве (`TrinoAmbiguousWriteError` без слепого повтора вставки);
  - таблицы каталога и скоупов (`_SCOPE_BULK_ARROW_TABLES`) пишутся одним Parquet-коммитом PyIceberg (`bulk_arrow=True`), исключая сотни мелких `INSERT VALUES` и временных `__stg_*` таблиц.
- **Защита от сжатия снимков (completeness / no-shrink guards):** расписание скоупа (`whoscored_schedule`), сводные инциденты (`whoscored_match_incidents`), xG-снимки стадий (`#1899`) и перепарс уже опубликованного матча проверяются на несокращение опубликованных строк (исключение для естественного истечения коэффициентов — `whoscored_match_bets`; точечные исправления источника фиксируются только по явному решению владельца с проверкой сырых блобов, `#1600`, `#2473`).
- **Операционная дисциплина:** не редактировать вручную файлы внутри `/root/whoscored-1017-runtime/{src,dags}`, не выполнять общие `docker compose up/down` и не сбрасывать `/root/watchdog/state/whoscored-auto-deliver.off` во время активного окна приёмки без указания владельца.

---

## 3. Знаменатель, две полосы сбора и критерии здоровья

### Знаменатель и классификация турниров
- `discover_catalog` публикует полный каталог турниров старших мужских команд (`whoscored_competitions_current`, `whoscored_seasons_current`, `whoscored_stages_current`), отсекая женские, молодёжные, резервные и академические лиги с сохранением причины и аудита технических дублей ([catalog.py](../../scrapers/whoscored/catalog.py)).
- В активном окне сезонов каталог ведёт **53 активных скоупа**. Из них детальный Opta `matchCentreData` (класс A) источник отдаёт для **22 ключевых турниров** (топ-5 европейских лиг, Championship / League One / League Two, Eredivisie, Liga Portugal, Süper Lig, РПЛ, Бельгия, Бразилия Серия A, MLS, Аргентина, Лига чемпионов, Лига Европы, Лига конференций, Кубок Либертадорес, ЧМ, Евро).
- Перенесённые матчи (`status = 2`, `#1602`) и сыгранные игры без подтверждённого стартового состава (`is_lineup_confirmed = FALSE`, `#1474`) не входят в закрываемый знаменатель событий. Для стадий без Opta-покрытия действует двухшаговое доказательство `not_available` (1 проба для стадии из единственного матча, 2 негативных ответа для остальных) с перепроверкой раз в `72 ч` внутри доступной стадии и раз в `30 суток` для недоступной/неизвестной стадии.

### Полоса 1 — Актуалка (`dag_ingest_whoscored`, `0 10,22 * * *` UTC)
1. `discover_catalog` — обновляет каталог турниров, сезонов и стадий (`execution_timeout = 4h`).
2. `ingest_matches` — обновляет расписания активных скоупов, добирает завершённые матчи (`MATCH_COMPLETION_GRACE = 3 ч`, окно освежения `MATCH_REFRESH_DAYS = 7`, потолок временных повторов `DAILY_RETRYABLE_MAX_ATTEMPTS = 8`) и предматчевые превью/травмы (`PREVIEW_REFRESH_HOURS = 6`).
3. `ingest_stages` — открывается недельным гейтом `--weekly-gate` только в понедельничном слоте до `12:00 UTC` (`#1478`). Собирает исключительно командные и игроцкие xG-сводки (`STAGE_XG_FEED_POLICY = "xg-only-v1"`: `whoscored_team_stage_stats` / `xg-teamstats` и `whoscored_player_stage_stats` / `xg-stats`), переиспользует финальные снимки завершённых стадий, удерживает прежние данные при временном сбое (`#1899`) и удаляет вытесненные батчи `whoscored_player_stage_stats`. Пустая в источнике таблица `whoscored_referee_stage_stats` из сбора выведена.
4. `ingest_profiles` — еженедельный крупный пакет карточек игроков (`--daily-part profiles --weekly-gate`, до `1 500` игроков за понедельник, `PROFILE_REFRESH_DAYS = 90`, коммиты пачками по `500`), запускается после `ingest_stages` и не влияет на цвет `ingest_matches` / `validate_data`.
5. `validate_data` — проверяет отчёты раннера, полноту коммитов и суточный критерий [whoscored_criterion.py](../../dags/scripts/whoscored_criterion.py) (`≥ 99%` сыгранных матчей с подтверждённым составом закрыты не позднее `24 ч`).
6. `validate_bronze_freshness` — проверяет свежесть базовых таблиц Bronze.

### Полоса 2 — Непрерывная история (`dag_backfill_whoscored`, `#1480`, `#1481`)
- Управляется журналом покрытий `repository.history_coverage()` и локальной базой аренд `HistoryState` ([history.py](../../scrapers/whoscored/history.py), [history_state.py](../../scrapers/whoscored/history_state.py)) без замороженных S3-планов.
- Немедленно уступает полосе актуалки (`current_running() == True`) и выключается без деплоя через Airflow Variable `whoscored_history_enabled` (`false` / пауза DAG). Масштабируется на `1..4` процесса через Variable `whoscored_history_workers` с раздельными портами прокси и переделом шардов на границе скоупа (`owns(key)`).
- Каждый чанк обрабатывает не более `CHUNK_SIZE = 25` матчей (`date < now - 7d`), пауза между активными чанками `30 с`, в простое — `15 мин`. Карточки игроков вынесены в еженедельный `ingest_profiles`, чтобы не плодить мелкие файлы каждые 5 минут (при необходимости включаются флагом `--include-profiles`).
- **Волна 1 (`#1485`):** текущие и предыдущие сезоны (`N`, `N-1`, календарные `2025`/`2026`), включая исторические превью, карточки игроков и пробы неизвестных стадий. Волна 2 открывается только при `first_wave_ready` (`≥ 99%` закрытия волны 1 и `0` неизвестных стадий).
- **Волна 2 (`#1488`):** глубина на 10 сезонов назад до `2015/16` включительно (`FIRST_HISTORY_YEAR = 2015`), сначала топ-5 лиг (с заменой legacy-строк `_game_batch_id IS NULL` / `_preview_batch_id IS NULL` после V2-коммита, `#1482`), затем остальные 17 турниров класса A с пробами `1 матч × стадия`. Глубина старше `2015/16` вынесена за пределы прод-эпика в `#1494`. Обрезанные в источнике страницы матчей ограничены `TRUNCATED_MAX_ATTEMPTS = 3` и переводятся в `terminal/truncated` (`#1484`).

---

## 4. Учёт байт (`#1479`)

- Все HTTP- и браузерные ответы (включая ошибки, заглушки и ретраи; для FlareSolverr — `len(html)` через пул как верхняя оценка) пишутся в посуточно ротируемый журнал `$RUNTIME/logs/whoscored/request_ledger.YYYY-MM-DD.jsonl` с полями `lane` (`current` / `history`), `egress` (`pool:<hash>` / `host`), `transport_mode` и `elapsed_ms`.
- Под тем же файловым замком атомарно обновляется агрегат `$RUNTIME/logs/whoscored/request_ledger.day.json` вида `{utc_date: {lane: bytes}}`.
- Искусственный потолок байт снят решением владельца от `24.09.2026`: счётчик служит для прозрачной наблюдаемости расхода трафика по полосам без аварийной остановки сбора.

---

## 5. Проверка состояния за 2 минуты (read-only)

Выполнять на хосте без модификации файлов и без тяжёлых сканов Trino:

```bash
# 1. Контейнеры контура и заполнение tmpfs (/tmp) во FlareSolverr
docker ps --filter "name=whoscored" --format "table {{.Names}}\t{{.Status}}"
docker exec whoscored_flaresolverr df -h /tmp

# 2. Принятый SHA релиза, висящая доставка и выключатель автодоставки
head -n 5 /root/watchdog/state/whoscored-accepted /root/watchdog/state/whoscored-accepted-prev \
  /root/watchdog/state/whoscored-inflight /root/watchdog/state/whoscored-auto-deliver.off 2>/dev/null || true

# 3. Ошибки импорта, паузы и последние прогоны в собственной метабазе контура
docker exec whoscored-airflow-metadb psql -U airflow -d airflow -c \
  "SELECT dag_id, is_paused, has_import_errors, last_parsed_time FROM dag;
   SELECT count(*) AS import_errors FROM import_error;
   SELECT dag_id, run_id, state, start_date, end_date
   FROM dag_run WHERE dag_id IN ('dag_ingest_whoscored','dag_backfill_whoscored')
   ORDER BY start_date DESC NULLS LAST LIMIT 8;"

# 4. Суточный расход байт по полосам и свежий хвост журнала автодоставки
cat /root/whoscored-1017-runtime/logs/whoscored/request_ledger.day.json 2>/dev/null || true
tail -n 20 /root/whoscored-deliveries/auto_deliver.log 2>/dev/null || true
```

**Признаки здорового контура:**
- `whoscored-airflow-scheduler`, `whoscored-airflow-metadb` и `whoscored_flaresolverr` в статусе `Up (healthy)`, `/tmp` во FlareSolverr `< 50%`;
- `has_import_errors = f` у обоих DAG, `import_errors = 0`, `whoscored-accepted` совпадает с `prod_sha` из `/root/handoffs/whoscored-latest.md`;
- штатные прогоны `dag_ingest_whoscored` завершаются `success` (все 5 задач зелёные, `validate_bronze_freshness` `3/3`);
- в `request_ledger.day.json` фиксируются байты за текущие сутки UTC.

---

## 6. Известные пропуски и особенности данных

- **Реестр исторических пропусков топ-5 (`#895`, обновлён для V2):** [whoscored-events-backfill-known-missing.md](../decisions/whoscored-events-backfill-known-missing.md). Среди сыгранных матчей (`status = 6`) 50 сезонов топ-5 `1617–2425` покрытие составляет **17 901 / 17 927 (`99,85%`)** — в **26** реальных матчах WhoScored не отдаёт `matchCentreData`; ещё **23** записи исторического списка `WHOSCORED_KNOWN_MISSING_GAME_IDS` (`49` ID в [dags/utils/e3_dq.py](../../dags/utils/e3_dq.py)) приходятся на несыгранные матчи отменённого COVID-тура Ligue 1 `1920` (`21`) и два прерванных матча Ligue 1 `1617` (`2`).
- **Часовой пояс времени матча:** в `whoscored_schedule` и `whoscored_matches` поле `start_time` хранит локальное строковое время источника (`Europe/London`), тогда как каноническая UTC-метка начала матча (`TIMESTAMP(6)`) находится в `whoscored_schedule.date` (и `started_at_utc`).
- **Идентификаторы событий (`whoscored-parser-v9`):** V2-батчи сохраняют `source_event_id` и глобальный `opta_event_id` (`BIGINT`), а `team_event_id` и `related_team_event_id` являются локальными порядковыми номерами внутри команды (не глобальными FK). В неперекачанных строках `legacy-v1` (`_game_batch_id IS NULL`) поля `source_event_id` / `opta_event_id` / `satisfied_events_types` равны `NULL` до их замены в `#1488` / `#1482`.
- **Санкционированные ревизии источника:** точечные пересмотры уменьшившихся у самого WhoScored исторических записей задокументированы в коде с SHA-256 сырых блобов (`_APPROVED_MATCH_SOURCE_REVISION` `#1600`, `_APPROVED_SCOPE_SOURCE_REVISION` `#2473`).

---

## 7. История ревью

| Дата | Контур ревью / ссылка | Ключевые выводы и принятые решения |
| --- | --- | --- |
| **02.07.2026** | Первичный аудит полноты и трафика legacy-парсера (`#847`, `#849`, `#890`, `#895`) | Выявлены float-строки `player_id` в `soccerdata`-парсере и пропуски бэкфилла топ-5 (`#878`). Исправлен парсер `player_id` (`#890`), собран базовый корпус `17 901` матчей топ-5 и оформлен реестр санкционированных пропусков (`49` ID: `23` несыгранных + `26` без `matchCentreData`). Остаточные вопросы трафика legacy-парсера поглощены переходом на V2. |
| **28.07.2026** | Архитектурный гриль V2 (`GRILL-ME 28.07`, `#937`, `#954`, `#1017`) | Введены иммутабельный S3 raw-store, коммит через манифесты (`ws2-*` / `wss2-*` / `wsp2-*`) и представления `*_current`, поднят изолированный runtime `/root/whoscored-1017-runtime`. Находка 6 и громоздкая платная церемония допуска `#954` признаны избыточными и отменены на гриле `24.09`. |
| **24.09.2026** | Гриль владельца и независимое ревью 5 углов / 54 находки (`#1457`) | Устранён 46-дневный простой из-за устаревших прокси `407` (`#1471`), введена часовая автодоставка (`#1473`), отменены платный шлюз и церемония `#954` (`#1487`). Сбор разделён на актуалку 2×/сутки (`#1474`–`#1476`) и непрерывную журнальную историю в `1..4` воркера (`#1480`, `#1481`); стадии переведены на недельный `xg-only-v1` без пустой таблицы судей (`#1478`); парсер обновлён до `v9` с шапкой матча, заменами, `event_type_dictionary` и `player_characteristics` (`#1483`); введён посуточный учёт байт `request_ledger.day.json` без искусственного потолка (`#1479`). |
| **16–19.11.2026** | Совместное ревью эпика `#1457` с Astra 6.2 | Введены выделенная учётка `src_whoscored` и локальный бюджет `TrinoBudget` (`≤ 1 440` коммитов и сканов в сутки, `#2128`), `bulk_arrow=True` для каталога и скоуп-таблиц (`#2473`), обработка ISP/FlareSolverr-заглушек, а также разделено владение документацией (`#1493` — списание `whoscored-production.md` и выпуск `whoscored-bronze.md`) и финальной зачисткой общего стека (`#1489`, PR-C). |
