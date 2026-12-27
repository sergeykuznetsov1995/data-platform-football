# Отчёт P4b — офлайн-часть ежедневного инкрементального конвейера `iceberg.identity.*` (`#2888`, эпик `#2883`)

> Статус: **готово офлайн (PR без merge до отдельного разрешения владельца)**.
> Базовый коммит: `537326176`.
> Живой сервер, образ Airflow, расписание, `dags/**`, `scrapers/base/**`, `configs/identity/ddl/iceberg_identity.sql`, `silver.xref_*` и `gold.*` **не изменялись**.

## 1. Архитектура офлайн-слоя

| Компонент | Файл | Назначение |
| --- | --- | --- |
| Жизненный цикл и предохранитель | [`identity/lifecycle.py`](../../../identity/lifecycle.py) | `merge_keep_older` (сохраняет старший `entity_id`, схлопывает цепочки `redirect`, пишет `redirect_collapse` в `change_feed`, наследует persisted `gender`/`age_group`), `split_entity` / `split_off_keys` (новые ULID, монотонный перенос утверждений, `split` в `change_feed`, транзакционно), `apply_manual_override` / `enforce_manual_overrides` (`link` / `unlink` / `force_split` / `promote_provisional`, проверка статуса `active`/`provisional` до записи аудита), `evaluate_run_circuit_breaker` |
| PyIceberg-writer | [`identity/writer.py`](../../../identity/writer.py) | Переиспользует `scrapers/base/pyiceberg_writer.py` (без его правок): 7 append-only таблиц, 3 `upsert_scope` (`entity`, `redirect`, `review_item`), 1 потоковая `immutable_partition` (`ref_reep_bridge`, батчи по `250 000` строк с проверкой точного совпадения счётчиков по каждому `release_id`), 3 `keyed_state` (`canonical_match`, `club_team`, `season_phase`). Защита от пустой/усыхающей записи во всех режимах (`CompletenessGuardError`). Единый `identity_manifest` публикуется последним (в Iceberg до вставки в DuckDB). `hydrate_store` восстанавливает DuckDB из Iceberg. |
| Бэкап ручных решений и CLI очереди | [`identity/review_cli.py`](../../../identity/review_cli.py) | Сырьевой append-only архив (`manual_override.jsonl`, `review_item.jsonl`, `decision_log_human.jsonl` + SHA-256 `human_backup_manifest.json`). При восстановлении манифест проверяется обязательно (`require_manifest=True`). CLI: `export-queue`, `import-decisions`, `override`, `backup-human`, `restore-human`. Повторный импорт CSV идемпотентен, уровень `D` остаётся отдельным и ничего не блокирует. |
| Мониторинг | [`identity/monitoring.py`](../../../identity/monitoring.py) | Метрики слияний/разделений/переопределений, роста очереди `review_item` (лимит `250` из `policy.yaml`), долей `stale`/неразрешённых ссылок по источникам, расхождения с последним релизом `ref_reep_bridge` (только `source_scope='global'`) и стабильности ID. |
| Trino view и проверочные витрины | [`configs/identity/ddl/trino_views.sql`](../../../configs/identity/ddl/trino_views.sql), [`identity/views.py`](../../../identity/views.py) | 14 лёгких read-only view `current_*` (с привязкой метки `identity_version` из `current_manifest`, фильтром `status IN ('active', 'provisional')` и `current_source_ref_strict` для уровней `A`/`B`) + 2 проверочные витрины `v_player_cross_source` и `v_match_cross_source`. Учтены реальные пространства `source_id_type` (`espn`: `athlete_id`/`event_id`, `whoscored`: `game_id`). Ноль ссылок на `silver.xref_*` и `gold.*`. |
| Инкрементальный конвейер | [`identity/pipeline.py`](../../../identity/pipeline.py) | `SingleWriterLock` (`fcntl.flock`), проверка окон обслуживания Iceberg (`02:45–05:00 UTC`, Вс `19:15–22:30 UTC`), проверка замка пересборки Серебра, staging DuckDB (бюджет `4GB` / `4` потока / `spill_dir`), защита полноты входа (`> 5%` падения строк → стоп до записи), пропавший `source_id → stale`, принудительное соблюдение `manual_override`, предохранитель, проверка инвариантов view, публикация через `IdentityIcebergWriter`, атомарная подмена состояния, бэкап ручных решений и отчёт мониторинга. |

> Примечание к Trino view: Trino 482 не поддерживает динамическую параметризацию `FOR VERSION AS OF` значением из другой таблицы внутри `CREATE VIEW`, поэтому `current_*` прикрепляют актуальную метку `identity_version` из `current_manifest` поверх живых таблиц `iceberg.identity.*`.

## 2. Контрольный срез после `27.12.2026 00:35 МСК` (read-only)

- **Время снятия:** `2026-12-27 00:36:19 МСК` (`2026-12-26T21:36:19Z`) — **после** планового времени переключения FotMob (`27.12.2026 00:35 МСК`).
- **Фактическое состояние `iceberg.ops.fotmob_reader_state`:** `active_slot = 'a'`, `revision = '1'`, `updated_at = '2026-12-20 22:07:56.147000'` (`slot_b_switched = false`: на момент среза переключение на слот `b` ещё не произошло).
- **Размеры входных таблиц (read-only Trino):**

| Таблица Серебра | Строк |
| --- | ---: |
| `fotmob_matches` | `65 438` |
| `sofascore_matches_2526_2627` | `117 416` |
| `whoscored_matches` | `1 243` |
| `espn_matches_2025_2026` | `37 547` |
| `fbref_matches_2526_2627` | `15 534` |
| `clubelo_club` | `2 131` |
| `transfermarkt_clubs` | `17 374` |

## 3. Сквозной офлайн-прогон на локальном Iceberg (`SqlCatalog`)

База состояния: копия P4a (`Reep OFF`, `53 079` сущностей, `133 541` активных ссылок, `4 085 247` строк `ref_reep_bridge`).

- **Pass 1 (первичная публикация всех 14 таблиц + `identity_manifest`):** `12,74 с`, **`11` новых снапшотов**, **`4 637 567` записанных строк**, пик RSS **`1 472,2 MB`** (в пределах бюджета `4 GB`).
- **Pass 2 (повторный прогон на тех же входах):** `10,64 с`, **`zero_diff = true`**, **`0` изменений в DuckDB**, **`0` новых снапшотов в Iceberg**, `manifest_published = false`.
- **Инварианты предохранителя и view:** `circuit_breaker.ok = true`, `decision_coverage = 1.0`, `evidence_coverage = 1.0`, `duplicate_source_refs = 0`, `non_live_in_current_entity = 0`, `non_live_in_source_ref = 0`, `strict_leaks = 0`, `duplicate_players_in_view = 0`, `duplicate_matches_in_view = 0`.
- **Проверочные витрины (по реальному P4a-срезу):**
  - `v_player_cross_source` (`20 227` игроков): `1 125` игроков во всех **6** источниках, `4 688` — в 5, `3 904` — в 4, `3 243` — в 3, `2 639` — в 2, `4 628` — в 1.
  - `v_match_cross_source` (`15 328` матчей): `524` матча в **4** источниках, `3 880` — в 3, `5 046` — в 2, `5 878` — в 1.
- **Очередь и Reep-сверка:** `open_total = 6 668` (`player=2 636`, `manager=1 802`, `referee=1 463`, `club_team=416`, `venue=286`, `competition=43`, `match=22`); `new_in_run = 0` (`growth_alert_triggered = false`). Сравнение с `ref_reep_bridge` (`2026-12-18.1`, `source_scope='global'`): `42 259` сравнимых пар, согласие `39 651`, расхождение `2 608` (`6,17%`).
- **Учебные проверки (drills):**
  - `rebuild_preserves_unlink = true` (после полной пересборки ручной `unlink` и закрытый `review_item` восстановлены из SHA-256 архива и повторно применены).
  - `input_shrink_guard_blocked = true` (падение входа на `50%` заблокировано до публикации).
  - `circuit_breaker_blocked = true` (слияние сверх порога `0,5%` заблокировано до публикации).

## 4. Независимое read-only ревью (3 раунда)

1. **Раунд 1 (`CHANGES_REQUIRED`):** выявлены и исправлены 4 `MAJOR` + 2 `MINOR`: реальные `source_id_type` для ESPN/WhoScored в проверочных витринах, проверка непустого Iceberg перед пропуском пустых таблиц, потоковая публикация `ref_reep_bridge` + `key_hash` в DuckDB, обязательная проверка SHA-256 манифеста бэкапа, ограничение Reep-сверки последним релизом и `source_scope='global'`, транзакционность `split_entity` / порядок записи `identity_manifest` / предварительная валидация `apply_manual_override`.
2. **Раунд 2 (`CHANGES_REQUIRED`):** выявлены и исправлены 2 дефекта: проверка точного совпадения счётчиков строк по каждой партиции `release_id` в `_publish_immutable_partition_streamed` (защита от усечённых повторов) и проверка статуса `active`/`provisional` до записи аудита в `apply_manual_override`.
3. **Раунд 3 (`PASS`, 0 замечаний):** подтверждены оба исправления и чистота запрещённых путей.

## 5. Что вынесено под отдельное разрешение владельца (прод-выкат)

1. Обновление образа Airflow (`scipy`, `splink`, `duckdb`, `python-ulid`) через штатную регенерацию lock.
2. Создание `iceberg.identity` в боевом Lakekeeper/SeaweedFS и выполнение DDL (14 таблиц + `trino_views.sql`).
3. Добавление сериализованного DAG (`max_active_runs=1` + отдельный pool) и включение расписания вне окон обслуживания.
4. Первичная боевая публикация и 3 зелёных плановых запуска подряд.
5. После завершения переключения FotMob на `slot='b'` — повторный контрольный прогон P1→P4b на обновлённом срезе Серебра.
