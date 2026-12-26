# Слой единой идентификации `iceberg.identity.*` — спецификация P0 (`#2884`)

> Эпик: `#2883` · Задача: `#2884` · Дата: `26.12.2026`
> Политика: `2026-12-26.1` · Алгоритм-скелет: `identity-p0-skeleton-0.1.0`
> Статус: офлайн-контракты, ходячий скелет и DuckDB-прототип; бой, `silver.xref_*` и `gold.*` не затронуты.

## 1. Инвентаризация ключей и контракт колонок Серебра

Полный машиночитаемый реестр лежит в [`configs/identity/source_key_inventory.yaml`](../../../configs/identity/source_key_inventory.yaml):

- **444** описания внешних ключей по всем 7 ядрам нового Серебра Charter §8:
  `sofascore` (95), `fotmob` (109), `fbref` (84), `whoscored` (68), `transfermarkt` (41), `espn` (31), `clubelo` (16).
- **Единый составной ключ:** `(source_system, source_id_type, source_scope, source_id)`.
- **Контракт читаемых колонок (`silver_column_contract`):** **40 таблиц / 480 колонок** — защищён автотестом
  [`tests/unit/identity/test_identity_silver_column_contract.py`](../../../tests/unit/identity/test_identity_silver_column_contract.py)
  против всех 7 файлов `configs/medallion/*_silver/core_schema.yaml`.
- **Явно разделённые несовместимые пространства имён:**
  - `fotmob.opta_id ≠ whoscored.player_id` (подтверждено в живом Trino: например, Melih Kabasakal — WhoScored `313474` vs FotMob `718867` / `opta_id=222098`).
  - `clubelo.club_key` (`~CC:Name`, провизорный) ≠ `clubelo.slug`.
  - `fbref.player_key` (fallback slug при отсутствии `player_id`) ≠ `fbref.player_id`.
  - `fotmob.local_player_key` (ключ внутри матча) ≠ `fotmob.player_id`.
  - Собственные числовые пространства `sofascore.player_id`, `fotmob.player_id`, `transfermarkt.player_id` никогда не соединяются напрямую.

## 2. DDL, непрозрачные ID и политика склейки

- **DDL (14 таблиц + 1 view):** [`configs/identity/ddl/iceberg_identity.sql`](../../../configs/identity/ddl/iceberg_identity.sql).
  Таблицы: `entity`, `source_ref_assertion`, `redirect`, `decision_log`, `manual_override`,
  `candidate_pair`, `evidence`, `review_item`, `change_feed`, `identity_manifest`,
  `canonical_match`, `club_team`, `season_phase`, `ref_reep_bridge`.
  Активная проекция: view `source_ref_current` (1 внешний ключ → 1 живой `entity_id` после редиректов).
- **Формат ID:** нижний регистр ULID с префиксом типа:
  `cmp_`, `clb_`, `tem_`, `sea_`, `phs_`, `mch_`, `plr_`, `ref_`, `mgr_`, `ven_` + 26 символов Crockford Base32.
  Не выводятся из имени, DOB, `min(source_id)` или внешних реестров; никогда не переиспользуются.
- **Уровни уверенности (`configs/identity/policy.yaml`):**
  - `A` — проверенный жёсткий ключ / ручной `manual_override` (публикуется).
  - `B` — однозначная привязка по составу/заявке или точная DOB + имя + страна без конфликта (публикуется).
  - `C` — вероятностный хвост (публикуется с флагом; скрыт от строгих потребителей по умолчанию).
  - `D` — серая зона/конфликт: только `review_item`; остаётся отдельной сущностью и **ничего не блокирует**.
- **Точные числовые пороги (без диапазонов):**

| Параметр | Значение |
| --- | ---: |
| `min_candidate_margin` | `0.15` |
| `tier_b_min_probability` | `0.995` |
| `tier_c_min_probability` | `0.95` |
| `tier_d_min_probability` | `0.50` |
| `match_date_window_days` | `1` |
| `clubelo_min_match_signatures` | `3` |
| `team_confirmation_min_match_signatures` | `3` |
| `circuit_breaker_max_existing_merge_share` | `0.005` |
| `input_completeness_max_row_drop_share` | `0.05` |
| `small_stratum_min_auto_links` | `600` |
| `review_queue_daily_alert_limit` | `250` |
| `weekly_id_stability_target` | `0.9999` |

- **Жёсткие вето:** `cannot_link_same_match`, `gender_age_group_isolation`, `confirmed_dob_conflict`
  (**`fbref.birth_year` явно исключён** — только мягкий признак; даты-заглушки `*-01-01` игнорируются),
  `clubelo_provisional_quarantine` (`~CC:Name` без удаления префикса и без матчинга по имени).
- **Дубли внутри источника:** авто-слияние двух разных `source_id` из одного `(source_system, source_id_type, source_scope)` запрещено и уходит в `review_item` (`same_source_duplicate_id`). Сосуществование возможно только через явный `manual_override` (`link`) или подтверждённый редирект источника с ручным одобрением. Пропавший `source_id` помечается `status='stale'` — сущность и история не удаляются.

## 3. Ходячий скелет стабильности ID и ручные решения

- **Аллокатор + журнал + редиректы + replay:** [`identity/ids.py`](../../../identity/ids.py), [`identity/store.py`](../../../identity/store.py).
  Повторный прогон против сохранённого состояния при неизменных входах даёт строго `0` изменений (`created=0, reactivated=0, staled=0`).
  Слияния схлопывают цепочки `redirect` (`X -> A`, `A -> B` ⇒ `X -> B`).
- **Детерминированный порядок при равенстве:** `(source_system, source_id_type, source_scope, source_id)`.
- **Входной срез и защита полноты:** [`identity/snapshot.py`](../../../identity/snapshot.py) фиксирует `(table_name, snapshot_id, row_count, key_hash, parquet_path)` в `identity_manifest`, останавливается при усыхании таблицы > `5%` (`InputCompletenessError`) и отказывается читать источник во время его пересборки (`SilverRebuildInProgressError`).
- **Ручные решения как сырьё:** `manual_override` и `review_item` хранятся append-only с атомарным JSONL-бэкапом/восстановлением (`export_human_decisions` / `restore_human_decisions`).

## 4. Справочники

- [`configs/identity/dictionaries/countries.yaml`](../../../configs/identity/dictionaries/countries.yaml) — 151 страна (ISO2/ISO3/FIFA, отдельные ассоциации Великобритании `ENG`/`SCO`/`WAL`/`NIR`), синхронизировано с `configs/medallion/country_codes.yaml`.
- [`configs/identity/dictionaries/competition_tiers.yaml`](../../../configs/identity/dictionaries/competition_tiers.yaml) — уровни турниров, пол, возрастные группы, 4 страты + теги краевых случаев.
- [`configs/identity/dictionaries/season_semantics.yaml`](../../../configs/identity/dictionaries/season_semantics.yaml) — `2023/24` vs `2024`, split-сезоны FotMob (`Apertura`/`Clausura`), ESPN `season_year`/`is_duplicate_edition`.
- [`configs/identity/dictionaries/transliteration.yaml`](../../../configs/identity/dictionaries/transliteration.yaml) — NFKD, спецбуквы (`ß`, `ø`, `ł`, `đ`, `æ`, `œ`, `ı`, `ğ`, `ş`, `ç`), кириллица, греческий, суффиксы имён и клубные префиксы.

## 5. Внешние улики и проверка лицензий

### Reep v1 (`2026-12-18.1`, CC0 1.0) — лёгкий проход по чеклисту нового источника
1. **Транспорт и runbook:** публичные Parquet-файлы релиза (`bridges`, `entities`, `redirects`, `provider_aliases`) скачиваются только в отдельный raw-каталог; DAG/боевые контейнеры не меняются.
2. **Надёжность raw/state:** [`identity/reep.py`](../../../identity/reep.py) использует `safe_join_under` и `atomic_write_json`; `raw_manifest.json` фиксирует `release_id`, `license: CC0-1.0`, размер и SHA-256 каждого файла.
3. **Replay-контракт:** `replay_reep_raw_to_bridge` сверяет SHA-256 до загрузки и наполняет `ref_reep_bridge` с `(provider, namespace, external_id, reep_id, raw_sha256)`. Ни один `reep_id` не попадает в `entity.entity_id`.
4. **Offline CI-тест:** детерминированная реальная выборка в `tests/fixtures/identity/reep_sample/`.
5. **Canary/prod:** не применимо в P0 (только офлайн).

### `FPL-ID-Map` (`ChrisMusson/FPL-ID-Map`) — вердикт по лицензии
- Проверено через GitHub API `26.12.2026`: `license: null`, в корне репозитория отсутствует `LICENSE`, в `README.md` текста лицензии нет.
- **Решение:** используется **строго как локальный бенчмарк** (в `.local/tasks/...`, не коммитится в Git и не публикуется в озеро/S3). Покрывает `FPL/Opta/FBref/TM/Understat/WhoScored` — для SofaScore/ESPN/ClubElo не является экзаменом. Расхождения разбираются вручную.

### Wikidata
- Вынесено за рамки эпика (после P4b).

## 6. Spike Iceberg ↔ DuckDB и бюджет ресурсов

- **Рекомендованный путь чтения:** **`PyIceberg scan → PyArrow → DuckDB`**.
  В Airflow уже установлен `pyiceberg 0.11.1`, путь использует ту же конфигурацию Lakekeeper/SeaweedFS, что и `scrapers/base/pyiceberg_writer.py`, и не требует доустановки расширения DuckDB `iceberg` (которое не предустановлено в офлайн-окружении).
- **Бюджет DuckDB:** `memory_limit = '4GB'`, `threads = 4`, `preserve_insertion_order = false`, явный spill-каталог (`.local/tasks/2884-identity-p0/spill` в разработке, `/var/lib/dpf/identity/spill` в P4b). На сервере свободно ~23 из 62 ГБ RAM при живых контейнерах.
- **CI-зависимости (`requirements-ci.txt`, высокий риск):** добавлены только `scipy==1.18.1`, `splink==5.0.0`, `python-ulid==4.2.0` (0 лишних транзитивных пакетов; `duckdb==1.5.4` уже был). Образ Airflow в P0 не трогается (это P4b).
