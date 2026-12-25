# WhoScored Silver — схема аналитического ядра

Спецификация нового слоя Silver WhoScored (задача `#2854`, шаг `C1` эпика `#2853`, решения владельца от `25.12.2026`).
Основана на новом поколении WhoScored Bronze (`ws2`/`wsp2`/`wss2`/`wsc2`/`wspr2`), [Silver Charter](../../../docs/decisions/silver-charter.md) §8 и [чеклисте перехода Bronze → Silver](../../../docs/operations/NEW-SOURCE-AND-SILVER-CHECKLIST.md).

| Файл | Назначение |
|---|---|
| `core_schema.yaml` | 22 таблицы ядра: `scope`, `partitioning`, `grain`, `natural_key`, источники, дедуп, колонки с типом/происхождением, `timing`-легенда, `as_of_capture`, `lineage_columns`, `xref_contract` |
| `field_assignment.tsv` | Полная разметка всех **609 входных колонок** 22 serving-таблиц/вью Волны 1 `iceberg.bronze.whoscored_*` → `column`, `raw_json`, `raw`, `lineage` или `excluded` |

Читают: аудит Charter `scripts/audit_silver_charter.py` (§8, правила `R7`/`S1`/`S4`), структурный тест `tests/unit/configs/test_whoscored_silver_core_schema.py`, будущие SQL (`C2`, `C3`) и раннер `dags/utils/whoscored_silver_tasks.py` (`C4`).

---

## 1. Состав ядра Волны 1 (22 таблицы)

1. **Группа A — 12 партиционированных матчевых, календарных и прематч-таблиц (`C2`, `scope: context`, `partitioning: [league, season]`, полная разметка `timing`):**
   - `whoscored_schedule` — полный календарь всех 270 лиг (включая будущие `status=1`), носитель числовых `region_id`, `tournament_id`, `source_season_id`, `stage_id` и флага `is_detailed_league`;
   - `whoscored_matches` — карточка сыгранного матча `ws2` + `region_id`/`tournament_id`/`source_season_id`/`stage_id` из `schedule` и флаги секций из манифеста (`is_opta`, `is_final`, `has_*`); сохраняются 28 `ws2`-матчей `v8` (`match_status IS NULL`, `status_code=6`); `source_raw_json` (100% NULL) исключён;
   - `whoscored_match_formations` — тактические расстановки по отрезкам; массивы остаются в `player_ids_json`, `formation_slots_json`, `formation_positions_json`, `jersey_numbers_json`;
   - `whoscored_match_lineups` — составы и рейтинги игроков (`shirt_no`, `minutes_played`, `age`, минуты замен приводятся `DOUBLE → BIGINT` с `*_raw` двойниками);
   - `whoscored_match_substitutions` — замены матча;
   - `whoscored_match_events` — сырые события Opta без свёртки SPADL и без `source_raw_json` (`team_event_id` nullable для исторических `OffsideGiven` по PR `#2814`; сохраняются `qualifiers_json`, `satisfied_events_types_json`);
   - `whoscored_player_match_stats` — поминутная статистика игроков в длинном формате (`metric = category`, дублирующая колонка `stat` и `value_json` исключены; итоги матча — в Gold);
   - `whoscored_team_match_stats` — поминутная статистика команд в длинном формате (подтверждено в живом Trino: для `minutesWithStats` `minute` восстанавливается из `stat`, для `shotZones` ключ `metric` включает `subcategory` и `stat`);
   - `whoscored_match_incidents` — сводные инциденты (поля `incident_type`, `incident_subtype`, `incident_period`, `incident_field` извлекаются из `source_raw_json` через `TRY(json_parse(...))`, плюс `*_code` `BIGINT`; `team_id` nullable);
   - `whoscored_missing_players` — травмированные/дисквалифицированные **только `wsp2`** без фильтров `Out`/`International duty` (`team_id` отсутствует в Bronze);
   - `whoscored_preview_lineups` — предматчевые ожидаемые составы **только `wsp2`**;
   - `whoscored_preview_sections` — текстовые секции превью **только `wsp2`** (`source` и `heading` нормализуются для 0 NULL в ключе — в живом Trino 18 983 / 44 175 строк имеют `heading IS NULL`).

   *(Таблицы 10–12 партиционируются независимо от `whoscored_matches`, чтобы не терять будущие матчи.)*

2. **Группа B — 10 непартиционированных таблиц (`C3`, `partitioning: []`, `CREATE OR REPLACE` по сигналу):**
   - **Справочники (4, `scope: global`):** `whoscored_competitions`, `whoscored_seasons` (`start`/`end` → `season_start_date`/`season_end_date`), `whoscored_stages`, `whoscored_event_type_dictionary`.
   - **Профили (2, `scope: global`):** `whoscored_player_profiles` (`current_team_id`, `current_team_name`, `shirt_number`, `age` помечены `as_of_capture: true` с обязательной меткой `profile_captured_at` — запрещено склеивать к прошлым матчам в ML; живой `VIEW iceberg.silver.whoscored_player_profile_current` для `xref_player_resolver.py` и DQ **не трогаем**), `whoscored_player_characteristics` (`category`, `characteristic_level`, `level_class` помечены `as_of_capture: true` с обязательной меткой `profile_captured_at` — запрещено склеивать к прошлым матчам в ML без as-of витрины в Gold).
   - **Компактные таблицы лиг (4, `scope: context`):** `whoscored_stage_standings`, `whoscored_stage_forms`, `whoscored_stage_streaks`, `whoscored_stage_performance` — ключ `(league, season, stage_id, table_index, block_index, row_index)`, обязательная колонка `snapshot_captured_at` и запрет для прематч-ML без as-of витрины в Gold.

**Волна 2 (отложено до компакции и чистки delete-файлов в Bronze):** `whoscored_player_stage_stats`, `whoscored_team_stage_stats`, `whoscored_player_stage_participations`.

**Исключены из ядра:** `whoscored_match_bets`, `whoscored_referee_stage_stats` (`0` строк), `whoscored_season_stages`, архивные `*_legacy_*` / `*_v2_failed_*` и техманифесты.

---

## 2. Контекст Charter §8, v2-only и защита от ловушек Бронзы

- **Только новое поколение данных:** любые legacy-строки (`_game_batch_id IS NULL`, `_preview_batch_id IS NULL`, `_scope_batch_id IS NULL`, `_catalog_batch_id IS NULL`, `_profile_batch_id IS NULL`) в Silver не попадают.
- **`context_columns: [league, season]` (`VARCHAR`):** `season` уже канонический слаг (`2526`/`2026`), а `league` стабилен (6 канонических меток + `WS-<region>-<tournament>`).
- **Чистый `TRY_CAST` + `*_raw` без `_conform_issues_json`:** единый стандарт ESPN/FBref/SofaScore, экономия памяти и диска на сотнях миллионов строк.
- **Зарезервированные слова Trino:** переименованы или экранируются в SQL (`start` → `season_start_date`, `end` → `season_end_date`, `rank` → `stage_rank`, `filter` → `stat_filter`, `position` → `player_position`, `type` → `event_type`, `text` → `section_text`, `level` → `characteristic_level`, `name` → `player_name`, `field` → `incident_field`, `second` → `event_second`, `minute` → `event_minute`/`incident_minute`, `period` → `period_name`/`incident_period`, `status` → `match_status`/`match_status_code`/`availability_status`, а в ключах `"action"`, `"source"`, `"name"`, `"position"`, `"minute"` экранируются).
- **Lineage:** общие колонки `_bronze_batch_id`, `_bronze_ingested_at`, `_bronze_payload_sha256`, `_bronze_parser_version` (NULL fallback на 3 таблицах каталога `competitions`, `seasons`, `stages`).

---

## 3. Анти-утечки ML и `xref_contract`

- **Разметка `timing`:** все колонки и `raw_json` Группы A (12 таблиц) размечены тегом `identity | pre_match | post_match | metadata`, где `identity` строго совпадает с `natural_key`.
- **`as_of_capture` и снимки:** поля `current_team_*`/`shirt_number`/`age` в `whoscored_player_profiles` и все 4 таблицы `whoscored_stage_*` отражают снимок на дату сбора (`profile_captured_at` / `snapshot_captured_at`) и не могут использоваться как прематч-признаки прошлых матчей без as-of витрины в Gold.
- **`xref_contract`:** фиксирует будущую стыковку `silver.xref_{match,team,player,manager,referee}` и отложенных витрин Gold (замороженных по `#2676` и не изменяемых в рамках C1).
