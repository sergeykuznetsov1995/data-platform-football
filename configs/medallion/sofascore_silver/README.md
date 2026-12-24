# SofaScore Silver — схема аналитического ядра

Спецификация нового слоя Silver SofaScore (задача `#2827`, шаг `C1` эпика `#2826`, решения владельца от `24.12.2026`: `1А + 2А`).
Основана на закрытом SofaScore Bronze (`#1346`: 21 таблица, ~78 млн строк, 62 сезона), [Silver Charter](../../../docs/decisions/silver-charter.md) §8 и [чеклисте перехода Bronze → Silver](../../../docs/operations/NEW-SOURCE-AND-SILVER-CHECKLIST.md).

| Файл | Назначение |
|---|---|
| `core_schema.yaml` | 18 таблиц ядра: `scope`, `partitioning`, `grain`, `natural_key`, источники, дедуп, колонки с типом/происхождением, `timing`-легенда, `lineage_columns`, `xref_contract` |
| `field_assignment.tsv` | Полная разметка всех 2 304 колонок 21 входной таблицы `iceberg.bronze.sofascore_*` → `column`, `raw_json`, `raw`, `lineage` или `excluded` (включая 415 колонок переводов `*_field_translations_*`) |

Читают: аудит Charter `scripts/audit_silver_charter.py` (§8, правила `R7`/`S1`/`S4`), структурный тест `tests/unit/configs/test_sofascore_silver_core_schema.py`, будущие SQL (`#2828`, `#2829`) и раннер `dags/utils/silver_core_runner.py` (`#2830`).

---

## 1. Состав ядра (18 таблиц)

1. **Группа A — 11 матчевых, календарных и heatmap таблиц (`#2828` / `C2`, `scope: context`, `partitioning: [bronze_season]`, полная разметка `timing`):**
   - `sofascore_schedule` — календарь всех статусов (вкл. `notstarted`, `game_id -> match_id`, восстановление 12,2 тыс. legacy `source_*`);
   - `sofascore_matches` — карточка события + дедуплицированные до 1 строки на `match_id` флаги захвата из `sofascore_match_capture_status` (`has_lineups`, `has_stats`, `has_shotmap`, `has_incidents`);
   - `sofascore_match_teams` — две стороны матча (`home`/`away`), тренер, домашний стадион и цвета;
   - `sofascore_match_lineups` — игрок в заявке на матч (без дублируемых JSON);
   - `sofascore_match_lineup_meta` — зерно `(bronze_season, match_id, team_side)` с `missing_players_json`, `support_staff_json`, `formation`;
   - `sofascore_match_player_stats` — ~95 числовых метрик игрока + per-season `COALESCE` +2 137 рейтингов из `sofascore_player_ratings`, сохраняет 12,6 тыс. legacy-сирот без `events`;
   - `sofascore_match_team_stats` — EAV-статистика по 5 периодам (`ALL/1ST/2ND/ET1/ET2`) и 55 ключам с `home_total`/`away_total`;
   - `sofascore_match_incidents` — хроника всех 8 типов инцидентов (`"from" -> incident_from`, без раздутых вложенных профилей);
   - `sofascore_match_shots` — удары с координатами и сырыми словарями;
   - `sofascore_match_venues` — исторический стадион на матч (`game_id -> match_id`, дедуп 71 дубля);
   - `sofascore_match_player_heatmaps` — тепловые карты всех 3 статусов (`ok/empty/not_found`) + `points_json`.
2. **Группа B — 7 непартиционированных таблиц сезонов, структуры и профилей (`#2829` / `C3`, `scope: context`, `partitioning: []`, `CREATE OR REPLACE` по сигналу):**
   - `sofascore_standings` — турнирная таблица (`"group" -> standing_group`, 648 legacy NULL `team_id` через `team_key`);
   - `sofascore_rounds` — структура туров (`round_id` сохраняется `VARCHAR` для `prefix:round`);
   - `sofascore_cup_trees` — сетки плей-офф (`"order" -> node_order`, `children_json/participants_json/events_json`);
   - `sofascore_season_teams` — команды-участницы сезона;
   - `sofascore_player_season_stats` — сезонная статистика игрока (`type='overall'`, восстановление 24,1 тыс. legacy `source_*`, `COALESCE` 7 колонок `*_legacy_bigint`);
   - `sofascore_player_profiles` — сезонные срезы профиля игрока (`решение 2А`, сохраняет историю стоимости/клуба/травм по `(league, bronze_season, player_id)`);
   - `sofascore_referee_profiles` — сезонные срезы профиля судьи (`решение 2А`, разделяет `requested_referee_id` и фактический `referee_id`).

**Исключены из ядра:** `sofascore_rejected_rows` (карантин), `sofascore_player_universe` (планировщик сбора), `ops.sofascore_capture_manifest` (техжурнал), отдельная `sofascore_match_capture_status` (свёрнута в `sofascore_matches`), отдельная `sofascore_player_ratings` (дубль эндпоинта `lineups`), а также 415 колонок переводов `*_field_translations_*`.

---

## 2. Контекст Charter §8, идентичность и защита от ловушек Бронзы

- **`context_columns: [source_tournament_id, source_season_id]` (`VARCHAR`)**, дополнительно в каждой таблице присутствуют `league` (`SS-<tid>` или legacy-метка), `bronze_season` (verbatim ключ `season` в Bronze) и `season_slug` (4-символьный слаг), а также `context_origin` (`source | recovered | legacy_label`).
- **Восстановление legacy `source_*`:** для 12,2 тыс. строк `sofascore_schedule` (через `TRY_CAST` из `tournament_unique_tournament_id`/`season_id`) и 24,1 тыс. строк `sofascore_player_season_stats` (из `unique_tournament_id`/`sofascore_season_id`); в таблицах с Top-5 legacy-сиротами (`2013–2022`) `source_tournament_id` восстанавливается из `SS-<tid>`/`tournaments.json`, а невосстановимый `source_season_id` остаётся `NULL` без отбрасывания строк.
- **Физическое партиционирование `[bronze_season]`:** 11 таблиц Группы A используют до 62 крупных сезонных партиций. Все `.sql.j2` вставляют `{{ partition_scope }}` в каждый Bronze CTE **до** `ROW_NUMBER()`/`JOIN` для прямого Iceberg partition pruning.
- **Зарезервированные слова и fallback `match_stats`:** в SQL обязательно экранируются `"key"`, `"from"`, `"group"`, `"order"`; ключ в `sofascore_match_team_stats` строится через полную цепочку:
  `COALESCE(NULLIF(TRIM(statistic_key), ''), NULLIF(TRIM(stat_key), ''), NULLIF(TRIM("key"), ''), NULLIF(TRIM(statistics_type), ''), NULLIF(TRIM(stat_name), ''), NULLIF(TRIM(name), ''))`.
- **Lineage и legacy-партиции:** общие `lineage_columns` включают `_bronze_batch_id`, `_bronze_ingested_at`, `_raw_content_hash`, `_raw_blob_key` (на старых партициях Бронзы без `raw_*` допускается `NULL`). В `sofascore_player_heatmaps` таймзонный `_ingested_at` приводится через `CAST(AT_TIMEZONE(_ingested_at, 'UTC') AS TIMESTAMP(6))`.

---

## 3. Конформинг `TRY_CAST`, ML anti-leakage и `xref_contract`

- **Чистый `TRY_CAST` + `*_raw`:** приведение строк в числа/даты выполняется через `TRY_CAST` с сохранением сырого двойника (`player_id_raw`, `team_id_raw`, `jersey_number_raw`, `date_of_birth_raw`, `referee_id_raw`) без отдельной колонки `_conform_issues_json`. Аномальные даты старта (`<1990` / `>2029`) помечаются флагом `kickoff_time_plausible = false`.
- **Разметка `timing`:** все колонки и `raw_json` Группы A (11 таблиц) размечены тегом `identity | pre_match | post_match | metadata`, где `identity` строго совпадает с `natural_key`.
- **`xref_contract`:** фиксирует будущую стыковку `silver.xref_{match,team,player,manager,referee}` и отложенных витрин Gold (замороженных по `#2676` и не изменяемых в рамках этого эпика).
