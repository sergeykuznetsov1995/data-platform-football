# FBref Silver — схема аналитического ядра

Спецификация нового Silver-слоя FBref (задача `#2713`, критерий `C1`, эпик `#2712`).
Основана на фактическом принятом Bronze после закрытия `#1278` / `#1330` / `#1958` (`18.12.2026`), [Silver Charter](../../../docs/decisions/silver-charter.md) §8 и [чеклисте перехода Bronze → Silver](../../../docs/operations/NEW-SOURCE-AND-SILVER-CHECKLIST.md).

| Файл | Назначение |
|---|---|
| `core_schema.yaml` | 19 таблиц ядра: scope, partitioning, grain, natural key, источники, дедуп, колонки с типом и происхождением, `timing`-легенда, `xref_contract` |
| `field_assignment.tsv` | Все 546 колонок 22 входных таблиц `iceberg.bronze.fbref_*` → `column`, `lineage` или `excluded` (с обязательной причиной) |

Читают: аудит Charter `scripts/audit_silver_charter.py` (§8, правила `R7`/`S1`/`S4`) и структурный тест `tests/unit/configs/test_fbref_silver_core_schema.py`.

---

## 1. Состав ядра (19 таблиц)

1. **Справочник контекста (1, `#2715` / `C3`, `scope: global`, `context_as_key: true`, `partitioning: []`):**
   - `fbref_competition_seasons` — разрешённые пары `(source_competition_id, source_season_id)` последнего поколения `fbref_target_scope` (`eligible_male = true`), с `season` (slug), `is_youth_by_name` и legacy-метками.
2. **Матчевое ядро и расписание (7, `#2714` / `C2`, `scope: context`, `partitioning: [season]`, `timing` на всех колонках):**
   - `fbref_matches`, `fbref_match_teams`, `fbref_match_lineups`, `fbref_match_player_stats`, `fbref_match_keeper_stats`, `fbref_match_events`, `fbref_schedule`.
3. **Таблицы `#1330` (2, `#2715` / `C3`, `partitioning: []`):**
   - `fbref_standings` (`scope: context`) — из типизированной `bronze.fbref_standings` (`fbref_table_cells` не сканируется);
   - `fbref_squad_rosters` (`scope: global`) — бизнес-зерно из `bronze.fbref_squad_roster` (включая `stats_standard_combined` для подтверждённых `eligible_male` клубов).
4. **Сезонная статистика (9, `#2715` / `C3`, `scope: context`, `partitioning: []`):**
   - `fbref_player_season_{stats,shooting,misc,playing_time}`, `fbref_keeper_season_stats`, `fbref_team_season_{stats,shooting,misc,playing_time}`.

Исключены из ядра: `fbref_table_cells`, `fbref_table_inventory`, `fbref_page_manifest`, `fbref_shot_events` (`restricted` 100%), 6 непубликуемых маршрутов (`passing`, `passing_types`, `gca`, `defense`, `possession`, `keepersadv`), legacy-строки 2016–2024 без source ID.

---

## 2. Контекст Charter §8, поколение и скоуп-фильтр

- **Только source-поколение:** непустые `source_competition_id` и `source_season_id` (в `fbref_squad_rosters` допускается `source_competition_id IS NULL` для `stats_standard_combined`).
- **`context_columns: [source_competition_id, source_season_id]`** (`VARCHAR`), дополнительно в каждой таблице присутствует **`season`** (`VARCHAR` slug: `'YYYY-YYYY'` → `'YYZZ'`, `'YYYY'` → `'YYYY'`, например `'2025-2026'` → `'2526'`, `'2025'` → `'2025'`) и `league` для стыковки с Gold/xref.
- **Выделенный раннер `dags/utils/fbref_silver_tasks.py` (`src_fbref`):** запечатанный `dags/utils/silver_tasks.py` (пломба WhoScored) не меняется; явный `control_run_id` / `eligible_male` в SQL позволяет безопасно обработать `stats_standard_combined` в `fbref_squad_rosters` без потери 2,4k строк.

---

## 3. Гибридная пересборка (без A/B-слотов) и защита от ловушек Bronze

- **7 матчевых таблиц и `fbref_schedule` (`partitioning: [season]`):** крупное партиционирование по slug-сезону (~15–20 партиций). Пересобираются только изменившиеся `season`-партиции по watermark Bronze + SHA-256 SQL (`ops.fbref_silver_build_state`) через stage + `completeness guard >= 95%` + `DELETE/INSERT`.
- **Коллизия `bronze.season` BIGINT при pushdown:** в Bronze `season = 2025` содержит одновременно `'2025-2026'` (`'2526'`) и `'2025'` (`'2025'`). SQL для dirty-партиции обязан фильтровать **и** по `bronze.season` (для Iceberg pruning), **и** по точному выведенному `season_slug`.
- **12 непартиционированных таблиц (`partitioning: []`):** атомарный `CREATE OR REPLACE TABLE` выполняется только при изменении watermark Bronze или SHA-256 SQL.
- **Защита от раздутия `#2097`:** в `fbref_schedule` и 9 сезонных таблицах перед дедупом по `natural_key` выбирается **последняя `_batch_id` на `(source_competition_id, source_season_id)`** по `MAX(_ingested_at)`. В `fbref_match_events` — последняя `_batch_id` на `match_id`.
- **Конформинг и ML anti-leakage:** чистый `TRY_CAST` без `_conform_issues_json`, с сохранением `*_raw` двойников (`score_raw`, `minute_raw`, `age_raw`, `nation_raw`, `attendance_raw`, `wk_raw`, `shirt_number_raw`); на 7 матчевых таблицах и `fbref_schedule` каждая колонка размечена `timing ∈ {identity, pre_match, post_match, metadata}`.
- **`xref_contract`:** фиксирует колонки стыковки для будущей миграции `xref_*` и `gold.*` (вне текущего эпика).
