# ESPN Silver — схема аналитического ядра

Спецификация нового слоя Silver ESPN (задача `#2703`, шаг C1 эпика `#2702`, решения владельца от `18.12.2026`).

| файл | что |
|---|---|
| `core_schema.yaml` | 7 context-таблиц ядра: ключи, партиции, источники, ограждение, дедуп, колонки с типом/происхождением/`timing`, `raw_json`, `lineage_columns` и `xref_contract` |
| `field_assignment.tsv` | все 206 колонок 5 нативных Bronze-таблиц → `column` (166), `raw` (5), `lineage` (25) или `excluded` (10, только `_source` и `raw_sha256` с причиной) |

Кто читает: аудит Charter `scripts/audit_silver_charter.py` (§8, правила R7/S1/S4), тест структуры `tests/unit/configs/test_espn_silver_core_schema.py`, будущие SQL-шаблоны `dags/sql/silver/espn_*.sql` (`#2704`, `#2705`) и инкрементальный оркестратор `dags/utils/espn_silver_tasks.py` (`#2706`). Старые soccerdata-витрины `espn_lineup` и `espn_matchsheet` полностью выведены в `#2708` — легаси-исключений в Charter по ESPN нет.

## Источник и границы

- Единственный источник данных — 5 нативных таблиц Bronze изолированного контура `espn-live` (`scrapers/espn/bronze_schema.py`, `scrapers/espn/deep_schema.py`): `iceberg.bronze.espn_match`, `espn_team_stats`, `espn_match_lineup`, `espn_match_events`, `espn_plays`.
- Замороженные легаси-таблицы `soccerdata` (`bronze.espn_schedule`, `espn_lineup`, `espn_matchsheet`) и августовские `*_generation_v2` в новый Silver **не входят**.
- Служебные операционные журналы `iceberg.ops.espn_*` в Silver не проецируются.
- `from` в схеме: `<bronze_table>.<column>` | `<bronze_table>.<json_column>:<JSONPath>` | `derived: <правило>`.

## Выбор §8: контекст источника и `season_slug`

Все 7 таблиц имеют `scope: context` и партиционированы по `context_columns: [competition_slug, season_year]` (`VARCHAR`, `INTEGER`) — **1-в-1 с партиционированием Bronze**:

1. Это позволяет инкрементально пересобирать только изменившиеся партиции `(competition_slug, season_year)` без A/B-слотов (`_a` / `_b`) и без полнотабличных сканов в рамках суточной нормы Trino `src_espn` (`≤ 1 440` коммитов/сканов в сутки).
2. Колонок `league` / `season` по §8 нет; идентификаторы `event_id`, `team_id`, `athlete_id`, `venue_id`, `play_id` — нативные идентификаторы ESPN (правило S3 к §8-источнику не применяется).
3. На карточке матча `espn_matches` выводится `season_slug` (`VARCHAR`, `NOT NULL`):
   - если `season_start_date` и `season_end_date` заполнены (из Summary `#2108`): при `YEAR(season_start_date) <> YEAR(season_end_date)` — 4-символьный слаг `'2526'`, иначе `'2026'`;
   - fallback для матчей без ещё загруженного Summary (`NULL` даты сезона): сравнение `MIN(YEAR(kickoff))` и `MAX(YEAR(kickoff))` внутри партиции `(competition_slug, season_year)`, при равенстве или пустом `kickoff` — `LPAD(CAST(season_year AS VARCHAR), 4, '0')`.

## Семь таблиц ядра

| таблица | зерно | natural key | ограждение (fencing) | задача |
|---|---|---|---|---|
| `espn_matches` | один матч в турнир-сезоне (1-в-1 все строки Bronze) | `(competition_slug, season_year, event_id)` | — (родительская таблица) | #2704 |
| `espn_match_teams` | сторона матча (`home`/`away`): 28 статов Summary + конверт deep | `(competition_slug, season_year, event_id, team_id)` | матч есть в `bronze.espn_match` | #2704 |
| `espn_match_lineups` | игрок в заявке на матч: минуты замен + 15 статов Summary | `(competition_slug, season_year, event_id, team_id, athlete_id)` | матч есть в `bronze.espn_match` | #2704 |
| `espn_match_events` | событие Summary (`key_event` + `commentary`) | `(competition_slug, season_year, event_id, kind, event_key)` | матч есть в `bronze.espn_match` | #2704 |
| `espn_match_plays` | действие play-by-play Core (`full`-турниры) | `(competition_slug, season_year, event_id, play_id)` | `espn_match.deep_state = 'completed'` | #2705 |
| `espn_match_team_deep_stats` | EAV командного `deep_stats_json` (146–154 метрик) | `(competition_slug, season_year, event_id, team_id, stat_category, stat_name)` | `espn_match.deep_state = 'completed'` | #2705 |
| `espn_match_player_deep_stats` | EAV игрокового `deep_stats_json` (83–146+ метрик) | `(competition_slug, season_year, event_id, team_id, athlete_id, stat_category, stat_name)` | `deep_state = 'completed'` + оба `players_state = 'completed'` | #2705 |

## Ограждение по родителю (fencing) и дедупликация

- Писатель контура `espn-live` публикует дочерние таблицы раньше родительского маркера (`lineup → team_stats → events → match` в Summary; `plays → team_stats → match.deep_state='completed'` в Stage 1 deep; `lineup → team_stats.players_state='completed'` в Stage 2 deep).
- Поэтому все дочерние таблицы Silver читают только **ограждённые** строки, у которых родительский маркер уже зафиксирован. Временный in-flight остаток на стыке пачек не теряется: он доезжает на следующем тике и явно учитывается отдельным счётчиком `in_flight_unfenced_keys` в сверке `reconcile_espn_silver_with_bronze` (`#2706`).
- Каноническая дедупликация всех таблиц (для EAV — родительской строки до `CROSS JOIN UNNEST`, чтобы элементы разных батчей не смешивались):
  `ROW_NUMBER() OVER (PARTITION BY <natural_key> ORDER BY _ingested_at DESC, _source_fetched_at DESC, _batch_id DESC) = 1`.

## Правила NULL, единиц измерения и маски `has_xg`

- **Без бизнес-фильтрации в `espn_matches`:** все строки Bronze переносятся 1-в-1 (`played_final`, `terminal_nonplayed`, `disposition` вкл. `withdrawn`/`moved`, `duplicate_of`), снабжаясь `NOT NULL` булевыми флагами `is_duplicate_edition`, `has_lineup`, `has_team_stats`, `has_events`, `has_deep_completed`. Отбор только сыгранных или недублированных матчей — ответственность Gold/xref.
- **Единая шкала процентов `0..100` в `espn_match_teams`:** в Bronze `possession_pct` хранится в процентах (`0..100`), а 5 остальных долей (`cross_pct`, `longball_pct`, `pass_pct`, `shot_pct`, `tackle_pct`) — в долях `0..1`. В Silver эти 5 колонок умножаются на `100.0`, приводя все 6 процентных показателей к единой шкале `0..100`. Остальные 22 командных и 15 игроковых статов Summary приводятся из `DOUBLE` к `INTEGER`.
- **Маска `has_xg` (`NULL` vs `0.0`):** парсер `espn-deep-v2` подтверждает поддержку xG сезона только при наличии положительного значения в источнике (`has_xg = true`). При `has_xg != true` (`false` или `NULL`) все поля `xg`, `xgot`, `expected*` замаскированы в `NULL` (нулевые заглушки ESPN не выдаются за реальные нули); при `has_xg = true` реальные `0.0` сохраняются как `0.0`.
- **Конформинг текста в числа без `_conform_issues_json`:** поля с `conform: try` (`jersey_number`, `formation_place`, `sub_in_*`, `sub_out_*`, `minute`, `added_minute`, `primary_athlete_id`, `secondary_athlete_id`) приводятся через `TRY_CAST` и всегда сохраняют рядом исходное сырое поле (`jersey_raw`, `formation_place_raw`, `sub_in_raw`, `sub_out_raw`, `substitutions_json`, `clock_display`, `athlete_ids_json`, `participants_json`), поэтому отдельная колонка `_conform_issues_json` не нужна.

## Тайминг колонок (ML anti-leakage)

Каждая колонка и `raw_json` всех 7 таблиц размечена атрибутом `timing`:

- `identity` — колонки `natural_key` таблицы;
- `pre_match` — атрибуты, доменно относящиеся к афише/заявке до стартового свистка (`season_slug`, `match_date`, `kickoff_utc`, команды, стадион, стадия/группа/круг, судьи, стартовые расстановки, `starter`, `jersey_*`, `position`, `formation_place*`, `side`/`is_home`). В `rule` явно отмечены поля Summary, которые в ESPN физически приходят после загрузки Summary (равны `NULL` у `SCHEDULED`);
- `post_match` — ход и исход матча: статус завершения, счёт по периодам/пенальти/сумме двух встреч, посещаемость, выходы/уходы на замену, события, plays, командная и игроковая статистика;
- `metadata` — провенанс, версии маппингов, статусы парсера/секций (`*_state`, `disposition`, `has_*`, `is_duplicate_edition`, `first_published_at`, `rechecked_at`, манифесты deep).

## Будущий `xref_contract`

Секция `xref_contract` в `core_schema.yaml` фиксирует входные таблицы и колонки для будущего переключения `silver.xref_{match,team,player}` и витрин `gold.{fct_lineup,dim_venue}` со старых замороженных таблиц `bronze.espn_{schedule,lineup,matchsheet}` на новое ядро ESPN Silver (отдельной задачей после снятия заморозки Gold `#2676`), включая обязательный фильтр `is_duplicate_edition = false` для исключения межтурнирных дублей `event_id`.
