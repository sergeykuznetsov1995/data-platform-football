# Transfermarkt Silver — схема аналитического ядра

Спецификация нового слоя Silver Transfermarkt (задача `#2848`, шаг `C1` эпика `#2847`, решения `/grill-me` от `25.12.2026`).
Основана на утверждённом дизайне [transfermarkt-silver-2026-12-25.md](../../../docs/operations/transfermarkt-silver-2026-12-25.md), живом срезе **27 native post-`#2400` таблиц** Бронзы (847 колонок), [Silver Charter](../../../docs/decisions/silver-charter.md) §8 и [раннере `silver_core_runner.py`](../../../dags/utils/silver_core_runner.py).

| Файл | Назначение |
|---|---|
| `core_schema.yaml` | 16 таблиц Волны 1: `scope: global`, `partitioning: []`, `pit_quality`, `grain`, `natural_key`, источники, дедуп, колонки с типом/происхождением и полной разметкой `timing`, `lineage_columns`, `xref_contract` |
| `field_assignment.tsv` | Полная разметка всех **847 колонок** 27 native таблиц `iceberg.bronze.transfermarkt_*` (`wave1`: 16 таблиц → `column`/`raw_json`/`raw`/`lineage`/`excluded`; `wave2`: 11 таблиц / 10 логических секций → `deferred_wave2`) |

Читают: аудит Charter `scripts/audit_silver_charter.py` (§8, правила `R7`/`S1`/`S4`), структурный тест `tests/unit/configs/test_transfermarkt_silver_core_schema.py`, будущие SQL (`#2849`, `#2850`) и слотлесс-раннер `dags/utils/silver_core_runner.py` (`#2851`).

---

## 1. Состав Волны 1 (16 таблиц Charter §8)

Все таблицы Волны 1: `scope: global`, `partitioning: []` (`CREATE OR REPLACE TABLE` при смене сигнала/SQL под `src_transfermarkt`, пул `silver_compute`, без A/B-слотов).

1. **Группа A (`#2849` / `C2`, 8 таблиц):**
   - `transfermarkt_competitions` (`last_write`, ключ `competition_id`) — актуальный реестр турниров; `UPPER(TRIM(competition_id))` (0 коллизий на 1 827 турнирах).
   - `transfermarkt_competition_editions` (`last_write`, ключ `(competition_id, edition_id)`) — издания с `season_slug`, `is_current` (из `"current"`) и вычисляемой `edition_end_date` (т.к. `end_date` NULL в Бронзе).
   - `transfermarkt_clubs` (`last_write`, ключ `club_id`) — сводный справочник клубов из профилей (`824`) + вселенной клубов составов/трансферов/стинтов.
   - `transfermarkt_squad_memberships` (`last_write`, ключ `(competition_id, edition_id, club_id, player_id)`) — заявки команд; `UPPER(league) -> competition_id`, `edition_id` через `competition_editions` (`525/525`).
   - `transfermarkt_player_observations` (`revisioned`, ключ `(competition_id, edition_id, club_id, player_id, first_observed_at)`) — слияние 1:1 атрибутов и контрактов + оконное `LAG()` сжатие смены состояний с сохранением возвратов **`A→B→A`**.
   - `transfermarkt_players` (`last_write`, ключ `player_id`) — 1 актуальная строка на игрока по `edition_end_date DESC` (не `MAX(season)`); **запрещено для исторического ML**.
   - `transfermarkt_market_value_points` (`last_write`, ключ `(player_id, mv_date)`) — сохраняет `is_value_removed=true` с `value_eur IS NULL`.
   - `transfermarkt_transfer_events` (`last_write`, ключ `transfer_id`) — `transfer_id` строго **`VARCHAR`** (SHA-256 hex), `fee_kind`, `fee_eur = 0` только для явного `free transfer`.
2. **Группа B (`#2850` / `C3`, 8 таблиц):**
   - `transfermarkt_coach_stints` (`last_write`, ключ `stint_id`) — стинты главного тренера (роль `Manager`, отдельно от штаба).
   - `transfermarkt_player_injury_history` (`revisioned`, ключ `(player_id, episode_key)`) — исторические эпизоды травм + `affected_clubs_json` в `raw_json`.
   - `transfermarkt_player_absence_history` (`revisioned`, ключ `(player_id, absence_identity)`) — отсутствия (`other`, `national_callup`, `suspension`).
   - `transfermarkt_achievements` (`revisioned`, ключ `(recipient_type, recipient_id, achievement_key)`) — трофеи; `source_capture_id` вынесен в lineage `_bronze_source_capture_id`.
   - `transfermarkt_national_career` (`revisioned`, ключ `(player_id, national_team_id, period, observed_at)`) — широкий pivot: `appearances`, `goals` (`post_period`).
   - `transfermarkt_player_representation` (`revisioned`, ключ `(player_id, relation_type, representative_key, observed_at)`) — агенты; `source_capture_id` в lineage; **условие пилота C4:** предварительная компакция 12 120 мелких файлов Бронзы (иначе временно переносится в Волну 2).
   - `transfermarkt_club_staff` (`revisioned`, ключ `(club_id, person_id, section, role, first_observed_at)`) — 8 отделов; `LAG()` сжатие `A→B→A`; `appointed_date` nullable (480 NULL в Бронзе, не часть ключа).
   - `transfermarkt_referee_aggregates` (`revisioned`, ключ `(referee_id, competition_id, edition_id, metric, observed_at)`) — длинный EAV (9 метрик, строго **`post_period`**).

---

## 2. Ключевые инварианты и правила

- **Регистр и идентификаторы:** `UPPER(TRIM(competition_id))` устраняет `ofb` ↔ `OFB` (0 коллизий). Числовые ID (`player_id`, `club_id`, `coach_id`, `referee_id`, `person_id`, `recipient_id`, `national_team_id`, `representative_id`, `country_id`) приводятся к `BIGINT` через `TRY_CAST` с сохранением строкового двойника `*_raw` (без `_conform_issues_json`). `transfer_id` (64-символьный SHA-256 hex) всегда `VARCHAR`.
- **Контракт «пусто ≠ ноль ≠ отсутствует»:**
  - `market_value_points`: строки `is_value_removed=true` остаются в основной таблице с `value_eur IS NULL`.
  - `transfer_events`: `fee_kind ∈ {paid, free, loan, loan_end, undisclosed, unknown, draft}`; `fee_eur = 0` только для явного `free transfer`, для `'-'` / `'?'` / undisclosed — `NULL`.
  - `observation_status` и `status_reason` сохраняются во всех таблицах наблюдений (закрытый non-error enum `{observed_present, observed_empty, explicit_none, not_applicable, unknown}` из `scrapers/transfermarkt/core.py`; `unavailable` и `error` вызывают алерт).
- **Сжатие состояний `LAG()`:** для `transfermarkt_player_observations` и `transfermarkt_club_staff` используется оконное `LAG()` (не `DISTINCT`), чтобы сохранять возвраты `A→B→A`, с колонками `first_observed_at`, `last_observed_at`, `observation_count`.
- **ML anti-leakage:** каждая таблица размечена `pit_quality ∈ {revisioned, last_write}`, каждая колонка и `raw_json` размечены `timing ∈ {identity, point_in_time, forecast, post_period, metadata}`.
- **Lineage (5 общих колонок):** `_bronze_batch_id`, `_bronze_ingested_at`, `_bronze_source_body_hash`, `_bronze_raw_capture_id`, `_bronze_source_capture_id`.
- **Границы и `xref_contract`:** 13 таблиц `transfermarkt_archive_*` полностью исключены. Gold и `xref_*` заморожены (`#2676`); в `core_schema.yaml` зафиксирован контракт `xref_contract` для будущего переключения.

---

## 3. Волна 2 (10 логических секций / 11 таблиц Бронзы)

Отложены до наполнения Бронзы и размечены в `field_assignment.tsv` как `wave2` / `deferred_wave2`:
`club_value_observations`, `current_injury_observations`, `club_suspension_risk_observations`, `attendance_observations`, `stadium_observations` + `club_stadium_relations` (единая секция), `national_tournament_participant_observations`, `agency_statistics_page_observations`, `club_absence_observations`, `rumour_observations`, `coach_profiles`.
