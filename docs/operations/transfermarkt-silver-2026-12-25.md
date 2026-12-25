# Transfermarkt Silver — архитектура и решения гриля (25.12.2026)

> **Статус:** approved · **Дата:** 2026-12-25 · **Эпик:** `#2847`
> **Задачи:** `C1` `#2848` · `C2` `#2849` · `C3` `#2850` · `C4` `#2851`
> **Участники:** владелец + Gemini (ведущий архитектор) + Grok (ML/PIT-перспектива) + DeepSeek (критический аудит)
> **Норматив:** [Silver Charter §8](../decisions/silver-charter.md), [чеклист Bronze → Silver](NEW-SOURCE-AND-SILVER-CHECKLIST.md), [раннер `silver_core_runner.py`](../../dags/utils/silver_core_runner.py)

> Заменяет устаревший ноябрьский/октябрьский план [`TRANSFERMARKT-SILVER-GRILL-2026-10-31.md`](../legacy-root/TRANSFERMARKT-SILVER-GRILL-2026-10-31.md), проектировавшийся под снесённый 13-табличный контур (эпик `#2023` закрыт `11.12.2026` как `not planned`).

---

## 1. Срез живой Бронзы (Trino read-only, 25.12.2026)

В `iceberg.bronze` присутствуют **40 таблиц** `transfermarkt_*` (без служебных `__stg_*`):
- **27 native post-`#2400` таблиц** (~340 МБ, ~36 700 мелких parquet-файлов) — единственный источник нового Silver.
- **13 таблиц `transfermarkt_archive_*`** (~7,5 млн строк, 26 файлов, 145 МБ, замороженный снимок `transfermarkt-datasets-duckdb` на `2026-06-12`) — **полностью вне Transfermarkt Silver**.

### 1.1 Native таблицы Бронзы (27)

| Таблица `iceberg.bronze.*` | Строки (live / `$files`) | Файлов | Объём, МБ | Колонок | Волна Silver |
|---|---:|---:|---:|---:|---|
| `transfermarkt_competitions` | 1 827 | 1 | 0,24 | 27 | Волна 1 (`C2`) |
| `transfermarkt_competition_editions` | 25 797 | 1 | 0,69 | 24 | Волна 1 (`C2`) |
| `transfermarkt_club_profile_observations` | 824 | 824 | 6,40 | 34 | Волна 1 (`C2`, основа `transfermarkt_clubs`) |
| `transfermarkt_squad_memberships` | 356 717 / 356 765 | 4 386 | 53,53 | 41 | Волна 1 (`C2`) |
| `transfermarkt_player_attribute_observations` | 356 693 / 356 741 | 4 385 | 47,59 | 34 | Волна 1 (`C2`, слито с `contract`) |
| `transfermarkt_player_contract_observations` | 356 693 / 356 741 | 4 385 | 32,56 | 26 | Волна 1 (`C2`, слито с `attribute`) |
| `transfermarkt_market_value_points` | 217 119 / 219 119 | 3 160 | 27,14 | 29 | Волна 1 (`C2`) |
| `transfermarkt_transfer_events` | 83 431 / 83 807 | 3 699 | 41,30 | 39 | Волна 1 (`C2`) |
| `transfermarkt_coach_stints` | 34 089 / 34 801 | 742 | 7,29 | 28 | Волна 1 (`C3`) |
| `transfermarkt_player_injury_history_observations` | 42 670 | 1 | 2,26 | 35 | Волна 1 (`C3`) |
| `transfermarkt_player_absence_history_observations` | 29 554 | 1 | 1,91 | 35 | Волна 1 (`C3`) |
| `transfermarkt_achievement_observations` | 43 057 | 1 | 1,85 | 32 | Волна 1 (`C3`) |
| `transfermarkt_national_career_aggregate_observations` | 51 770 | 1 | 1,89 | 30 | Волна 1 (`C3`) |
| `transfermarkt_player_representation_observations` | 19 281 | **12 120** | 102,77 | 26 | Волна 1 (`C3`, **после компакции**) |
| `transfermarkt_club_staff_observations` | 13 264 | 733 | 5,67 | 28 | Волна 1 (`C3`) |
| `transfermarkt_referee_aggregate_observations` | 7 992 | 43 | 0,37 | 28 | Волна 1 (`C3`) |
| `transfermarkt_club_value_observations` | 1 567 | 664 | 5,28 | 31 | Волна 2 |
| `transfermarkt_current_injury_observations` | 1 506 | 43 | 0,32 | 27 | Волна 2 |
| `transfermarkt_club_suspension_risk_observations` | 1 315 | 552 | 3,93 | 28 | Волна 2 |
| `transfermarkt_attendance_observations` | 810 | 48 | 0,51 | 39 | Волна 2 |
| `transfermarkt_stadium_observations` | 318 | 318 | 2,79 | 40 | Волна 2 (пара со связями) |
| `transfermarkt_club_stadium_relations` | 318 | 318 | 1,82 | 25 | Волна 2 (пара со стадионами) |
| `transfermarkt_national_tournament_participant_observations` | 96 | 2 | 0,02 | 26 | Волна 2 |
| `transfermarkt_agency_statistics_page_observations` | 50 | 2 | 0,02 | 30 | Волна 2 |
| `transfermarkt_club_absence_observations` | 21 | 9 | 0,08 | 33 | Волна 2 |
| `transfermarkt_rumour_observations` | 19 | 1 | 0,02 | 48 | Волна 2 |
| `transfermarkt_coach_profiles` | 1 | 1 | 0,01 | 24 | Волна 2 |

> Разница `live` vs `$files` отражает delete-файлы Iceberg (upsert-перезаписи).

### 1.2 Проверенные инварианты данных

- **Код турнира и регистр:** `transfermarkt_competitions` — 1 827 строк (`1 607 eligible`, `220 excluded`), `UPPER(competition_id)` даёт **0 коллизий**. В `transfermarkt_squad_memberships` 524 из 525 значений `league` совпадают с `competition_id` напрямую, 1 расхождение — `OFB` ↔ `ofb` (ÖFB-Cup, 1 611 строк).
- **Издания:** 25 797 строк (`19 094 split_year`, `6 703 single_year`); в `squad_memberships` 4 сезона (`2627`, `2026`, `2027`, `2526`).
- **Типы идентификаторов:**
  - `player_id`, `club_id`, `coach_id`, `referee_id`, `person_id`: **0 нечисловых значений** → приводятся в `BIGINT` через `TRY_CAST` с сохранением сырого двойника `*_raw`.
  - `transfer_id`: **83 431 / 83 431 — 64-символьные SHA-256 hex строки** → строго **`VARCHAR`** (никогда не `BIGINT`).
  - `competition_id` (`UPPER`), `stint_id`, `episode_key`, `absence_identity` → `VARCHAR`.
- **Стоимости (`market_value_points`):** 14 400 игроков, даты `2004-10-04..2026-12-23`, `is_value_removed = true` — **1 567 строк** (все имеют `mv_raw = '-'` и `value_eur IS NULL`), `value_eur = 0` — **0 строк**.
- **Трансферы (`transfer_events`):** 10 417 игроков, `fee_eur IS NULL` = 71 925, `is_loan_end = true` = 13 851, `is_upcoming = true` = 948. Топ `fee_text`: `'-'` (23 141), `'free transfer'` (15 863), `'End of loan'` (13 815), `'loan transfer'` (12 699), `'?'` (6 386).
- **Карьера сборной (`national_career_aggregate_observations`):** 2 симметричные метрики (`appearances` = 25 885, `goals` = 25 885).
- **Судьи (`referee_aggregate_observations`):** 9 симметричных метрик (по 888 строк каждая: `matches_officiated`, `yellow_cards`, `second_yellow_cards`, `direct_red_cards`, `penalties_awarded` и 4 `average_*`).
- **Штаб клубов (`club_staff_observations`):** 732 клуба, 8 секций (`Coaching Staff`, `Scouting`, `Medical department`, `Board of Directors`, `Management`, `Other`, `Youth`, `Public Relations`).
- **Статусы:** `player_attribute_observations` и `player_injury_history_observations` и `player_representation_observations` — `observed_present`; `player_contract_observations.contract_status ∈ {ok, not_rendered, unknown}`.
- **Пересечение с `transfermarkt_archive_*` (для фиксации причины исключения):** из 50 149 игроков архива 31 333 пересекаются с `squad_memberships`, из 41 528 игроков архивных оценок 9 239 пересекаются с native `market_value_points`. Разная винтажность и отсутствие `observed_at` / `is_value_removed` делают склейку недопустимой.

---

## 2. Спецификация Волны 1 (16 таблиц Charter §8)

Все таблицы Волны 1: `partitioning: []` (без физического партиционирования), единый слотлесс-раннер `dags/utils/silver_core_runner.py` (`src_transfermarkt`, пул `silver_compute`, `CREATE OR REPLACE TABLE` при смене сигнала/SQL), `TRY_CAST` + `*_raw` (без `_conform_issues_json`), `observation_status` + `status_reason` сохраняются.

| № | Таблица Silver | Источник(и) Bronze | Зерно / Natural Key | `pit_quality` | `timing` / ML-ограничения | Ключевые правила трансформации |
|---:|---|---|---|---|---|---|
| 1 | `transfermarkt_competitions` | `competitions` | `competition_id` (`UPPER VARCHAR`) | справочник | `identity` / `metadata` | Последний снимок реестра; `UPPER(competition_id)` (0 коллизий); сохраняет `classification_status` |
| 2 | `transfermarkt_competition_editions` | `competition_editions` | `(competition_id, edition_id)` | справочник | `identity` / `metadata` | `UPPER(competition_id)`, единый `season_slug`, `edition_end_date` (для хронологической сортировки сезонов), `is_current` |
| 3 | `transfermarkt_clubs` | `club_profile_observations` + `squad_memberships` + `transfer_events` + `coach_stints` | `club_id` (`BIGINT`) | справочник | `identity` / `metadata` | Профили (824) обогащаются вселенной клубов из составов/трансферов/стинтов; `club_id BIGINT` + `club_id_raw` |
| 4 | `transfermarkt_squad_memberships` | `squad_memberships` | `(competition_id, edition_id, club_id, player_id)` | `last_write` | разметка колонок; не для строгого as-of | `UPPER(league) -> competition_id`; аренды, номера, капитаны, `signed_from_*`, `injury_text` (не смешивать с эпизодами травм) |
| 5 | `transfermarkt_player_observations` | `player_attribute_observations` + `player_contract_observations` | `(competition_id, edition_id, club_id, player_id, first_observed_at)` | `revisioned` | `point_in_time` по `first_observed_at` | Слияние 1:1 со страницы состава; оконное `LAG()` сжатие смены состояний с сохранением возвратов **`A→B→A`**, `first_observed_at`, `last_observed_at`, `contract_status` |
| 6 | `transfermarkt_players` | из `player_observations` + `competition_editions` | `player_id` (`BIGINT`) | `last_write` | **запрещено для исторического ML** | 1 актуальная строка на игрока: выбор последнего издания через **`edition_end_date`** (не лексикографический `MAX(season)`) |
| 7 | `transfermarkt_market_value_points` | `market_value_points` | `(player_id, mv_date)` | `last_write` | дата факта есть; перепись задним числом не видна | 1 567 строк `is_value_removed=true` остаются в основной таблице с `value_eur IS NULL` (инвариант: removed ⇒ NULL, не removed ⇒ NOT NULL) |
| 8 | `transfermarkt_transfer_events` | `transfer_events` | `transfer_id` (**`VARCHAR`** SHA-256) | `last_write` | `is_upcoming` / `is_loan_end` как снимок | `fee_kind ∈ {paid, free, loan, loan_end, undisclosed, unknown, draft}`; `fee_eur = 0` только для явного `free transfer`, для `'-'`/`'?'`/undisclosed — `NULL`; `is_upcoming`, `is_loan_end` с флагами |
| 9 | `transfermarkt_coach_stints` | `coach_stints` | `stint_id` (`VARCHAR`) | `last_write` | дата назначения/ухода без часов ревизий | 1 роль `Manager`; `coach_id`/`club_id` `BIGINT` + `*_raw`; без xref-join; отдельно от штаба клубов |
| 10 | `transfermarkt_player_injury_history` | `player_injury_history_observations` | `(player_id, episode_key, observed_at)` / бизнес-эпизод | `revisioned` | `point_in_time` по `observed_at` | Все эпизоды травм; не смешивать с `injury_text` состава и `current_injury` Волны 2 |
| 11 | `transfermarkt_player_absence_history` | `player_absence_history_observations` | `(player_id, absence_identity, observed_at)` / бизнес-эпизод | `revisioned` | `point_in_time` по `observed_at` | Виды: `other`, `national_callup`, `suspension` |
| 12 | `transfermarkt_achievements` | `achievement_observations` | бизнес-ключ (`recipient_type`, `recipient_id`, `award_id`/`trophy_id`, `season_id`, `title`, ...) | `revisioned` | `post_period` / `point_in_time` | Технический `source_capture_id` выносится из натурального ключа в lineage |
| 13 | `transfermarkt_national_career` | `national_career_aggregate_observations` | `(player_id, national_team_id, period, observed_at)` | `revisioned` | `post_period` | Широкий pivot 2 симметричных метрик: `appearances`, `goals` (51 770 → ~25 885 строк) |
| 14 | `transfermarkt_player_representation` | `player_representation_observations` | `(player_id, relation_type, representative_key, observed_at)` | `revisioned` | `point_in_time` по `observed_at` | Технический `source_capture_id` — в lineage. **Условие пилота:** предварительная компакция 12 120 мелких файлов Бронзы в `C4` (иначе временно переносится в Волну 2) |
| 15 | `transfermarkt_club_staff` | `club_staff_observations` | `(club_id, person_id, section, role, appointed_date, first_observed_at)` | `revisioned` | `point_in_time` по `first_observed_at` | 8 отделов; оконное `LAG()` сжатие смены состояний с сохранением возвратов **`A→B→A`**, `first_observed_at` и `last_observed_at` |
| 16 | `transfermarkt_referee_aggregates` | `referee_aggregate_observations` | `(referee_id, competition_id, edition_id, metric, observed_at)` | `revisioned` | **`post_period`** (не для матчей того же издания) | Длинный EAV формат (`metric`, `value`, 9 метрик); `UPPER(competition_id)`; `referee_id BIGINT` + `referee_id_raw` |

> **Примечание по дедупу `injury_history` / `absence_history` / `achievements`:** финальный точный состав колонок натурального ключа и lineage закрепляется в `configs/medallion/transfermarkt_silver/core_schema.yaml` на шаге `C1` (`#2848`) после полной ревизии всех колонок 27 native таблиц.

---

## 3. Волна 2 и исключения

### Волна 2 (отложены до наполнения Бронзы — 10 логических секций / 11 таблиц)

`club_value_observations` (1 567), `current_injury_observations` (1 506), `club_suspension_risk_observations` (1 315), `attendance_observations` (810), `stadium_observations` + `club_stadium_relations` (318 + 318), `national_tournament_participant_observations` (96), `agency_statistics_page_observations` (50), `club_absence_observations` (21), `rumour_observations` (19), `coach_profiles` (1).

### Полностью вне Transfermarkt Silver

- **13 таблиц `transfermarkt_archive_*`** (замороженный снимок `2026-06-12`: 89 тыс. матчей, 3,18 млн заявок, 1,27 млн событий, 656 тыс. оценок, 175 тыс. трансферов и др.). Silver строится строго по новой native Бронзе; вопрос удаления архивных таблиц из Бронзы, если потребуется, решается отдельной задачей.
- **16 устаревших SQL-файлов** (4 legacy + 12 `*_v2`) и устаревшие v2 OpenMetadata YAML — выводятся атомарно в `C1` (`#2848`).
- **Старый `dags/dag_transform_transfermarkt_silver.py` (2 744 строки)** и неиспользуемый v2-код слотов/пакетов разрешений/скоупов — заменяются и удаляются в `C4` (`#2851`).
- **Gold и `xref_*`** — заморожены по `#2676`; в `C1` фиксируется только контракт стыковки `xref_contract`.

---

## 4. Журнал решений `/grill-me` (3 раунда, 25.12.2026)

| Раунд | Вопрос | Решение владельца |
|---|---|---|
| 1 | Наполнение Волны 1 | Два этапа: Волна 1 — зрелое ядро (16 таблиц), пилотные секции (1–1 600 строк) — Волна 2 |
| 1 | История изменений | Гибрид: события с датой — 1 актуальная строка на бизнес-ключ; состояния — история изменений без пустых дублей |
| 1 | Раннер и старый v2-код | Единый слотлесс `silver_core_runner.py` без A/B-слотов + уборка 16 старых SQL и старого v2-DAG |
| 2 | Интернет-архив `transfermarkt_archive_*` | Полностью исключён из TM Silver; разрабатываем строго по новой native Бронзе |
| 2 | Точный состав Волны 1 | 16 таблиц (10 базовых + трофеи, агенты, штаб, судьи, профили/справочник клубов, глобальные игроки) |
| 2 | Глобальные `players` и `clubs` | Делаем обе таблицы: `players` через `edition_end_date` (не `MAX(season)`), `clubs` сводно из профилей + составов/трансферов/стинтов |
| 2 | Партиционирование, регистр и EAV | `partitioning: []`, нормализация `UPPER(competition_id)`, сборные широко (2 колонки), судьи длинным EAV (9 метрик) |
| 3 | Суммы, снятые оценки, отсутствия | Контракт «пусто ≠ ноль ≠ отсутствует»: `fee_kind`, `fee_eur = 0` только для явного `free transfer`; `is_value_removed` и `observation_status` сохраняются с флагами |
| 3 | Типы ID | Числовые ID (`player`, `club`, `coach`, `referee`, `person`) → `BIGINT` + `*_raw`; `transfer_id` (SHA-256 hex) и `competition_id` → `VARCHAR` |
| 3 | `player_representation` (12 120 файлов) | Оставить в Волне 1 с условием предварительной компакции Бронзы до пилота (иначе временно в Волну 2) |
| 3 | Сжатие состояний и ML anti-leakage | Оконное `LAG()` с сохранением возвратов `A→B→A` + `first_observed_at`/`last_observed_at`; полная разметка `pit_quality` и `timing` |

### Вклад независимых моделей

- **Grok:** выделил два качества времени в Бронзе (`revisioned` vs `last_write`), необходимость разделить `injury_text` состава / эпизоды травм / текущие травмы, оставить судей в EAV (`post_period`), а сборные развернуть широко, и отделил `archive_*` от native.
- **DeepSeek:** поймал ловушку `DISTINCT` (потеря возвратов `A→B→A`), сформулировал контракт «missing ≠ zero ≠ absent» (оставить `is_value_removed` и не-`observed_present` в основных таблицах), указал на критический риск OOM/таймаута Trino при чтении 12 120 файлов `player_representation` и рекомендовал строгие `BIGINT` + `*_raw` (с последующей проверкой живой Бронзы, которая подтвердила `transfer_id` как SHA-256 hex `VARCHAR`).

---

## 5. План реализации (`C1 → C4`)

| Шаг | Issue | Содержание | Prod-шаг |
|---|---|---|---|
| `C1` | `#2848` | `core_schema.yaml`, `field_assignment.tsv` (100% колонок 27 native таблиц), `README.md`, регистрация в `audit_silver_charter.py` и `silver-charter.md`, `bronze_schemas.json`, вывод 16 старых SQL, структурный тест | Нет |
| `C2` | `#2849` | 8 pure-SELECT SQL Группы A + offline DuckDB-тесты со всеми краевыми случаями | Нет |
| `C3` | `#2850` | 8 pure-SELECT SQL Группы B + offline DuckDB-тесты (параллельно с `C2`) | Нет |
| `C4` | `#2851` | Слотлесс-DAG на `silver_core_runner.py`, уборка старого v2-кода, сверка и DQ 16 таблиц, (по отдельному разрешению) компакция `player_representation` и первичный пилот под `src_transfermarkt` + Layer B `--schema` | Да (отдельное разрешение владельца) |
