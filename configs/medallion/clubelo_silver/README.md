# ClubElo Silver — схема аналитического ядра

Спецификация нового Silver ClubElo (задача #2041, критерий C1, эпик #2040). Решения владельца —
гриль 31.10.2026 (`docs/legacy-root/CLUBELO-SILVER-GRILL-2026-10-31.md`).

| файл | что |
|---|---|
| `core_schema.yaml` | 6 таблиц ядра: ключ, источник, дедуп, колонки с типом и происхождением |
| `field_assignment.tsv` | все 155 колонок 6 Bronze-таблиц → `column` (колонка ядра), `lineage` (lineage-колонка) или `excluded` (с причиной) |

Кто читает: аудит Charter `scripts/audit_silver_charter.py` (§8, правила R7/S4). Тест структуры:
`tests/unit/configs/test_clubelo_silver_core_schema.py`. SQL-трансформы ClubElo ещё не написаны —
таблицы объявлены схемой заранее (R7 запрещает undeclared SQL, а не наоборот).

## Источник и границы

- Silver читает Bronze-таблицы `clubelo_*`. В ядро входят 5 таблиц данных и операционный
  `clubelo_history_manifest` (только `club_name` → `manifest_club_name` и `status` → `has_history`);
  остальные его поля — служебные (см. ниже «Ограждение истории»).
- Исключены целиком: `clubelo_raw_page` (сырой gzip страниц — raw-first архив для перепарса,
  не данные) и soccerdata-архив `api-legacy` (значения до пересборки сайта; R-17: `web-2026`
  никогда не склеивается с ним — при необходимости отдельной задачей с явной миграцией).
- `from`: `<bronze_table>.<column>` | `derived: <правило>`.
- `model_version` объявлен колонкой каждой таблицы явно (R-17): смешение `web-2026` и `api-legacy`
  в одной строке запрещено. Колонки `_conform_issues_json` нет: единственное «конформящееся»
  поле — `elo_delta_1d` — хранит raw-двойник рядом (см. ниже).

## Выбор §8: источник без лиги и сезона

ClubElo не знает лиг и сезонов: рейтинг глобальный, пересчитывается по датам (`rating_date`).
Поэтому ядро зарегистрировано по §8 как **seasonless/leagueless**: `context_columns: []`, все
таблицы `scope: global`, без партиций, без колонок `league`/`season`. Это именно §8, а не §7
EXCEPTION: фейковые NULL `league`/`season` добавили бы измерение, которого у источника нет, —
каждый Gold-джойн пришлось бы фильтровать обратно, а «сезон» ClubElo всё равно определил бы
аналитик (календарный, европейский, по датам снимков). Слаг выводится там, где источник
встречается с другими (Gold / xref). Ключи и партиции: natural key в `core_schema.yaml`,
партиционирования нет вовсе (таблицы малы и читаются целиком).

## Шесть таблиц

| таблица | зерно | natural key | задача |
|---|---|---|---|
| `clubelo_club_rating_daily` | клуб × rating_date (снимок /Ranking) | `(rating_date, club_key)` | #2042 |
| `clubelo_club` | один клуб (последний снимок + сводка истории) | `(club_key)` | #2042 |
| `clubelo_club_elo_history` | точка рейтинга клуба (vega-кривая) | `(slug, point_date)` | #2043 |
| `clubelo_club_match` | строка матчевой ленты клуба (row_seq) | `(slug, row_seq)` | #2043 |
| `clubelo_result` | матч /Results (включая строку-прогноз) | `(match_date, home_key, away_key)` | #2043 |
| `clubelo_fixture` | анонс /Fixtures (прогноз сайта) | `(rating_date, game_id)` | #2043 |

## Идентичность club_key и провизорные клубы

`club_key` = `slug` как напечатан на сайте (регистр сохранён) либо `~CC:Name` для клуба без
ссылки (провизорные «1255p» существуют только в country-таблицах /Ranking). `slug` nullable,
`club_key`/`name` — нет: провизорный клуб без страны/имени не проходит fail-closed контракт
парсера. Живое 2026-12-07: 1 942 провизорных строки снимка = 1 196 с NULL `slug` + 746 со
slug (ссылка есть, провизорность — по пометке «p» в Elo). Поэтому `slug` не идентичность:
только `club_key`, а у провизорных клубов без slug строки истории/манифеста не появляются.

## Правила NULL и флагов

- `elo_delta_1d` — `TRY_CAST(elo_delta_1d_raw AS DOUBLE)`; raw-строка хранится рядом
  (`elo_delta_1d_raw`), `_conform_issues_json` не ведётся.
- `is_final = false` — строка /Results без «Game Δ»: прогнозная строка до финализации
  (окно страницы ~3 дня; повторный fetch обновляет счёт и `is_final`, Bronze MERGE).
- Команда вне ClubElo (нет ссылки): `*_slug` NULL, рядом флаг `has_home_slug` / `has_away_slug`
  / `has_opp_slug`; `*_key` при этом `~CC:Name` и остаётся в ключе.
- Пробелы `rating_date` в Bronze **не** заполняются форвардом: нет снимка — нет строки.
- `captured_rating_date` nullable: страницы клубов без даты в `<h1>` (`<h1>Club</h1>`),
  35 770 NULL подтверждено; для упорядочивания дедупа — `NULLS LAST`.
- `kickoff_utc` nullable у матча, сыгранного до постройки страницы /Fixtures (в ячейке даты —
  статус и счёт, времена нет).
- `prior_delta_raw`: `'-100.0 ±80'` | `'NEW'` (клуб без приор-рейтинга) | `''` (строка без
  рейтинга вообще); числовые двойники `prior_delta`/`prior_delta_sigma` в этих случаях NULL.
- `stake_*` — проценты **как текст**: границы за пределами точности отображения `'<0.1'` /
  `'>99.9'`, невозможный исход `'0'`; числом не приводятся.

## Ограждение истории и natural key `clubelo_club_match`

- Точки (`clubelo_club_elo_point`) и матчи (`clubelo_club_match`) append-only и могут быть
  дописаны до сбоя прогона, поэтому читаются **только огражденные**: `clubelo_history_manifest`
  со `status='done'` на `(slug, _batch_id)`. Остальные поля манифеста — операционные
  (счётчики, HTTP-диагностика, заголовок страницы на момент прогона) и в Silver не
  проецируются; `slug`/`_batch_id`/`fetched_at`/`captured_rating_date`/`_ingested_at` участвуют
  только в джойнах ограждения и упорядочивания батчей.
- Natural key `(slug, row_seq)`, а не `(slug, match_date, opp_slug)`: живые данные дают 0
  дублей на `(slug, row_seq)` против 135 на `(slug, match_date, opp_slug)` и 113 на
  `(slug, match_date, venue, opp_name)` — лента одного клуба содержит повторные встречи.
  Берётся последний захваченный батч (`captured_rating_date DESC`, затем `fetched_at`,
  `_ingested_at`), позиции `row_seq` разных захватов не смешиваются; стабильность `row_seq`
  при повторном захвате проверяется в C3 (#2043).

## Тайминг колонок матчевых таблиц

Каждая колонка `clubelo_club_match`, `clubelo_result`, `clubelo_fixture` несёт `timing` —
для защиты ML от утечки будущего (anti-leakage):

- `identity` — ключ строки (`slug`+`row_seq`, `match_date`+`home_key`+`away_key`,
  `rating_date`+`game_id`);
- `pre_match` — известно до матча: соперник, ранги, `prior_*`, `hfa`, `elo_pct`, у fixture —
  прогноз сайта (вероятности, ставки, `so_far`). `opp_rank` — ранг **как напечатан на клубной
  странице на `captured_rating_date`**, не текущий; историчность (значение на дату матча против
  времени захвата) проверяется в #2043 до использования в ML;
- `post_match` — появляется только после игры: счёт (`ft`/`et`/`pen`), `game_delta*`,
  `post_game_delta*`, `new_elo`, `new_rank`, `elo_change`, `is_final`, `has_result`;
- `metadata` — провенанс строки: `row_seq`, `rating_date`/`captured_rating_date`,
  `page_created_at`, `fetched_at`, `model_version`.

## Будущий xref-контракт

`core_schema.yaml` объявляет `xref_contract` для будущего джойна на другие источники:
`clubelo_club` — справочник клуба (`club_columns`: `club_key`, `slug`, имена, страна, уровень,
провизорность, границы рейтингов), а матчевые таблицы ссылаются своими колонками
(`match_reference_columns`: slug/key/имена/страны + `match_date` либо `rating_date` +
`kickoff_utc`). Разрешение имени в slug и связка с `xref_team` — задача Gold/xref, не Silver.

## Сопоставление колонок Bronze (`field_assignment.tsv`)

`assignment`: `column` — колонка Bronze закрывает колонку ядра (`silver_table.silver_column`);
`lineage` — `_batch_id`/`_ingested_at`/`_source` → lineage-колонки `_bronze_*`; `excluded` —
колонка не переносится, `reason` обязателен (операционная роль манифеста). Все 135 колонок
5 таблиц данных — `column`/`lineage` (0 excluded); из 20 колонок манифеста переносятся 2
(`club_name`, `status`). `secondary_targets` перечисляет дополнительные колонки ядра, которые
колонка закрывает (например, `rating_date` → `clubelo_club.first_rating_date/last_rating_date/
rating_days_count`, `opp_slug` → `clubelo_club_match.has_opp_slug`).
