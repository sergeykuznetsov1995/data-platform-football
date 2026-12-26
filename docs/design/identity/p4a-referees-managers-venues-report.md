# Отчёт P4a слоя идентификации: судьи, тренеры и стадионы (`#2890`, эпик `#2883`)

> Дата среза: `26.12.2026 21:55 МСК` (**до** планового переключения FotMob `27.12.2026 00:35 МСК`; активный слот `ops.fotmob_reader_state = 'a'`, `revision = 1`).
> Режим: **100% офлайн** поверх состояний P1–P3 в DuckDB (`memory_limit=4GB`, `threads=4`), чтение живого Серебра строго read-only (`trino-ro.sh`).
> Боевой сервер, `iceberg.identity.*`, `silver.xref_*`, `gold.*`, образ Airflow и `scrapers/base/**` не затронуты.

## 1. Состав входного среза и ресурсы

| Параметр | Значение |
| --- | ---: |
| `match_referees` / `sofascore_referee_profiles` / `tm_referee_aggregates` | `26 599` / `2 580` / `888` (`799` уникальных TM `referee_id`) |
| `match_managers` / `manager_player_dob_hints` / `tm_coach_stints` | `35 775` / `148` / `1 493` (из `34 089` в Silver, по клубам P1 с `2023+`) |
| `match_venues` / `team_home_venues` | `26 755` / `623` |
| Кандидаты игроков P2/P3 для проверки ролей (`Reep OFF` / `Reep ON`) | `20 227` / `20 099` |
| `post_switchover` (`ops.fotmob_reader_state`) | `false` (`active_slot='a'`, `revision=1`, `26.12.2026 21:55 МСК`) |
| Пиковая память (RSS) / время одного режима (включая replay) | **`747,1 MB`** (бюджет `4 GB`) / **`~54 s`** |

## 2. Судьи (`ref_`)

| Метрика | `Reep OFF` | `Reep ON` |
| --- | ---: | ---: |
| Наблюдений / канонических матчей с судьёй | `26 599` / `13 140` | `26 599` / `13 140` |
| Глобальных ID судей → кластеров (мульти-источниковых) | `2 583` → `2 131` (`391`) | `2 583` → `2 131` (`391`) |
| Принятых глобальных рёбер (`canonical_match_referee`) | `452` | `452` |
| Прикреплённых match-scoped (ESPN/FBref/FotMob без `referee_id`) | `8 231` | `8 231` |
| Изолированных match-scoped (standalone provisional) | `1 669` | `1 669` |
| TM `transfermarkt_referee_aggregates`: привязано / standalone provisional | `0` / `799` | `0` / `799` |
| Пар тёзок (`homonym_pairs_kept_separate`) удержано раздельно | **`116`** | **`116`** |
| Кандидатов «имя без матча» отправлено в `review_item` | **`1 256`** | **`1 256`** |
| Авто-слияний «по одному имени без матча» | **`0`** | **`0`** |
| Replay против сохранённого состояния (все 14 таблиц) | **`0` изменений** | **`0` изменений** |

Почему TM `transfermarkt_referee_aggregates` под `Reep ON` дал `0` авто-привязок: из `799` TM-судей только `5` имеют Reep-мост на FotMob-судью из текущего среза, и ни у одного не подтвердилось пересечение `(canonical_competition_id, canonical_season_key)` — все `799` безопасно оставлены `provisional` (правило «без подтверждённого матча/сезона не склеивать»).

В ходе Pass 1 выявлены 3 испанские пары с расхождением второй (материнской) фамилии (`0,7585–0,8081`: `José Antonio Sánchez Villalobos` vs `Antonio Sanchez Sanchez`, `José María Sánchez Santos` vs `José María Sánchez Martínez`, `Manuel Ángel Pérez Lima` vs `Manuel Angel Perez Hernandez`). Базовый порог сходства имени судьи поднят с `0,72` до **`0,85`** (при сохранении правил точного совпадения фамилии и инициала) — все 3 пары ушли в `review_item`.

## 3. Тренеры (`mgr_`), интервалы TM и строгая связка «игрок ↔ тренер»

| Метрика | `Reep OFF` | `Reep ON` |
| --- | ---: | ---: |
| Наблюдений / пар `(canonical_match, team)` | `35 775` / `25 126` | `35 775` / `25 126` |
| Глобальных ID тренеров → кластеров (мульти-источниковых) | `1 470` → `997` (`473`) | `1 470` → `997` (`473`) |
| Прикреплённых match-scoped (WhoScored/FBref) / standalone | `2 727` / `2 228` | `2 727` / `2 228` |
| TM `coach_stints`: уникальных тренеров / склеено (`interim`) | `972` / **`368`** (`22`) | `972` / **`369`** (`22`) |
| TM `coach_stints`: standalone provisional / в review | `604` / `13` | `603` / `12` |
| Связки «игрок ↔ тренер» с **подтверждённой non-Jan1 DOB** | **`1`** | **`1`** |
| Связки «игрок ↔ тренер» **без подтверждённой DOB** (авто) | **`0`** | **`0`** |
| Кандидатов «игрок ↔ тренер» без подтверждённой DOB в `review_item` | **`20`** | **`20`** |
| Конфликтов подтверждённой DOB («игрок ↔ тренер», вето) | **`1`** | **`1`** |
| Нарушений `cannot_link` (главный тренер хозяев vs гостей) | **`0`** | **`0`** |
| Слияний пространств `transfermarkt.coach_id` и `player_id` | **`0`** | **`0`** |
| Replay против сохранённого состояния (все 14 таблиц) | **`0` изменений** | **`0` изменений** |

- **Единственная принятая связка «игрок ↔ тренер»:** `Ian Henderson` (`mgr_` ↔ `plr_`, `confirmed_dob = 1985-01-24`, `fotmob.birth_date` с обеих сторон, `name_sim = 1,0`, `explicit_source_bridge = true`, отдельные сущности разных ролей).
- **Пойманный конфликт DOB (вето):** `Aaron Ramsey` — тренер `1990-12-26` vs игрок `2003-01-21` (`player_manager_dob_conflict`).
- **20 тёзок без подтверждённой DOB тренера** (в т. ч. `Ronald Koeman` vs `Ronald Koeman Jr.`, `Gary O'Neil`, `Marco Silva`, `Niko Kovač`, `Gonzalo García`, `Sergio Gómez`, `Scott Davies`) удержаны в `review_item` (`player_manager_missing_confirmed_dob`).
- **Эмпирическое подтверждение несовместимости пространств ID Transfermarkt** (внесено в `source_key_inventory.yaml`): `coach_id=8778` (`Roberth Björknesjö`) ≠ `player_id=8778` (`Emanuele Pettineo`), `coach_id=25520` (`Georg Saringer`) ≠ `player_id=25520` (`Remko Pasveer`).

## 4. Стадионы (`ven_`)

| Метрика | Значение (`Reep OFF` = `Reep ON`) |
| --- | ---: |
| Наблюдений / канонических матчей со стадионом | `26 755` / `14 154` |
| Глобальных ID стадионов → кластеров (мульти-источниковых) | `1 428` → `1 042` (`386`) |
| Прикреплённых match-scoped (FotMob/WhoScored/FBref) / standalone | `4 764` / `3 117` |
| Пар стадионов с одинаковым именем, удержанных раздельно | **`156`** |
| Нейтральных матчей в текущем срезе P1 (`is_neutral_venue=true`) | `0` *(правило покрыто unit-тестом)* |
| Вето: `geo_conflict` / `ambiguous_cooccurrence` / `single_match_name_mismatch` / `city_conflict` / `capacity_conflict` / `low_sim_insufficient_matches` | `141` / `82` / `33` / `19` / **`8`** / **`3`** |
| Replay против сохранённого состояния (все 14 таблиц) | **`0` изменений** |

**Доработки по результатам Pass 1 и Pass 2 (регрессионные тесты добавлены):**
1. **Разные арены в одном городе (1–5 км при `name_sim < 0,60`)** — добавлено жёсткое гео-вето: отсечены `Eilenriedestadion` ↔ `Heinz-von-Heiden-Arena` (`3,39 км`, `sim=0,4848`) и `Sportcomplex Zoudenbalch` ↔ `Stadion Galgenwaard` (`2,13 км`, `sim=0,2698`), при сохранении GPS-джиттера одноимённых стадионов (`Tüpraş Stadyumu`, `4,7 км`, `sim=1,0`).
2. **2-матчевые совпадения без GPS и с низким сходством названий (`< 0,50`)** — повышен порог до `≥ 3` общих матчей (либо `2` матча при `sim ≥ 0,50` / `GPS ≤ 1,0 км`): отсечены `Cepheus Park Randers` ↔ `Vejlby Stadion` (`sim=0,2353`) и `Air Albania Stadium` ↔ `Arena Egnatia` (`sim=0,4375`).
3. **Расхождение вместимости (≥ 1,8× при `name_sim < 0,65`)** — Pass 2 поймал ошибку upstream в SofaScore (`venue_id=29576`, `Franz-Kremer-Stadion`, вместимость `5 457`, записанная на координаты `Südstadion`, `11 748`, `dist=0,008 км`). Добавлено вето `venue_capacity_conflict`, отсекшее все **8** матчей этой пары.

## 5. Инварианты и очереди разбора (`review_item`, `Reep OFF`)

| Инвариант | Значение |
| --- | ---: |
| Активных утверждений (`source_ref_current`) | `133 541` |
| Покрытие `decision_id` и `evidence` | **`100,00%`** (`133 541 / 133 541`) |
| Авто-склеек «игрок ↔ тренер» без подтверждённой DOB | **`0`** |
| Загрязнения ролей (`plr_` / `mgr_` / `ref_` / `ven_`) | **`0`** |
| Конфлации `transfermarkt.coach_id` ↔ `player_id` | **`0`** |
| Кросс-матчевых авто-слияний судей только по имени | **`0`** |
| Нарушений дублей внутри источника / сломанных редиректов / переиспользованных ID | **`0 / 0 / 0`** |
| Replay против сохранённого состояния (все 14 таблиц) | **`0` изменений (`true`)** |

## 6. Двойной слепой стратифицированный аудит (без подсказок Reep)

Экспорт выполнен строго из `Reep OFF` (`0` вхождений `reep_match` / `reep_id` / `reep_relation` / `reep_release_id`, `reep_disabled = true` на **`3 456 / 3 456`** строках).
- **Pass 1 (`model_a_verdict`):** структурная проверка и ручной разбор краевых случаев (итерации 1 → 2 устранили 4 ложные склейки стадионов и 3 неоднозначные испанские пары судей).
- **Pass 2 (`model_b_verdict`):** независимый чистый read-only агент по слепым копиям `blind_for_pass2/` (итерация 2 поймала `Südstadion ↔ Franz-Kremer-Stadion`; после добавления `venue_capacity_conflict` повторный аудит дал **`PASS`, `0` подтверждённых ошибок на `3 456` строках**).

| Страта / проверка | Всего авто-линков | Проверено | Ошибок | Точность | 95% LCB (Клоппер–Пирсон) | Статус |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `referee:top_leagues` | `881` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `referee:lower_leagues` | `725` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `venue:top_leagues` | `668` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `venue:lower_leagues` | `448` | `448` | **`0`** | `100,00%` | `99,3335%` | `REPORT_ONLY_SMALL_STRATUM` |
| `manager:top_leagues` | `418` | `418` | **`0`** | `100,00%` | `99,2859%` | `REPORT_ONLY_SMALL_STRATUM` |
| `manager:lower_leagues` | `421` | `421` | **`0`** | `100,00%` | `99,2910%` | `REPORT_ONLY_SMALL_STRATUM` |
| `tm_coach_stints` | `368` | `368` | **`0`** | `100,00%` | `99,1892%` | `REPORT_ONLY_SMALL_STRATUM` |
| `player_manager_links` | `1` | `1` | **`0`** | `100,00%` | `5,0000%` | `REPORT_ONLY_SMALL_STRATUM` |
| **Всего** | — | **`3 456`** | **`0`** | **`100,00%`** | — | **3/3 применимых гейтов PASS** |

*(Страты `youth_reserves` и `women` не содержат достаточного числа межсорсовых авто-линков в текущем срезе до переключения FotMob; `owner_spot_check.csv` содержит `141` случайную строку.)*

## 7. Повторный прогон после переключения FotMob (`27.12.2026 00:35 МСК`)

```bash
# 1. Обновить срезы и состояния P1 -> P2 -> P3 (см. p3-asymmetric-report.md)
# 2. Переснять свежий read-only срез P4a:
PYTHONPATH=. /tmp/dpf-venv-test/bin/python -m identity.p4a_extract \
  --p3-db /root/data-platform-football/.local/tasks/2886-identity-p3/state/identity_p3_tm_reep_off.duckdb \
  --out-dir /root/data-platform-football/.local/tasks/2890-identity-p4a/input_slice_post_fotmob \
  --run-id p4a_live_slice_post_fotmob
# 3. Запустить .local/tasks/2890-identity-p4a/run_p4a_audit.py с обновлённым SLICE_DIR
```
