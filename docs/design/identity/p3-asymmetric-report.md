# Отчёт P3 слоя идентификации: ClubElo и игроки Transfermarkt (`#2886`, эпик `#2883`)

> Дата среза: `26.12.2026 20:24 МСК` (**до** планового переключения FotMob `27.12.2026 00:35 МСК`; активный слот `ops.fotmob_reader_state = 'a'`, `revision = 1`).
> Режим: **100% офлайн** поверх состояний P1 (`f8209b1dd`) и P2 (`475585450`) в DuckDB (`memory_limit=4GB`, `threads=4`), Splink `5.0.0` (Fellegi–Sunter + term-frequency + EM), чтение живого Серебра строго read-only (`trino-ro.sh`).
> Боевой сервер, `iceberg.identity.*`, `silver.xref_*`, `gold.*`, образ Airflow и `scrapers/base/**` не затронуты.

## 1. Состав входного среза и ресурсы

| Параметр | Значение |
| --- | ---: |
| ClubElo: `clubelo_club` / `clubelo_club_match` / `clubelo_result` | `2 131` / `21 315` / `2 160` |
| Transfermarkt: `tm_editions` | `25 797` |
| Transfermarkt (в области среза): `tm_players` / `tm_squad_memberships` / `tm_transfer_events` | `15 510` / `45 656` / `65 016` |
| Обогащение роста P2 (`sofascore`, `fotmob`, `whoscored`) | `55 888` строк (`23 271` уникальных ключей в памяти) |
| Канонических кластеров игроков P2 (`Reep OFF` / `Reep ON`) | `16 862` / `16 824` |
| FotMob `post_switchover` | `false` (`26.12.2026 20:24 МСК` < `27.12.2026 00:35 МСК`) |
| Пиковая память процесса (RSS) | **`1 107,8 MB`** (бюджет P0: `4 GB`) |

**Ключевая находка по данным ClubElo (подтверждена в живом Trino):**
- В `clubelo_club_match.ft` счёт всегда записан в ориентации **`self_goals - opp_goals`** даже при `venue = 'A'` (например, `Sevilla` в гостях у `realmadrid`: `clubelo_club_match.ft = '1-4'`, тогда как `clubelo_result.ft = '4-1'`). Разбор в `identity/clubelo.py` учитывает эту ориентацию и дедуплицирует пересечения между таблицами (отдавая приоритет `clubelo_result`).

## 2. ClubElo: подписи матчей и карантин `~CC:Name`

| Метрика | Значение |
| --- | ---: |
| Клубов обработано (включая slugless-соперников из матчей) | `3 143` (`425` склеено + `2 718` standalone provisional) |
| Провизорных клубов `~CC:Name` встречено | `1 038` |
| — оставлено в карантине (`status='provisional'`) | **`1 026`** |
| — промоутировано строго по `≥ 3` подтверждённым матчам | **`12`** |
| — авто-слито по одному имени (`~CC:Name` или обычный клуб) | **`0`** |
| Склеено матчей ClubElo с `canonical_match` | **`3 285`** (`0` неоднозначных пропущено в финальной привязке) |
| Рёбер ClubElo к игрокам / нарушений пол–возраст / дублей источника | **`0 / 0 / 0`** |
| Покрытие `decision_id` и `evidence` | **`100,00%`** (`0` пропусков) |
| Время прогона / Replay (все 14 таблиц) | `119,3 s` / **`0` изменений (`true`)** |

**Все 12 промоутированных `~CC:Name` клубов** (подтверждены строго против уже склеенных канонических соперников, от `3` до `10` матчей):
`~FRA:Boulogne → Boulogne` (`6`), `~FRO:Klaksvik → Klaksvíkar Ítróttarfelag` (`4`), `~GER:Duisburg → MSV Duisburg` (`4`), `~GER:Münster → Preußen Münster` (`10`), `~GER:Regensburg → Jahn Regensburg` (`3`), `~GER:Viktoria Köln → Viktoria Köln 1904` (`4`), `~GER:Wehen → Wehen Wiesbaden` (`3`), `~IRL:Shamrock → Shamrock Rovers` (`6`), `~ISL:Vikingur → Víkingur Reykjavík` (`5`), `~ITA:Bari → Bari` (`6`), `~ITA:Reggiana → Reggiana` (`4`), `~ROU:Universitatea Cluj → FC Universitatea Cluj` (`3`).

Очередь разбора `review_item` (`queue='clubelo'`): `same_source_duplicate_id = 175`, `clubelo_insufficient_match_signatures = 173`.

## 3. Transfermarkt-игроки: интервалы, Splink 5.0.0 и абляция Reep v1

| Метрика | `Reep OFF` | `Reep ON` | Дельта |
| --- | ---: | ---: | ---: |
| Время выполнения (полный прогон) | `235,5 s` | `257,2 s` | `+21,7 s` |
| Пиковая память (RSS) | `1 052,8 MB` | `1 107,8 MB` | `+55,0 MB` |
| Принято склеек игроков TM (`plr_`) | **`12 145`** | **`12 235`** | **`+90`** |
| — Stage 1 (`squad_bipartite`, венгерский алгоритм + интервалы) | `10 269` | `10 303` | `+34` |
| — Stage 2 (`splink_tail`, Fellegi–Sunter + TF + EM) | **`1 876`** | **`1 932`** | **`+56`** |
| — Уровень `A` / `B` | `9 254 / 2 891` | `9 287 / 2 948` | `+33 / +57` |
| Интервалов аренды (`loan`) / сохранённых родительских (`parent_club_during_loan`) | `1 447` / `606` (в принятых) | — | без затирания |
| Кандидатов Splink (версия `splink-fellegi-sunter-v1`, `splink 5.0.0`) | `3 382` (`2` EM-сессии) | `3 277` (`2` EM-сессии) | `-105` |
| Мин. вероятность / мин. `margin` в принятом хвосте Splink | `0,995358` / `0,157578` | — | пороги `0,995 / 0,15` |
| В очереди `review_item` (новые маршрутизации) | `869` | `779` | **`-90`** |
| Отклонено жёсткими вето | `1 568` | `1 506` | `0` обходов вето |
| Найдено дублей внутри TM (`same_source_duplicate_id`) | `20` | `20` | `0` авто-слияний |
| Replay против сохранённого состояния (все 14 таблиц) | **`0` изменений** | **`0` изменений** | — |

## 4. Сверка с локальным `FPL-ID-Map` (не в Git, не в озере — I5)

| Режим | Пара | Проверено | Совпало | Расхождений | Recall (общих в срезе) |
| --- | --- | ---: | ---: | ---: | ---: |
| `Reep OFF` | `TM ↔ WS` | `986` | `970` (`98,38%`) | `16` | `970 / 1 026 (94,54%)` |
| `Reep OFF` | `TM ↔ FB` | `1 020` | `1 012` (`99,22%`) | `8` | `1 012 / 1 207 (83,84%)` |
| `Reep ON` | `TM ↔ WS` | `991` | `975` (`98,39%`) | `16` | `975 / 1 026 (95,03%)` |
| `Reep ON` | `TM ↔ FB` | `1 029` | `1 021` (`99,22%`) | `8` | `1 021 / 1 207 (84,59%)` |

Все **24 расхождения (16/16 `TM ↔ WS` и 8/8 `TM ↔ FB`)** проверены вручную по живому Серебру (`whoscored_player_profiles` и `fbref_player_season_stats`) — **24 из 24 оказались ошибками самой карты `FPL-ID-Map`** (реальная точность на проверенной выборке **100,00%**):
- **16/16 `TM ↔ WS`**: все наши WhoScored ID совпадают с TM по полному имени и точной дате рождения (`Conor McManus`, `Emersonn`, `Sverre Nypan`, `Malick Yalcouyé`, `Finlay Herrick`, `Alfie Brooks`, `Jesse Derry`, `Archie Whitehall`, `Robinio Vaz`, `Will Wright`, `Kian McMahon-Brown`, `Alfie Cresswell`, `Lamin Sillah`, `Jaydon Jones`, `Mor Talla Ndiaye`, `Ollie Shield`); ни один из ID из `FPL-ID-Map` в Серебре WhoScored не найден.
- **8/8 `TM ↔ FB`**: `5` совпадают с уже доказанными в P2 ошибками карты (`Harvey Elliott`, `Enzo Le Fée`, `Hjalmar Ekdal` vs брат `Albin Ekdal`, `Max Alleyne`, `Chemsdine Talbi` vs `Noah Sadiki`); `3` новых подтверждены в живом FBref (`Rhys Bennett` `e4588897` Fleetwood Town 2003, `Roman Dixon` `6fba4dba` Walsall 2004, `Kamari Doyle` `3a904f11` Leicester City 2005 vs старый `65983e4d` `Kami Doyle` Southampton).

## 5. Двойной слепой стратифицированный аудит (без подсказок Reep)

Экспорт выполнен строго из `Reep OFF` (`0` вхождений `reep_match` / `reep_id` во всех 7 CSV, `reep_disabled = true` на `3 228 / 3 228` строках).
- **Pass 1 (`model_a_verdict`):** структурная проверка свидетельств по `3 228` строкам → **`0` ошибок**.
- **Pass 2 (`model_b_verdict`):** независимый чистый read-only агент по слепым копиям `blind_for_pass2/` (без вердиктов Pass 1 и без Reep) → **`PASS (7/7 файлов)`, `0` подтверждённых ошибок**.

| Страта / проверка | Всего авто-линков | Проверено | Ошибок | Точность | 95% LCB (Клоппер–Пирсон) | Статус |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `clubelo:matches` | `3 285` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `tm_player:top_leagues` | `6 413` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `tm_player:lower_leagues` | `5 543` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `tm_player:splink_tail` | `1 876` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `clubelo:clubs` | `425` | `425` | **`0`** | `100,00%` | `99,2976%` | `REPORT_ONLY_SMALL_STRATUM` |
| `tm_player:youth_reserves` | `203` | `203` | **`0`** | `100,00%` | `98,5351%` | `REPORT_ONLY_SMALL_STRATUM` |
| `tm_player:loans` (целевой поднабор) | `1 447` | `200` | **`0`** | `100,00%` | `98,5133%` | целевая проверка аренд (`gated=false`) |
| **Всего** | — | **`3 228`** | **`0`** | **`100,00%`** | — | **4/4 применимых гейтов PASS** |

Примечание Pass 2 по гигиене отображения: на `77` строках, где якорем выступал FBref, в `right_label` отображался 8-символьный hex ID вместо имени. Все `77 / 77` строк дополнительно сверены по `lineups.parquet` (P2) — `0` пропусков, точные совпадения имён (например, `Michel Ludwig`, `Kiton Ekoli`, `Kyanno Silva`, `Emmanuel van de Blaak`, `Matheos Tsigkas ↔ Matthaios Tsigkas`).

Подтверждённые сложные кейсы внутри слепой выборки Pass 2:
- `Hélder Ferreira ↔ Helder Castro` (`splink_tail`, `p=0,999649`), `Latif Ouedraogo ↔ Wedtoin Ouedraogo` (`splink_tail`, `p=0,997475`), `Peter Ouaneh ↔ Peter Quaneh` (`splink_tail`, OCR typo `O/Q`), `Nikolay Obolskiy ↔ Nikolai Óbolo`, `Blessing Makanda` (двойное гражданство `ANG/GER`), `Fabrício Garcia ↔ Fabrício Andrade`, `Unax Ayo ↔ Unax Larrañaga`.
- ClubElo: `Lincoln → Lincoln Red Imps` (отдельно от `LincolnCity → Lincoln City`), `RedStar → Red Star FC 93` (отдельно от `CrvenaZvezda → Red Star Belgrade`), `rc-celta-b → RC Celta Fortuna`.

## 6. Инварианты и очередь разбора (`review_item`, `Reep OFF`)

| Инвариант | Результат |
| --- | ---: |
| Активных утверждений TM (`source_ref_current`) | `15 510` (`12 145` привязано к `plr_`) |
| Конфликтов подтверждённых DOB в авто-линках | **`0`** |
| Нарушений пола / дублей внутри TM | **`0 / 0`** |
| Пропущенных `decision_id` / `evidence` | **`0 / 0`** (`100%` покрытие) |
| Сломанных редиректов / переиспользованных ID | **`0 / 0`** |
| `opta_id` как канонический ID игрока | **`0`** |
| Replay против сохранённого состояния (все 14 таблиц) | **`0` изменений (`true`)** |

Ключевые причины в `review_item` (`queue='player'`): `confirmed_dob_conflict` (`1 027`), `cannot_link_same_match` (`275`), `nationality_conflict` (`225`), `height_conflict` (`202`), `low_candidate_margin` (`186`), `brother_first_name_conflict` (`144`), `insufficient_corroboration` (`100`), `borderline_lineup_score` (`97`), `same_source_duplicate_id` (`96`), `missing_confirmed_dob` (`89`), `tail_nationality_mismatch` (`80`), `dob_day_month_transposition` (`62`), `splink_tail_review` (`26`), `splink_low_probability` (`9`), `dob_placeholder_jan1` (`2`).

## 7. Повторный прогон после переключения FotMob (`27.12.2026 00:35 МСК`)

```bash
# 1. Обновить срезы/состояния P1 и P2 (см. p1-backbone-report.md и p2-players-report.md)
# 2. Переснять свежий срез P3:
PYTHONPATH=. /tmp/dpf-venv-test/bin/python -m identity.asymmetric_extract \
  --p1-db /root/data-platform-football/.local/tasks/2885-identity-p1/state/identity_p1.duckdb \
  --p2-db /root/data-platform-football/.local/tasks/2887-identity-p2/state/identity_p2_reep_off.duckdb \
  --p2-slice-dir /root/data-platform-football/.local/tasks/2887-identity-p2/input_slice_post_fotmob \
  --out-dir /root/data-platform-football/.local/tasks/2886-identity-p3/input_slice_post_fotmob \
  --run-id p3_live_slice_post_fotmob \
  --fpl-csv /root/data-platform-football/.local/tasks/2884-identity-p0/local_benchmarks/fpl_id_map/Master.csv
# 3. Запустить .local/tasks/2886-identity-p3/run_p3_audit.py с обновлённым SLICE_DIR
```
