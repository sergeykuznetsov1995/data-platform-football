# Отчёт P1 верхнего каркаса `iceberg.identity.*` (`#2885`, эпик `#2883`)

> Дата среза: `26.12.2026 16:26 МСК` (**до** планового переключения FotMob на полную историю `27.12.2026 00:35 МСК`).
> Режим: офлайн Python + DuckDB (`memory_limit=4GB`, `threads=4`, `preserve_insertion_order=false`), чтение живого Серебра строго read-only (`trino-ro.sh`).
> Боевой сервер, `iceberg.identity.*`, `silver.xref_*`, `gold.*`, образ Airflow и `scrapers/base/**` не затронуты.

## 1. Состав входного среза и split-сезоны

| Параметр | Значение |
| --- | ---: |
| Источники | `sofascore`, `fotmob`, `whoscored`, `espn`, `fbref` + клубы и турниры `transfermarkt` |
| Турниры (записей источников → канонических кластеров) | `126 → 43` |
| Сезоны / фазы (`season_phase`) | `610` записей → `452` сезона / `465` фаз |
| Команды / клубы | `3 644` записей → `2 120` команд (`tem_`) / `1 853` родительских клубов (`clb_`) |
| Матчи | `29 706` записей → `15 328` канонических матчей (`mch_`) |
| Reep v1 (raw CC0 `2026-12-18.1`, SHA-256 проверен) | `4 085 247` мостов (`75` турниров, `2 318` команд, `14 039` матчей в области среза) |
| FotMob `post_switchover` | `false` (`26.12.2026 16:26 МСК` < `27.12.2026 00:35 МСК`) |

Split-сезоны FotMob (`2025 - Apertura/Clausura`, `2026 - Apertura/Clausura`, `2010-11..2013-14 Apertura/Clausura/Inicial/Final`) корректно разложены в отдельные строки `season_phase` (`phase_order=1/2`) под общим родительским `season_entity_id`.

## 2. Абляция Reep v1 (анти-утечка)

| Метрика | Reep `OFF` | Reep `ON` | Дельта |
| --- | ---: | ---: | ---: |
| Принятые межсорсовые пары (`candidate_pair`) | `14 976` | `15 985` | `+1 009` |
| Подтверждённые пары команд (`tem_`) | `1 377` | `1 524` | `+147` |
| Итераций цикла «команды ↔ матчи» | `2` | `4` | `+2` |
| Кластеров команд / матчей | `2 267 / 16 190` | `2 120 / 15 328` | `-147 / -862` |
| Покрытие клубов топ-7 (≥ 2 матчевых источников) | **`160/160 (100,00%)`** | **`160/160 (100,00%)`** | `0,00%` |
| Покрытие клубов топ-7 (с Transfermarkt) | `147/160 (91,87%)` | **`158/160 (98,75%)`** | `+6,88%` |
| Очередь разбора (`review_item`) | `482` | `481` | `-1` |
| Время прогона (Python + DuckDB) | `175,4 s` | `198,6 s` | пиковый RSS `2,31 GB` |

Распределение принятых пар с Reep `ON` по уровням уверенности:
- `competition`: `A = 2`, `B = 81`
- `team`: `A = 425`, `B = 1 099`
- `match`: `A = 127`, `B = 14 251`

## 3. Покрытие клубов топ-дивизионов (цель ≥ 95%)

| Лига (якорь: SofaScore) | Клубов в срезе | ≥ 2 источников | С Transfermarkt |
| --- | ---: | ---: | ---: |
| `ENG-Premier League` | `23` | `23 (100,0%)` | `23 (100,0%)` |
| `ESP-La Liga` | `23` | `23 (100,0%)` | `23 (100,0%)` |
| `GER-Bundesliga` | `21` | `21 (100,0%)` | `21 (100,0%)` |
| `ITA-Serie A` | `23` | `23 (100,0%)` | `23 (100,0%)` |
| `FRA-Ligue 1` | `23` | `23 (100,0%)` | `23 (100,0%)` |
| `NED-Eredivisie` | `26` | `26 (100,0%)` | `26 (100,0%)` |
| `POR-Primeira Liga` | `21` | `21 (100,0%)` | `19 (90,48%)` |
| **Итого топ-7** | **`160`** | **`160 (100,00%)`** | **`158 (98,75%)`** |

## 4. Двойной независимый стратифицированный аудит (без подсказки Reep)

Выполнены два независимых прохода на выборках **без подсказок Reep**:
- **Pass 1 (`model_a_verdict`):** структурный проверяющий (даты `UTC ± 1 день`, счёт, сырые названия).
- **Pass 2 (`model_b_verdict`):** отдельный read-only агент на слепых CSV-копиях (`blind_for_pass2/`, без колонок `model_a_verdict` и `evidence_summary`).

| Сущность : страта | Всего авто-линков | Проверено | Ошибок | Точность | 95% LCB (Клоппер–Пирсон) | Статус |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `match:top_leagues` | `6 922` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `match:lower_leagues` | `6 594` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `team:top_leagues` | `1 295` | `600` | **`0`** | `100,00%` | **`99,5020%`** | **`GATE_PASS`** |
| `competition:top_leagues` | `49` | `49` | **`0`** | `100,00%` | `94,0694%` | `REPORT_ONLY_SMALL_STRATUM` |
| `competition:lower_leagues` | `33` | `33` | **`0`** | `100,00%` | `91,3219%` | `REPORT_ONLY_SMALL_STRATUM` |
| `competition:youth_reserves` | `1` | `1` | **`0`** | `100,00%` | `5,0000%` | `REPORT_ONLY_SMALL_STRATUM` |
| `team:lower_leagues` | `63` | `63` | **`0`** | `100,00%` | `95,3562%` | `REPORT_ONLY_SMALL_STRATUM` |
| `team:youth_reserves` | `19` | `19` | **`0`** | `100,00%` | `85,4131%` | `REPORT_ONLY_SMALL_STRATUM` |
| `match:edge_cases` | `1 573` | `300` | **`0`** | `100,00%` | `99,0064%` | `REPORT_ONLY_EDGE_CASES` |
| **Всего** | — | **`2 265`** | **`0`** | **`100,00%`** | — | **3/3 применимых гейтов PASS** |

Подтверждённые сложные кейсы внутри чистой выборки Pass 2:
- `Red Star Belgrade ↔ FK Crvena Zvezda` (отдельно от французского `Red Star FC 93`), `KuPS Kuopio ↔ Kuopion Palloseura`, `Deportivo ↔ Deportivo de A Coruña`, `Racing Santander ↔ Real Racing Club`, `CSU Craiova ↔ Universitatea Craiova`, `Hapoel Be'er ↔ Hapoel Beer Sheva`, `AVS ↔ AVS - Futebol SAD`.
- Молодёжные и дубли (0 смешений с основой): `Celta de Vigo B ↔ Celta Fortuna`, `Real Sociedad II ↔ Real Sociedad B`, `VfB Stuttgart II ↔ VfB Stuttgart II U21`, `Hoffenheim II ↔ TSG Hoffenheim II U23`, `Jong Ajax/PSV/AZ/Utrecht`.
- Все 1 500 проверенных матчей (`top_leagues`, `lower_leagues`, `edge_cases`): `0 дней` разницы дат, `100%` совпадение счёта и статуса (включая 23 матча с серией пенальти), `0` перевёрнутых дом/гости без нейтрального поля.
- Найдено замечание к стратификации после Pass 2: взрослый голландский клуб `Willem II` попадал под regex `II` (`reserve`). Исправлено в `identity/backbone_models.py` (`_NON_RESERVE_II_CLUBS`) и закрыто unit-тестом.
- Женские турниры: в срезе `26.12.2026` (до переключения FotMob) в Silver FotMob присутствуют только `2026/2027` (`9134` NWSL = 139, `9906` Liga MX Femenil = 9), без парного пересечения с остальными источниками. Полный замер страты `women` и `youth_reserves` выполняется повторным прогоном после переключения FotMob `27.12.2026 00:35 МСК`.

## 5. Инварианты, replay и первый недельный замер стабильности ID

| Проверка | Результат |
| --- | --- |
| Активных связей (`source_ref_current`) | `38 112` |
| Покрытие `decision_id` (`decision_log`) | **`38 112 / 38 112 (100,00%)`** |
| Покрытие `evidence` | **`38 112 / 38 112 (100,00%)`** |
| Нарушения пол / возраст / уровень команды | **`0`** |
| Нарушения дублей внутри источника | **`0`** |
| Сломанные цепочки редиректов / переиспользованные ID | **`0 / 0`** |
| Replay против сохранённого состояния (все 14 таблиц) | **`0` изменений (`replay_zero_diff = true`)** |
| Недельная стабильность ID (`2026-12-19 → 2026-12-26`) | **`37 912` точных + `3` redirect / `37 915` (`100,00%`, exact `99,9921%`, `0` drift, `0` reuse)** |

## 6. Разбивка очереди разбора (`review_item = 481`)

| Очередь | Причина | Кол-во |
| --- | --- | ---: |
| `club_team` | `insufficient_match_signatures` (`< 3` матчей) | `310` |
| `club_team` | `reep_bridge_conflict` (отклонённый конфликтный Reep) | `102` |
| `competition` | `ambiguous_competition_name` | `24` |
| `match` | `score_mismatch_in_window` | `21` |
| `competition` | `same_source_duplicate_id` | `19` |
| `club_team` | `ambiguous_club_name` | `4` |
| `match` | `status_conflict_in_window` | `1` |

## 7. Повторный прогон после переключения FotMob (`27.12.2026 00:35 МСК`)

```bash
PYTHONPATH=. /tmp/dpf-venv-test/bin/python -m identity.backbone_extract \
  --out-dir /root/data-platform-football/.local/tasks/2885-identity-p1/input_slice_post_fotmob \
  --run-id p1_live_slice_post_fotmob
```

Затем обновить `SLICE_DIR` и перезапустить `.local/tasks/2885-identity-p1/run_p1_audit.py`.
