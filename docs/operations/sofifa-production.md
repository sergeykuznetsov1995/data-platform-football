# Паспорт и эксплуатация `sofifa-v2` Bronze (`sofifa-airflow`)

Актуальный эксплуатационный паспорт изолированного контура **SoFIFA v2 Bronze**
(эпик `#2868`, Волна 3, целевая раскладка `#2882`).
Живое состояние, активный `prod_sha`, статус canary и разрешения владельца всегда
сверяются по `/root/handoffs/sofifa-latest.md`.
Детали рецепта — в [deploy/sofifa/README.md](../../deploy/sofifa/README.md).

---

## 1. Где контур (footprint)

| Компонент | Расположение / имя | Назначение |
| --- | --- | --- |
| Compose-проект | `sofifa-airflow` ([airflow.compose.yaml](../../deploy/sofifa/airflow.compose.yaml)) | Изолированный Airflow-контур SoFIFA v2 (ничего SoFIFA v2 в общем стеке) |
| Контейнеры | `sofifa-airflow-metadb`, `sofifa-airflow-scheduler`, `sofifa-airflow-webserver` (профиль `ui`, `127.0.0.1:8086`) | Своя Postgres metadb (`sofifa_airflow_pgdata`), LocalExecutor scheduler, опциональный UI |
| Сети | `default` + внешняя `dp-storage` | `default` изолирует metadb; `dp-storage` даёт доступ только к `lakekeeper:8181` и `seaweedfs:8333` (`dp-backend` не подключается) |
| Замороженные релизы (ro) | `/opt/sofifa/releases/release-<sha8>` | Неизменяемая копия кода, монтируются `dags`, `deploy/sofifa/.airflowignore`, `scrapers`, `scripts`, `configs` |
| Живое состояние (rw, uid `50000`) | `/var/lib/dpf/sofifa/{logs,raw,checkpoints}` | Логи задач, неизменяемый content-addressed raw store, атомарные чекпоинты |
| Конфигурация | `/etc/data-platform/sofifa.env` (шаблон: [sofifa.env.example](../../deploy/sofifa/sofifa.env.example)) | Ключи `SOFIFA_*`, права `0600`, первый `--env-file` — `/etc/data-platform/platform.env` |
| DAG сбора | [`dag_ingest_sofifa_v2`](../../dags/dag_ingest_sofifa_v2.py) | Единственный DAG в DagBag (`.airflowignore` — точное RE2-дополнение); `is_paused_upon_creation=True`, `retries=0`, `catchup=False`, `max_active_runs=1` |
| CLI-раннер | [`run_sofifa_v2_scraper.py`](../../dags/scripts/run_sofifa_v2_scraper.py) | Режимы `collect`, `replay`, `verify-parity`, `--dry-run` |
| Контракты и writer | [`contracts.py`](../../scrapers/sofifa_v2/contracts.py), [`writer.py`](../../scrapers/sofifa_v2/writer.py) | 7 новых таблиц Bronze v2, партиция — строка `roster_id` (сохраняет ведущие нули, например `070002`) |
| Таблицы Bronze (`iceberg.bronze.`) | `sofifa_roster`, `sofifa_league`, `sofifa_player`, `sofifa_player_role`, `sofifa_player_changelog`, `sofifa_team`, `sofifa_squad` | `PARSER_VERSION = "sofifa-v2.2.0"`, 7 lineage-полей, completeness guard `0.9`, tier-merge `card > list` |

---

## 2. Неприкасаемые инварианты и границы

- **Raw-first (источник истины):** каждый валидный ответ сохраняется до разбора в `/var/lib/dpf/sofifa/raw` (`blobs/<sha256>.gz` + `manifests/` + `index/<roster_id>/`). Повторная сборка (`replay`) строит все 7 таблиц без единого сетевого запроса.
- **Zero-Trino Bronze:** контур не содержит `TRINO_HOST`, `TRINO_USER` или `TRINO_PASSWORD` (учётки `src_sofifa` нет). Запись идёт напрямую через `PyIcebergBronzeWriter` в Lakekeeper REST + SeaweedFS S3.
- **Zero-Proxy и одна браузерная дверь:** платного прокси и FlareSolverr нет. Первый живой запрос один раз открывает обычный браузер без протокола автоматизации, делает один щелчок и дальше ходит обычными запросами. Если дверь не открылась, сбор останавливается (`SoFIFATransportBlockedError`). Значения cookie не записываются. `trust_env = False`. Уже полученный блок (`403`, `429`, `503`, `cf-mitigated`, страница проверки) тоже останавливает сбор.
- **Охват (решение владельца 26.12.2026, W0.2):** только мужские клубные лиги и мужские сборные; женские турниры отвергаются планировщиком до запроса. Для актуального издания (`FC 27`) хранится 1 свежий ростер; для прошлых изданий — строго 1 финальный ростер на издание плюс журнал изменений игрока. Карточки собираются отдельным редким проходом (`--cadence deep`).
- **Нет `soccerdata`:** старый стек `scrapers/sofifa/`, `dags/dag_ingest_sofifa.py`, 6 старых таблиц Bronze и замороженный `dag_transform_sofifa_silver.py` не расширяются и не удаляются до Волны 4.3 (по отдельному разрешению владельца на удаление данных).
- **Пулы:** `dag_ingest_sofifa_v2` использует `ingest_scraper_pool` (`1` слот в своей metadb `sofifa-airflow-metadb`).

---

## 3. Первичная установка, выкат, откат и проверка за 2 минуты

> Выполняется **только** после явного разрешения владельца. Все команды `docker compose ... up` обязаны включать `--no-deps` (`SHARED-STACK-PROTOCOL.md`). Общий стек `data-platform` не трогается.

### Первичная подготовка хоста (один раз)

```bash
# 1. Каталоги по схеме #2882
install -d -m 0755 /etc/data-platform /opt/sofifa/releases
install -d -o 50000 -g 0 -m 0750 /var/lib/dpf/sofifa/logs /var/lib/dpf/sofifa/raw /var/lib/dpf/sofifa/checkpoints

# 2. Env-файл контура (заполнить SOFIFA_AIRFLOW_DB_PASSWORD свежим openssl rand -hex 24)
cp deploy/sofifa/sofifa.env.example /etc/data-platform/sofifa.env
chmod 0600 /etc/data-platform/sofifa.env

# 3. Заморозить проверенный релиз из master
bash deploy/sofifa/freeze_release.sh <full-git-sha>

# 4. Первый подъём сервисов по одному (строго с --no-deps)
REL=/opt/sofifa/releases/release-<sha8>
docker compose -p sofifa-airflow -f "$REL/deploy/sofifa/airflow.compose.yaml" \
  --env-file /etc/data-platform/platform.env --env-file /etc/data-platform/sofifa.env \
  up -d --no-deps airflow-metadb

docker compose -p sofifa-airflow -f "$REL/deploy/sofifa/airflow.compose.yaml" \
  --env-file /etc/data-platform/platform.env --env-file /etc/data-platform/sofifa.env \
  run --rm --no-deps airflow-init

# 5. Выкат scheduler и read-only приёмка (DAG остаётся на паузе!)
bash "$REL/deploy/sofifa/deploy.sh" "$REL"
bash "$REL/deploy/sofifa/postdeploy_checks.sh" "$REL"
```

### Обновление релиза и откат

```bash
# Обновление (код 4 = контур занят, ничего не изменено)
bash deploy/sofifa/freeze_release.sh <new-sha>
bash /opt/sofifa/releases/release-<new-sha8>/deploy/sofifa/deploy.sh /opt/sofifa/releases/release-<new-sha8>
bash /opt/sofifa/releases/release-<new-sha8>/deploy/sofifa/postdeploy_checks.sh

# Откат на предыдущее замороженное дерево
bash /opt/sofifa/releases/release-<old-sha8>/deploy/sofifa/deploy.sh /opt/sofifa/releases/release-<old-sha8>
bash /opt/sofifa/releases/release-<old-sha8>/deploy/sofifa/postdeploy_checks.sh
```

### Режим разового запуска по systemd-таймеру (Этап 3, 0 МБ RAM в простое)

Файлы `deploy/sofifa/oneshot.compose.yaml`, `run_oneshot.sh`, `dpf-sofifa-collect.{service,timer}`
заменяют круглосуточную пару `sofifa-airflow-scheduler` + `sofifa-airflow-metadb`.
Таймер `dpf-sofifa-collect.timer` (`Sun 05:20 UTC` / `08:20 МСК`) **остаётся выключенным**
до отдельного допуска расписания (Волна 4.1). Старый `airflow.compose.yaml` и том
`sofifa_airflow_pgdata` сохраняются для отката одной командой:
`bash deploy/watchdog/stage3_timers_cutover.sh --rollback --contour sofifa`.

### Проверка состояния за 2 минуты (read-only)

```bash
bash /opt/sofifa/releases/release-<sha8>/deploy/sofifa/postdeploy_checks.sh
docker exec sofifa-airflow-metadb psql -U airflow -d airflow -c \
  "SELECT dag_id, run_id, state, start_date, end_date FROM dag_run ORDER BY start_date DESC LIMIT 10;"
```

### Классификатор изменений перед доставкой

```bash
python3 deploy/sofifa/safe_auto_deliver_guard.py \
  --repo /root/data-platform-football --prod-sha <prod-sha> --target-sha origin/master --json
```

Коды возврата: `0` — `AUTO_SAFE` / `NO_SOURCE_CHANGES`, `10` — `NEEDS_OWNER` (смена схемы, `PARSER_VERSION`, compose/env/`.airflowignore`, расписания или утечка proxy/trino), `2` — ошибка аргументов или `git`.

---

## 4. Пробный запуск W3.2 (bounded canary, 1 мужская лига свежего ростера)

Выполняется **только после явного подтверждения владельца** на merge, запуск контура и live-запрос без платного прокси (например, `league_ids=13` — ENG-Premier League, актуальный ростер FC 27).

1. **Пробный запуск через CLI внутри `sofifa-airflow-scheduler` (или trigger `dag_ingest_sofifa_v2` с теми же параметрами):**

```bash
RUN_ID="canary_w32_lg13_$(date -u +%Y%m%dT%H%M%SZ)"
docker exec sofifa-airflow-scheduler /usr/local/bin/python /opt/airflow/dags/scripts/run_sofifa_v2_scraper.py \
  --action collect \
  --cadence list \
  --roster-mode current \
  --league-ids 13 \
  --include-changelogs false \
  --verify-parity true \
  --min-interval 6.0 \
  --jitter 2.0 \
  --run-id "$RUN_ID" \
  --output "/opt/airflow/logs/${RUN_ID}.json"
```

> **Дверь (решение владельца 27.12.2026):** canary открывает одну обычную браузерную дверь и останавливается, если она не открылась. Платный прокси и FlareSolverr не включаются. Факт остановки пишется в квитанцию.

2. **Проверка 100% воспроизводимости из сырья без сети (`replay` и `verify-parity`):**

```bash
docker exec sofifa-airflow-scheduler /usr/local/bin/python /opt/airflow/dags/scripts/run_sofifa_v2_scraper.py \
  --action verify-parity \
  --raw-root /opt/airflow/raw \
  --receipt "/opt/airflow/logs/${RUN_ID}.json" \
  --run-id "${RUN_ID}_parity" \
  --output "/opt/airflow/logs/${RUN_ID}_parity.json"
```

Ожидается: `status = "success"`, `failed = 0`, `replay_parity_verified = true`, `errors = []`.

3. **Физический readback из Trino (только чтение, с хоста через канонический клиент):**

```bash
/root/.claude/bin/trino-ro.sh "SELECT roster_id, count(*) AS cnt FROM iceberg.bronze.sofifa_roster GROUP BY 1 ORDER BY 1 DESC LIMIT 5"
/root/.claude/bin/trino-ro.sh "SELECT roster_id, count(*) AS leagues FROM iceberg.bronze.sofifa_league GROUP BY 1 ORDER BY 1 DESC LIMIT 5"
/root/.claude/bin/trino-ro.sh "SELECT roster_id, count(*) AS players, count(DISTINCT player_id) AS uniq_players, min(overall_rating) AS min_ovr, max(overall_rating) AS max_ovr FROM iceberg.bronze.sofifa_player GROUP BY 1 ORDER BY 1 DESC LIMIT 5"
/root/.claude/bin/trino-ro.sh "SELECT roster_id, count(*) AS roles FROM iceberg.bronze.sofifa_player_role GROUP BY 1 ORDER BY 1 DESC LIMIT 5"
```

4. **Проверка `0` записей в Trino:**
   - В `sofifa-airflow-scheduler` отсутствуют `TRINO_HOST`/`TRINO_USER`/`TRINO_PASSWORD` (`sofifa_clean_env_ok = 1`).
   - В `system.runtime.queries` за окно canary нет `INSERT`/`MERGE`/`DELETE`/`CREATE TABLE` с участием таблиц `sofifa_*` (за исключением readback SELECT выше).

5. **Проверка метрик покрытия (read-only):**

```bash
python3 scripts/coverage_report.py --host-read-only
```

---

## 5. Чек-лист допуска в Bronze (`NEW-SOURCE-AND-SILVER-CHECKLIST.md` §1)

| № | Пункт допуска | Статус | Доказательство |
| --- | --- | --- | --- |
| 1 | Изолированный контур и versioned runbook + ссылка в карте источников | ✅ W3.1 | `deploy/sofifa/`, этот документ, ссылка в [README.md](README.md) |
| 2 | Надёжность raw/state/ресурсов и чистый `audit_scraper_guardrails.py` | ✅ W1–W3.1 | `SoFIFARawStore`, `SoFIFACheckpointStore`, `safe_dag_env`, `trust_env=False`, AST-гварды 0 находок |
| 3 | Типизированные контракты Bronze, offline-тесты и `select_tests_by_diff.py` | ✅ W1–W3.1 | 7 схем в `contracts.py` и `bronze_schemas.json`, `sofifa_v2` в `select_tests_by_diff.py`, unit/SqlCatalog тесты |
| 4 | Компактный handoff и секция «Приёмка» в issue | ✅ W1–W3.1 | `/root/handoffs/sofifa-latest.md`, секция «Приёмка» в issue W3 |
| 5 | Разрешённый владельцем bounded canary (1 лига, 1 ростер, receipt, readback, 100% replay) | ⏳ W3.2 | Ожидает подтверждения владельца на merge PR, подъём контура и пробный прогон |
