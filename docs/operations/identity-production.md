# Регламент выката и эксплуатации `identity-airflow` (Epic `#2883`, P4b `#2888`)

> **Статус:** Этап 1 (офлайн-подготовка) и Этап 2 (поднятие изолированного контура на паузе и первичная заливка 14 таблиц / 16 витрин) завершены. Код Этапа 3 (ежедневное чтение свежих срезов Silver, инкрементальный резолвер и защищённое подключение Trino HTTPS `8443` с паролем) выносится отдельным PR; выкат Этапа 3 и снятие `dag_identity_daily` с паузы для 3-дневной приёмки выполняются **только после отдельного разрешения владельца**.

## 1. Архитектура изоляции

- Отдельный проект Compose `identity-airflow` ([`deploy/identity/airflow.compose.yaml`](../../deploy/identity/airflow.compose.yaml)) со своей metadata-DB (`identity-airflow-metadb`). Сеть `dp-backend` **не подключается** (исключён риск двойного scheduler'а на общем `postgres`).
- Отдельный образ [`docker/images/identity/Dockerfile`](../../docker/images/identity/Dockerfile) поверх пинованного `apache/airflow:2.11.2-python3.11`: тяжёлые зависимости (`duckdb`, `scipy`, `splink`, `python-ulid`, `pyiceberg`, `pyarrow`, `trino`) изолированы в `/opt/identity-runner-venv` по SHA-256 lock-файлу `requirements-identity-runner.lock` (47 пакетов, `--only-binary=:all:`). Общий образ `docker/images/airflow/**` не затрагивается.
- Единственный DAG контура: `dag_identity_daily` (`deploy/identity/.airflowignore`), скрытый во всех остальных scheduler'ах (`dags/.airflowignore`, FotMob, SofaScore, Transfermarkt). Расписание `30 7 * * *` UTC (`10:30 МСК`), `is_paused_upon_creation=True`, `max_active_runs=1`, пул `identity_writer = 1`.
- Размещение на хосте строго по `#2882`:
  - замороженный релиз: `/opt/dpf/identity-releases/<sha>` (ссылка `current`);
  - живые данные: `/var/lib/dpf/identity/{logs,state,spill,human_backup,monitoring,slices}`;
  - конфиг и секреты: `/etc/data-platform/identity.env` (`chmod 0600`).

## 2. Предпосылки перед Этапом 2 (только после «ок» владельца)

1. Вне окон обслуживания Iceberg (ежедневно `05:45–08:00 МСК`, воскресенье `22:15–01:30 МСК`).
2. Проверить свободную RAM на хосте (≥ 8 ГБ свободно под лимит `6G` контейнера и `4GB` бюджет DuckDB).
3. Подтвердить готовность Серебра (`fotmob` на слоте `b`, свежий `clubelo` при необходимости ежедневной склейки).
4. Решить, нужен ли аналитический `SELECT` на схему `identity` в `configs/trino/rules.json` (отдельная правка ACL).

## 3. Пошаговый боевой выкат (Этап 2)

1. Собрать и запушить в локальный registry `127.0.0.1:5000/dpf/identity-airflow` из замороженного коммита; зафиксировать `@sha256:...`.
2. Создать каталоги `/var/lib/dpf/identity/{logs,state,spill,human_backup,monitoring,slices}` (`chown 50000:0`) и `/opt/dpf/identity-releases/<sha>` → `current`.
3. Заполнить `/etc/data-platform/identity.env` по шаблону `deploy/identity/identity.env.example` (chmod `0600`).
4. Поднять контур командой строго с `-p identity-airflow` и `--no-deps`:
   ```bash
   docker compose -p identity-airflow --env-file /etc/data-platform/identity.env \
     -f /opt/dpf/identity-releases/current/deploy/identity/airflow.compose.yaml \
     up -d --no-deps airflow-metadb
   docker compose -p identity-airflow --env-file /etc/data-platform/identity.env \
     -f /opt/dpf/identity-releases/current/deploy/identity/airflow.compose.yaml \
     run --rm airflow-init
   docker compose -p identity-airflow --env-file /etc/data-platform/identity.env \
     -f /opt/dpf/identity-releases/current/deploy/identity/airflow.compose.yaml \
     up -d --no-deps airflow-scheduler
   ```
5. Убедиться, что `identity-airflow-scheduler` `healthy`, `import_error = 0`, в DagBag виден ровно 1 DAG (`dag_identity_daily`, на паузе).
6. Выполнить первичный ограниченный прогон (`dry_run=false`, с явным `--input-manifest` / `--slice-dir` — без них живой `daily_runner run` завершается ошибкой fail-closed), проверить:
   - созданы 14 таблиц `iceberg.identity.*` и `identity_manifest`;
   - все 16 view (`current_*`, `v_player_cross_source`, `v_match_cross_source`) созданы в Trino (`0` дублей в `current_source_ref`);
   - повторный запуск на том же входе даёт `0` изменений и `0` новых снапшотов.
7. **Этап 3 (перед снятием паузы):**
   - задать `IDENTITY_TRINO_PASSWORD` (и при необходимости `IDENTITY_TRINO_PORT=8443`, `IDENTITY_TRINO_HTTP_SCHEME=https`) в `/etc/data-platform/identity.env` (`chmod 0600`);
   - выкатить релиз с защищённым клиентом Trino (`identity/trino_client.py`), контейнерным экстрактором срезов Silver (`identity/daily_extract.py`) и инкрементальным резолвером (`identity/daily_resolver.py`);
   - `daily_runner.py` (preflight, run, sync-views) подключается к Trino строго по HTTPS `8443` с паролем (fail-closed без молчаливого отката на HTTP `8080`), проверяет отсутствие активных пересборок Серебра, пропускает повторные прогоны без изменений (`0` снапшотов) и сохраняет `manual_override`;
   - только после отдельного разрешения владельца снять паузу с `dag_identity_daily` и пройти **3 зелёных плановых дня подряд** (приёмка `#2888`).

## 4. Откат

- В режиме Airflow: пауза `dag_identity_daily` → остановка `identity-airflow-scheduler` (`docker compose -p identity-airflow stop airflow-scheduler`).
- В режиме systemd-таймера (Этап 3, без 24/7 `metadb`/`scheduler`):
  - включение/выкат выполняется через `deploy/watchdog/stage3_timers_cutover.sh --apply --contour identity` (сохраняет старые контейнеры и том `identity_airflow_pgdata`);
  - откат одной командой: `bash deploy/watchdog/stage3_timers_cutover.sh --rollback --contour identity` (отключает `dpf-identity-daily.timer` и снова поднимает `identity-airflow-metadb` + `identity-airflow-scheduler`);
  - квитанция последнего запуска пишется в `/var/lib/dpf/identity/monitoring/timer_last.json` (сухие прогоны — отдельно в `timer_last_dryrun.json`).
- Общий Airflow, `silver.xref_*`, `gold.*` и 7 ядер Серебра не затрагиваются и продолжают работу.
- Ручные решения всегда сохраняются в `/var/lib/dpf/identity/human_backup` (JSONL + SHA-256 манифест) и переживают полную пересборку.
