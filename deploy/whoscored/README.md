# Контур WhoScored: compose и автомат доставки (#1473)

Изолированный контур WhoScored (целевая схема `#2882`, Этап 4 Волна 2a): код живёт в
`/opt/whoscored` (`$WHOSCORED_CODE_DIR`: `src`, `dags`, симлинк `releases/current`), живое состояние
и логи — в `/var/lib/dpf/whoscored` (`$WHOSCORED_STATE_DIR`: `logs`, `spool`, `circuit`, `deliveries`).
Контур не зависит от общего стека `data-platform`: свой compose-проект `whoscored-airflow` (своя метабаза
`whoscored-airflow-metadb` + `whoscored-airflow-scheduler`) и `whoscored-gw` (свой
`whoscored_flaresolverr`). С #1473 код в контур ставит `auto_deliver.sh` из этого каталога.

## Файлы

| Файл | Что это |
|---|---|
| `airflow.compose.yaml` | проект `whoscored-airflow`; пути хоста — через `WHOSCORED_CODE_DIR` (`/opt/whoscored`), `WHOSCORED_STATE_DIR` (`/var/lib/dpf/whoscored`) и `WHOSCORED_PROXY_HOST_FILE`; `deploy.resources.limits.pids: 4096` на всех сервисах |
| `gw.compose.yaml` | проект `whoscored-gw` (flaresolverr по digest); перенос `whoscored-gw.compose.yaml` 1:1 |
| `.airflowignore` | белый список DagBag: только `dag_ingest_whoscored.py` и `dag_backfill_whoscored.py` (RE2, дополнением — см. шапку файла) |
| `whoscored.env.example` | имена переменных compose, без значений |
| `auto_deliver.sh` | автомат доставки (ниже) |
| `safe_auto_deliver_guard.py` | read-only классификатор `AUTO_SAFE` / `NEEDS_OWNER` по [контракту автодоставки](../shared/auto_deliver_contract.md) |
| `gateway.compose.yaml` | платный шлюз #954 — **к контуру не относится**; скрипт шлюза и выдача daily (`systemd/`) удалены в #1487, сам файл уходит в PR-C (#1489) |

## Раскладка контура

```
$RUNTIME/src      git worktree общего .git (/root/data-platform-football), detached на SHA master
                  → /opt/whoscored-src:ro   (PYTHONPATH=/opt/whoscored-src:/opt/whoscored-src/dags)
$RUNTIME/dags     КОПИИ двух DAG + .airflowignore → /opt/airflow/dags:ro
$RUNTIME/{logs,spool,circuit}   состояние контура
```

**Почему дерево в `/opt/whoscored-src`, а не в `/opt/airflow`** (как у FotMob/SofaScore): так
сложилось до #1487 — раннер под `/opt/airflow` требовал вшитого в образ `.pth`-якоря. С #1487 раннеры
и `scrapers/whoscored` якоря и `runtime_contract` не используют, коммитов evidence/lock больше нет.
Перенос точки монтирования — вместе с образом и общим стеком (PR-C, #1489), не раньше.

**Почему DAG — копией, а не файловым bind-mount:** `git checkout` пишет новый файл (новый инод), а
файловый маунт остаётся на старом — контейнер молча видит прежний DAG (мина #1263). Каталог `dags/`
смонтирован целиком, скрипт кладёт туда файлы через `cp` во временное имя + `mv`.

## Синхронизация SQL утренней сводки (#1602)

`morning-report-1602.patch` исключает перенесённые игры (`status=2`) из двух
копий SQL в `/root/watchdog/morning_report.py`. Автомат доставки этот внешний
файл не меняет. Патч предназначен для согласованного применения вместе с
доставкой исправленного `dags/scripts/whoscored_criterion.py`; сам merge
не подтверждает синхронизацию сводки. Перед применением сохранить исходник,
проверить патч через `patch --dry-run --fuzz=0 -p1` в каталоге с копией файла,
сверить итоговые `WHOSCORED_DAILY_SQL` / `WHOSCORED_MISSED_SQL` с константами
модуля и затем проверить совпадение на живом файле. Для отката использовать
обратный патч двух строк, сохранив прочие изменения сводки.

## Автомат доставки `auto_deliver.sh`

Ставится **копией** в `/usr/local/libexec/whoscored/auto_deliver.sh` (рядом — `safe_auto_deliver_guard.py`).
Из `$CODE_DIR/src` не запускается (скрипт отказывается): это worktree, `checkout` подменил бы скрипт посреди работы.

Состояние — `/root/watchdog/state/`: `whoscored-accepted` (SHA в бою, принятый),
`whoscored-accepted-prev`, `whoscored-inflight` (доставка идёт/ждёт приёмки), `whoscored-rejected`
(откаченный SHA master — повторно не ставится, ждём новый коммит), выключатель
`whoscored-auto-deliver.off`, `whoscored-needs-owner.json`, `whoscored-approved-target`
(однократное одобрение владельца для `NEEDS_OWNER` SHA), замок `whoscored-deliver.lock`, защёлка
`whoscored-auto-deliver-attempted-<SHA>`. Журнал — `/var/lib/dpf/whoscored/deliveries/{auto_deliver,journal}.log`,
спасённые патчи — `/var/lib/dpf/whoscored/deliveries/rescued-<ts>.patch`. Telegram — `~/.claude/telegram.env`.

### Каждый тик (cron раз в час)

1. Выключатель стоит — выход.
2. **Два законных состояния дерева:** `HEAD` = принятый SHA (или SHA висящей доставки), `git status
   --porcelain` пуст, копии DAG в `$RUNTIME/dags` = файлам дерева. Иначе — патч правок в
   `rescued-<ts>.patch`, Telegram «НУЖНЫ РУКИ», выключатель, выход. Нет базы `whoscored-accepted` —
   тоже выключатель.
3. **Висящая доставка** (`whoscored-inflight`):
   - фаза `deploying` (автомат умер между checkout и перечитыванием) → откат на прежний SHA;
   - фаза `delivered` → ждём первый прогон `dag_ingest_whoscored`, стартовавший после доставки, до его
     конца. Провал = любая из задач `discover_catalog`, `ingest_matches`, `ingest_stages`,
     `validate_bronze_freshness`, `validate_data` (или legacy `discover_catalog`/`ingest_daily`/`validate_data`) не `success`,
     либо `import_error` > 0, либо у DAG `has_import_errors` → **откат** на прежний SHA + 🔴 (SHA помечается `rejected`).
     Задачи `success` → прирост = строки `whoscored_matches` и `whoscored_events` в окне `[start_date, end_date]`
     этого запуска `dag_ingest_whoscored` (манифест — только в отчёт; ограничение окном запуска исключает
     примешивание фоновой истории). Есть строки → ✅, SHA принят. Нет ни матчей, ни
     событий → ⚠️ «НУЖНЫ РУКИ» **без отката** (источник мог быть пуст), но и **не принято**: доставка
     остаётся висящей, следующий завершённый прогон разбирается заново. Принять руками:
     `echo <sha> > whoscored-accepted`, удалить `whoscored-inflight`; отказаться — `--rollback`.
   - Нет прогона 30 ч — напоминание раз в сутки. Trino не ответил — приёмка повторится следующим тиком.
   - Откат ждёт, пока контур занят.
4. **Доставка** — только если висящей нет, в любой час (гриль 29.10; до ближайшего прогона по расписанию
   ≥ `NEXT_RUN_MARGIN` 30 мин), одна попытка на SHA master, в метабазе контура
   нет `dag_run` в `running/queued`, кроме `dag_backfill_whoscored`, и нет живого
   драйвера истории `/root/whoscored_history_backfill/driver.sh`. История занята, если в её
   активном запуске `run_backfill_chunk` или `finalize_chunk` имеет статус
   `running/queued/scheduled/up_for_retry`; один cooldown-сенсор доставку не блокирует.
   Если занята только история, автомат опрашивает контур каждые 30 секунд до 15 минут.
   Таймаут — выход без расхода попытки на SHA. DAG не
   ставится на паузу: проход, начавшийся после проверки во время подмены кода, может
   упасть (принятый владельцем риск #1923); приёмка остаётся по ежедневнику.
   Ошибка или некорректный ответ метабазы запрещает доставку.
   Порядок доставки:
   1. `git fetch`, пин = `origin/master`; пин = `rejected` → ждём новый коммит; в путях WhoScored
      (`scrapers/{whoscored,base,utils,__init__.py} dags/utils dags/dag_{ingest,backfill}_whoscored.py
      dags/scripts configs/medallion deploy/whoscored`) нет изменений → «без изменений», выход;
   2. классификатор `safe_auto_deliver_guard.py` (до расхода защёлки `attempted` и до md5-сверки):
      изменения общего ядра (`scrapers/base/**`, `scrapers/utils/**`, `dags/utils/**`, `deploy/shared_writer/**`,
      `configs/medallion/**`), `deploy/whoscored/**` (кроме `README.md`), `runtime_limits.py`, `trino_budget.py`,
      `PARSER_VERSION`/`SCHEMA_VERSION`, расписаний/пулов DAG, DDL/DML и схем таблиц ставят `NEEDS_OWNER`
      (`whoscored-needs-owner.json` + однократное уведомление без отключения автомата);
   3. проверка зелёного GitHub CI (`unit-suite` успешен, нет красных/висящих не-nightly проверок) на `$SHA`
      (для не-GitHub remote пропускается; при pending/API-ошибке или красном CI защёлка не расходуется);
   4. копия автомата = `deploy/whoscored/auto_deliver.sh` пина (иначе стоп: переустановить копию);
      Id образа по тегу из `airflow.compose.yaml` = образу работающего scheduler (тег мог быть
      пересобран); оба DAG пина компилируются;
   5. `whoscored-inflight` (фаза `deploying`) — **до** checkout; не записался — бой не трогаем;
   6. `checkout --detach <пин>` → копии двух DAG и `.airflowignore` → автоматическая прямая доставка
      **не пересоздаёт** контейнер при изменении `airflow.compose.yaml` (пересоздание разрешено только
      на `--rollback`/`auto_rollback`) → scheduler не запущен — `docker restart` до import-check →
      import-check в `whoscored-airflow-scheduler` (`python -c 'import dag_ingest_whoscored,
      dag_backfill_whoscored'` из `/opt/airflow/dags`) → при смене `dags/utils` — `docker restart
      whoscored-airflow-scheduler` (смена `gw.compose.yaml` — только уведомление, flaresolverr
      пересоздаётся руками) → ждём перечитывания по метабазе (до 10 мин): оба DAG
      `has_import_errors = f` и `last_parsed_time` > метки + 60 с, `import_error` = 0. airflow CLI не
      используем — он строит свой DagBag с диска;
   7. успех → фаза `delivered`, 🚚; любой провал → откат на прежний SHA тем же порядком, 🔴;
      откат не подтвердился → 🆘, выключатель.

### Ручные режимы

- `--check` — все проверки без единой записи (ни лога, ни замка, ни `git fetch`, ни Telegram;
  `GIT_OPTIONAL_LOCKS=0`): пин — по локальному `origin/master`; окно, занятость, выключатель — только
  заметки, ожидания окна между проходами нет. Печатает «к доставке: …» и «проверки пройдены» либо причину стопа (exit 1).
- `--rollback [sha]` — на указанный SHA, без аргумента — на прежний (`whoscored-accepted-prev`, при
  висящей доставке — её `prev`); тем же порядком (checkout → копии → пересоздание/рестарт при нужде → import-check →
  перечитывание). Окно не нужно, но контур должен быть свободен. Успех → `accepted` = цель,
  `accepted-prev` = откуда ушли (второй `--rollback` без аргумента возвращает обратно); если цель не
  `origin/master` — текущий master помечается `rejected`, чтобы ночь не поставила его снова.

## Установка и пересадка контура (руками, после мержа; только свои проекты)

```bash
RT=/root/whoscored-1017-runtime
git -C $RT/src fetch -q origin && git -C $RT/src checkout --detach <sha-мержа>
cp $RT/src/dags/dag_ingest_whoscored.py $RT/src/dags/dag_backfill_whoscored.py $RT/src/deploy/whoscored/.airflowignore $RT/dags/
# Перед заменой установленной копии сохранить rollback-копию рядом:
[ ! -f /root/whoscored-auto-deliver.sh ] || cp -p /root/whoscored-auto-deliver.sh /root/whoscored-auto-deliver.sh.prev-$(date -u +%Y%m%dT%H%M%SZ)
git -C $RT/src show origin/master:deploy/whoscored/auto_deliver.sh > /root/whoscored-auto-deliver.sh
chmod +x /root/whoscored-auto-deliver.sh
mkdir -p /root/watchdog/state /root/whoscored-deliveries
echo <sha-мержа-полный> > /root/watchdog/state/whoscored-accepted
# пересоздание контура из master-compose: сначала `docker compose config` новых и живых файлов —
# разница только в путях; затем поимённо, общий стек не трогается:
docker compose -p whoscored-airflow -f $RT/src/deploy/whoscored/airflow.compose.yaml \
  --env-file /root/data-platform-football/.env up -d --no-deps airflow-metadb
# scheduler — ПРИНУДИТЕЛЬНО пересоздать: при равной конфигурации `up -d` оставил бы старый
# контейнер, и сменившиеся после checkout dags/utils остались бы в памяти процесса
docker compose -p whoscored-airflow -f $RT/src/deploy/whoscored/airflow.compose.yaml \
  --env-file /root/data-platform-football/.env up -d --no-deps --force-recreate airflow-scheduler
docker compose -p whoscored-gw -f $RT/src/deploy/whoscored/gw.compose.yaml up -d --no-deps whoscored_flaresolverr
# import-check и перечитывание (метабаза, не airflow CLI):
docker exec -w /opt/airflow/dags -e PYTHONDONTWRITEBYTECODE=1 whoscored-airflow-scheduler \
  python -c 'import dag_ingest_whoscored, dag_backfill_whoscored'
docker exec whoscored-airflow-metadb psql -U airflow -d airflow -At -c \
  "select dag_id, has_import_errors, last_parsed_time from dag; select count(*) from import_error"
#   → оба DAG has_import_errors = f, last_parsed_time позже пересоздания, import_error = 0
/root/whoscored-auto-deliver.sh --check
```

Том метабазы `whoscored_airflow_pgdata` сохраняется. Старые compose-файлы контура — в `$RT/archive/`.

Строка crontab (время хоста не важно — окно проверяется в UTC внутри):

```
15 * * * * /usr/local/libexec/whoscored/auto_deliver.sh >> /root/watchdog/whoscored_auto_deliver_cron.log 2>&1
```

Выключить: `touch /root/watchdog/state/whoscored-auto-deliver.off`; включить — удалить файл (после
разбора причины из журнала).

Измерение строк для приёмки выполняет фиксированный `SELECT` трёх `count(*)`
в `iceberg.bronze` через `docker exec -i` в `$SCHED`, `python -B` и
`WhoScoredTrinoManager` из `/opt/whoscored-src`. Клиент использует учётку
`src_whoscored`, пароль из `TRINO_SRC_WHOSCORED_PASSWORD` и общий для обеих полос
интервал опроса манифеста. Поле Trino `source` различает
`whoscored-current`, `whoscored-history` и `whoscored-service`. Измерение
доставки использует `whoscored-service`. Время доставки переводится в UTC.
Ненулевой код завершения,
неверный ответ и таймаут (60 секунд; в контейнере 55 секунд) блокируют приёмку
до следующего тика. Диагностика различает отсутствующий executable и ошибку
запроса; stderr клиента не публикуется, чтобы не раскрывать секреты.
