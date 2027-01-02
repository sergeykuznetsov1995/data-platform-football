# FotMob: страница источника

Главный источник по решению ревью 14.12.2026 (#2678). Живое состояние —
`/root/handoffs/fotmob-latest.md`; эта страница его не заменяет.

## Что собираем

- Единица покрытия — завершённый неотменённый матч из `iceberg.bronze.fotmob_matches_current`;
  собран, если в `iceberg.bronze.fotmob_ingest_manifest` есть строка `target_type='match'` со
  статусом `success` или `not_modified`.
- Основные таблицы Bronze: `fotmob_matches`/`fotmob_matches_current` (календарь),
  `fotmob_match_payloads_current` (карточки матчей), `fotmob_ingest_manifest` (журнал волн),
  `fotmob_competition_scope_observations`, `fotmob_squad_snapshots`, `fotmob_transfer_events`,
  heatmap `fotmob_heatmap_assets`/`fotmob_heatmap_points`. Связь календаря и
  карточек — [текущий контракт](fotmob-current-contract.md); типизированные поля —
  [матрица проекций](fotmob-field-projection-matrix.md).
  (Осиротевшая подсистема C1 `fotmob_c1_inputs` / `c1_inputs.py` / `dag_refresh_fotmob_c1`
  выведена на Этапе 3; живых читателей нет после отключения `morning_report.py` 07.12.2026.)
- Сырьё: `s3://${ICEBERG_WAREHOUSE}/raw/fotmob` (`FOTMOB_RAW_STORE_URI`), по хэшу, байт в байт
  ([raw_store.py](../../scrapers/fotmob/raw_store.py)). Транспорт только прямой, прокси нет.

## Как устроено

- Изолированный контур: compose-проект `fotmob-airflow` со своей метабазой
  (`fotmob-airflow-scheduler`, `fotmob-airflow-metadb`); с платформой общая только сеть `dp-storage`.
  Рецепт — [isolated.compose.yaml](../../deploy/fotmob/isolated.compose.yaml). Код монтируется
  read-only из `${FOTMOB_RELEASE_ROOT}`; чужие DAG скрывает
  [isolated.airflowignore](../../deploy/fotmob/isolated.airflowignore) (хостовая копия вне дерева).
- DAG контура (ровно **2 DAG** после вывода 4 legacy DAG и `dag_refresh_fotmob_c1` на Этапе 3):
  - [dag_orchestrate_fotmob](../../dags/dag_orchestrate_fotmob.py) — `*/5 * * * *`, единственный
    автоматический владелец полос `daily`, `players`, `heatmaps`, `refresh`, `backfill`, `transfers`; создаётся только при
    `FOTMOB_ISOLATED_STACK=1`.
  - [dag_ingest_fotmob](../../dags/dag_ingest_fotmob.py) — без расписания, волны сбора по вызову оркестратора.
- Намеренно сохранены из-за живых потребителей:
  - `scrapers/fotmob/load_meter_receiver.py` и `scrapers/fotmob/load_meter.py` — общий HTTP-приёмник событий Trino (`fotmob-meter-receiver.service`, обслуживает ClubElo и SofaScore; cron-поллеры FotMob выключены).
  - `scrapers/fotmob/trino_instrumentation.py` — содержит активный Zero-Trino `FotMobIcebergWriter` и `FotMobTrinoTableManager` (ночная компакция `scrapers.fotmob.maintenance`).
  - `dags/utils/fotmob_publication.py` — контракты и шлюзы для общих DAG (`dag_master_pipeline`, `dag_sofascore_pipeline`, `dag_transform_e3`, `dag_transform_e4`).
- Окна оркестратора (UTC): трансферы 00:00–02:00; `refresh`/`backfill` стартуют до 11:45 (мягкий
  дедлайн 13:15); `daily` — 14:00–19:00 (дедлайн 21:00); `players` — после завершения `daily` до 18:30
  (дедлайн 19:15, 1 800 недостающих карточек/сутки при 30 rpm); `heatmaps` — после завершения `daily` и `players` до 18:30 (дедлайн 19:15,
  до 1 800 матчей / 3 000 запросов при 30 rpm, отбор строго Zero-Trino от новых матчей к старым из
  `fotmob_matches` и `fotmob_ingest_manifest` без чтения `fotmob_match_payloads`); после 19:00 новые
  волны не стартуют. После красной волны оркестратор ждёт 30 минут.
- Доставка автоматическая, без пересоздания контейнеров: cron `*/5` вызывает
  [auto_deliver.sh](../../deploy/fotmob/auto_deliver.sh); в окне 19:45–23:20 UTC (одна попытка за ночь)
  он запускает [b6_deliver.sh](../../deploy/fotmob/b6_deliver.sh) `apply`: барьер
  [delivery_barrier.sh](../../deploy/fotmob/delivery_barrier.sh) → `git checkout` дерева → проверка по
  метабазе и тестам → откат при провале. Цель и откат — из неизменяемого пакета выката (образец
  [release-1292.env](../../deploy/fotmob/release-1292.env)). Пути машины —
  [fotmob.env.example](../../deploy/fotmob/fotmob.env.example) (`/etc/data-platform/fotmob.env`).
  Общие правила — [контракт автодоставки](../../deploy/shared/auto_deliver_contract.md).
- Пропуск Turnstile ([#2689](https://github.com/sergeykuznetsov1995/data-platform-football/issues/2689)):
  с `15.12.2026` `/api/data/*` без cookie `turnstile_verified` получает с edge-функции CloudFront
  `403 {"code":"TURNSTILE_SILENT"}`. Пропуск подписан сайтом. С `29.12.2026` его получает
  обычный Chromium без протокола автоматизации (тот же приём, что FBref
  [#2877](https://github.com/sergeykuznetsov1995/data-platform-football/issues/2877)):
  сайт не засчитывает галочку браузеру под Playwright. Волны только показывают куку.
  Хранится в `/tmp/fotmob-turnstile-pass/pass.json` (`0600`, общий для
  всех процессов контура; путь — `FOTMOB_TURNSTILE_STATE_PATH`) примерно `7` суток. Браузер запускается
  один на контур (`flock`) и не запускается при `MemAvailable < 6 ГБ`. Каждый отказ сайта — минус к
  адресу, поэтому ([#3012](https://github.com/sergeykuznetsov1995/data-platform-football/issues/3012),
  после семи отказов за девять часов `02.01.2027`): один клик на появление галочки — галочка, что
  после клика исчезла и вернулась, означает отказ, без второго клика (второй клик — только по
  галочке, что никак не отреагировала); пауза после неудач растёт `15 минут → 1 час → 6 часов →
  24 часа` (сбрасывается успехом), не больше `4` попыток за скользящие `24 часа`; причина и время
  следующей попытки — в `turnstile_last_error`; с `FOTMOB_TURNSTILE_EVIDENCE_DIR` каждая попытка
  оставляет папку с кадрами решающих моментов, stderr и net-log Chromium и `manifest.json` без
  значения куки (хранятся последние `3`). Волна без пропуска останавливается как раньше — серия
  `403` → `ban`. Код —
  [turnstile_pass.py](../../scrapers/fotmob/turnstile_pass.py); в статистике транспорта
  `turnstile_rejections`, `turnstile_refreshes`, `turnstile_refresh_failures`, `turnstile_last_error`.
- Отложенные источником сезоны ([#2697](https://github.com/sergeykuznetsov1995/data-platform-football/issues/2697)):
  `HTTP 5xx` на season bundle считается подряд (в журнале попыток причина
  `source_server_error: <id>=<season>; HTTP <статус>; streak=N`, успех обнуляет счётчик). Первые
  четыре ошибки идут по общим ступеням повтора; с 5-й сезон отложен: повтор через `3 сут`, с 8-й —
  `7 сут`, с 12-й — `30 сут`, а его плановая перепроверка, снова получившая отказ, делает волну
  `partial_success`, а не `incomplete`. Список — `selection.source_parked_scopes` и `source_parked=`
  в строке метрик.
- Сезоны без календаря ([#2700](https://github.com/sergeykuznetsov1995/data-platform-football/issues/2700)):
  источник отдаёт только метаданные сезона (`source_calendar_unavailable`), перепроверка — раз в
  сутки. Первое наблюдение видно как раньше; повторное («календаря по-прежнему нет») волну не красит:
  `partial_success`, список — `selection.calendar_recheck_scopes`. Такой сезон остаётся «не
  продвижением» полосы — правило простоя (`36 ч`) продолжает красить настоящую остановку.

## Как запустить и остановить

- Штатный сбор идёт автоматически; оркестратор принимает только `run_type='scheduled'`.
- Ручной ingest, история и heatmap-порции — только в разрешённой владельцем задаче, при
  отсутствии активного `dag_ingest_fotmob` и пустом `pgrep run_fotmob_scraper`; перед тяжёлым
  прогоном `free -g` (нужно ≥ 8 ГБ свободно).
- Остановить новые волны (**требует разрешения владельца**; идущую волну не останавливает):
  `docker exec fotmob-airflow-scheduler airflow dags pause dag_orchestrate_fotmob`.
- Остановить живую волну (**требует разрешения владельца**; сначала процесс, потом метабаза):
  ```bash
  docker exec fotmob-airflow-scheduler airflow dags pause dag_ingest_fotmob
  docker exec fotmob-airflow-scheduler pkill -f run_fotmob_scraper.py || true
  docker exec fotmob-airflow-scheduler pgrep -af run_fotmob_scraper.py   # ждать пусто
  ```
  Полный порядок отката R0–R4 — в [runbook](fotmob-isolated-ceremony-free.md).
- Выключатель доставки `fotmob-auto-deliver.off` в `$FOTMOB_STATE_DIR` и `state/STOP` кампании
  истории ставит и снимает только владелец.
- После `unpause` проверяй `is_paused` по метабазе: `airflow dags unpause` возвращает 0 даже без
  строки DAG.

## Как проверить состояние

Только чтение. Таблицы FotMob читай только как `src_fotmob`: SELECT от `airflow` (в том числе через
`/root/.claude/bin/trino-ro.sh`) измеритель нагрузки считает блокирующей операцией нормы N5
([fotmob-load-meter.md](fotmob-load-meter.md)). Без квитанции такие запросы не выполняй.

```bash
docker exec fotmob-airflow-scheduler pgrep -af run_fotmob_scraper.py
docker exec fotmob-airflow-metadb psql -U airflow -d airflow -c \
  "SELECT dag_id, is_paused, has_import_errors, last_parsed_time FROM dag WHERE dag_id LIKE '%fotmob%' ORDER BY 1"
docker exec fotmob-airflow-metadb psql -U airflow -d airflow -At -c "SELECT count(*) FROM import_error"
docker exec fotmob-airflow-scheduler python -c \
  "import json; s = json.load(open('/tmp/fotmob-turnstile-pass/pass.json')); \
print({k: s.get(k) for k in ('expires_at', 'last_failure_at', 'last_error')})"  # без значения
docker exec fotmob-airflow-scheduler python -c "import glob, json, os; \
[print(os.path.basename(p)[14:29], (r := json.load(open(p)))['mode'], r['status'], \
'parked=', r.get('selection', {}).get('source_parked_scopes'), \
'http=', (r.get('transport') or {}).get('status_counts')) \
for p in sorted(glob.glob('/tmp/fotmob_result_*.json'))[-12:]]"  # последние 12 волн
```

- Рост манифеста и долг «матч сыгран, карточки нет» показывают хостовые сигналы:
  `fotmob_idle()` в `/root/watchdog/morning_report.py` (возраст последней записи, порог 3 ч) и
  `/root/watchdog/fotmob_red_wave_watch.py` (Telegram при красной волне).
- Лог скрапера фильтруй `grep -av 'InsecureRequestWarning\|warnings.warn'`; путь — в
  [runbook](fotmob-isolated-ceremony-free.md).
- `python scripts/coverage_report.py --host-read-only` по умолчанию FotMob не опрашивает (норма N5).

## Что нельзя

- Включать DAG FotMob в общем scheduler, задавать там `FOTMOB_ISOLATED_STACK=1`, переключать
  метабазу контура на общий postgres.
- Включать legacy-DAG (исключение — шаг R4 утверждённого отката).
- Запускать `b6_deliver.sh apply` руками, править пины или пакет выката без решения владельца.
- Менять боевое дерево иначе как `git checkout` автомата; `rsync`, `mv`, `rm -rf` запрещены, как и
  смена дерева при активном ингесте.
- Запускать ручную историю или ingest при активном `dag_ingest_fotmob`, поднимать вторую копию раннера.
- Выполнять Trino-SELECT по таблицам FotMob от пользователя `airflow` без квитанции (норма N5).
- `docker compose` — только `-p fotmob-airflow -f deploy/fotmob/isolated.compose.yaml ... --no-deps <сервис>`.
- Менять хостовую копию блок-листа иначе как `>>` или `cp` поверх.
- Удалять ветки `deploy/*`, state и маркеры автомата, журнал барьера, `fotmob-transfers.sqlite3`,
  контрольный раздел C1; снимать исходные паузы владельца.
- Gold и остальные Silver заморожены (#2676); **FotMob Silver v2** разморожен по решению владельца 16.12.2026 (#2694, 24 таблицы включая тепловые карты; `dag_transform_fotmob_silver_v2` живёт в общем `airflow-scheduler`, `schedule=None`).

## Подробности (справка)

- [fotmob-isolated-ceremony-free.md](fotmob-isolated-ceremony-free.md) — runbook контура: установка,
  доставка, приёмка по метабазе, расписание, откат.
- [fotmob-current-contract.md](fotmob-current-contract.md) — контракт `*_current`.
- [fotmob-field-projection-matrix.md](fotmob-field-projection-matrix.md) — типизированные пути JSON.
- [fotmob-heatmap-bronze.md](fotmob-heatmap-bronze.md) — контракт heatmap.
- [fotmob-transfers.md](fotmob-transfers.md), [fotmob-transfer-page-batches.md](fotmob-transfer-page-batches.md) — полоса трансферов.
- [fotmob-load-meter.md](fotmob-load-meter.md) — измеритель нагрузки на Trino, нормы N1–N5.
- [catalog_contract.py](../../scrapers/fotmob/catalog_contract.py) — контракт плана каталога.
- [fotmob-silver-2021.md](fotmob-silver-2021.md) — Silver v2 (24 таблицы включая тепловые карты, разморожен 16.12.2026 по #2694).
