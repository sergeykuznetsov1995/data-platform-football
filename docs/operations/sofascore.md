# SofaScore: страница источника

Главный источник по решению ревью 14.12.2026 (#2678). Живое состояние (релиз, режим доставки,
приёмки, разрешения) — `/root/handoffs/sofascore-latest.md`; эта страница его не заменяет.

## Что собираем

- Единица покрытия — завершённый матч взрослого мужского турнира: `game_id` со
  `status_type = 'finished'` в `iceberg.bronze.sofascore_schedule`; ядро —
  `class = core` в [denominator.tsv](../../configs/sofascore/denominator.tsv), сезоны — снимок
  кампании all-men (`/root/sofascore-runtime/all-men/snapshot.json`).
- Матч закрыт, когда пять core-эндпоинтов (`event`, `lineups`, `statistics`, `shotmap`,
  `incidents`) в manifest в терминальном статусе.
- Основные таблицы Bronze: `sofascore_schedule`, `sofascore_events`, `sofascore_lineups`,
  `sofascore_incidents`, `sofascore_match_stats`, `sofascore_event_shotmap`,
  `sofascore_player_ratings`, `sofascore_league_table`, `sofascore_player_profile`, журнал отказов
  `sofascore_rejected_rows`. Endpoint-manifest — `iceberg.ops.sofascore_capture_manifest`
  ([manifest.py](../../scrapers/sofascore/manifest.py)).
- Сырьё: `s3://${ICEBERG_WAREHOUSE}/raw/sofascore` (env `SOFASCORE_RAW_STORE_URI`), неизменяемые
  gzip-блобы по хэшу ([raw_store.py](../../scrapers/sofascore/raw_store.py)); ссылка — `raw_blob_key`
  в manifest. Переразбор из raw не обращается к источнику.

## Как устроено

- Изолированный контур: scheduler и метабаза — compose-проект `sofascore-airflow`
  ([airflow.compose.yaml](../../deploy/sofascore/airflow.compose.yaml)), три платных шлюза — `sofascore-gw`
  ([gateway.compose.yaml](../../deploy/sofascore/gateway.compose.yaml)). Общий scheduler эти DAG не
  видит; набор DAG контура задаёт [.airflowignore](../../deploy/sofascore/.airflowignore).
- В бою — замороженное дерево `release-<sha8>`; активное задаёт `SOFASCORE_RELEASE_ROOT=` в
  `/etc/data-platform/sofascore.env`.
- Восемь DAG (расписания в UTC; все, кроме обслуживания манифеста, создаются на паузе):

| DAG | Расписание | Назначение |
| --- | --- | --- |
| [dag_refresh_sofascore_all_mens](../../dags/dag_refresh_sofascore_all_mens.py) | `30 0,8,15 * * *` | актуалка, шлюз `gw_951` |
| [dag_backfill_sofascore_all_mens](../../dags/dag_backfill_sofascore_all_mens.py) | `@continuous` | история, `gw_history` |
| [dag_players_sofascore_all_mens](../../dags/dag_players_sofascore_all_mens.py) | `5 0,4,6,7,8,9,10,11,12,13,14,15,16,17,18,22,23 * * *` | профили игроков, `gw_players` |
| [dag_heatmaps_sofascore_all_mens](../../dags/dag_heatmaps_sofascore_all_mens.py) | `30 0,3,6,8,10,12,14,16,18,22 * * *` | тепловые карты игроков, `gw_players` |
| [dag_ingest_sofascore](../../dags/dag_ingest_sofascore.py) | нет | ручной ingest |
| [dag_sofascore_schedule_maintenance](../../dags/dag_sofascore_schedule_maintenance.py) | `0 3 * * *` | компакция расписаний |
| [dag_sofascore_manifest_maintenance](../../dags/dag_sofascore_manifest_maintenance.py) | `0 5 * * 0` | обслуживание манифеста |
| [dag_replay_sofascore_raw](../../dags/dag_replay_sofascore_raw.py) | нет | offline replay, без трафика |

- Трафик ограничен суточными потолками шлюзов (400 + 1500 + 1100 МБ = 3 ГБ/сутки), политика —
  [workload_policy.json](../../configs/sofascore/workload_policy.json). По умолчанию запись в Bronze
  идёт через `pyiceberg` (`SOFASCORE_BRONZE_WRITER=pyiceberg`), блокировки разделены по непересекающимся
  группам таблиц (`season`, `matches`, `players`, `rejected_rows`, `manifest`, `heatmaps`).
  Основной транспорт сбора и discovery — лёгкий `curl_cffi` (`safari184`, до 120 req/мин,
  `SOFASCORE_CAPTURE_TRANSPORT` / `SOFASCORE_DISCOVERY_TRANSPORT=safari_with_fallback`) с автоматическим
  откатом на Camoufox (20 req/мин) при 403/challenge.
- Доставка — ротация релиза: [freeze_release.sh](../../deploy/sofascore/freeze_release.sh) →
  [deploy.sh](../../deploy/sofascore/deploy.sh) (ждёт drain, пересоздаёт сервисы с `--no-deps`) →
  [postdeploy_checks.sh](../../deploy/sofascore/postdeploy_checks.sh). Автомат
  [auto_deliver.sh](../../deploy/sofascore/auto_deliver.sh) с классификатором
  [safe_auto_deliver_guard.py](../../deploy/sofascore/safe_auto_deliver_guard.py) работает по
  [контракту автодоставки](../../deploy/shared/auto_deliver_contract.md). Действующий режим —
  поле `delivery_mode` в шапке handoff; при `manual` выкат только вручную с разрешения владельца.

## Как запустить и остановить

- Штатно DAG работают по расписанию. Включение, пауза и ручной запуск — только в изолированном
  scheduler и в пределах разрешённой задачи. Пауза не завершает идущие прогоны и повторы.
- Выкат релиза — **требует разрешения владельца**:
  ```bash
  bash deploy/sofascore/freeze_release.sh <sha>
  bash deploy/sofascore/deploy.sh <дерево> [старое-дерево]   # код 4: контур занят, бой не тронут
  bash deploy/sofascore/postdeploy_checks.sh                 # только чтение
  ```
- Остановить автомат доставки: файл `$SOFASCORE_AUTO_STATE_DIR/sofascore-auto-deliver.off` —
  **требует разрешения владельца**; после 🆘 автомат ставит его сам, снимать — после разбора.
- Offline raw replay (`mode=fields|drain`, `scope_cap`, `target_cap`) — **требует разрешения владельца**,
  см. [runbook](sofascore-raw-replay.md).
- Компакция накопленных расписаний, миграция ключей партиций, снятие карантина скоупа (раздел
  «Карантин скоупа» в [sofascore-production.md](sofascore-production.md)) — **требуют отдельного
  разрешения владельца**.

## Как проверить состояние

Только чтение, около 2 минут:

```bash
/root/.claude/bin/trino-ro.sh --identity src_sofascore "SELECT reason_code, cast(count(*) AS varchar) FROM iceberg.bronze.sofascore_rejected_rows GROUP BY 1 UNION ALL SELECT '__sentinel__','0'"
tail -n 30 /root/data-platform-football/.local/runtime/sofascore-pipeline-watchdog/watchdog.log
grep -E 'ИТОГ ПОПЫТКИ|ИТОГ ОКНА|автомат сверен|обновлён' "$SOFASCORE_AUTO_LOG" | tail
python3 deploy/sofascore/daily_parity.py --start YYYY-MM-DD --days 7      # паритет daily/all-men
```

- Карантин и парковка скоупов: `/root/sofascore-runtime/all-men/failures.json` (только чтение;
  карантин — `streak_no_traffic >= 3`).
- Запись попытки доставки — `$SOFASCORE_AUTO_STATE_DIR/sofascore-window-<ID>.env`; читать
  построчно, не через `source`.
- Порог красноты: красных `run_*_scope` за сутки UTC < 20 % (строка утренней сводки хоста).
- Покрытие всех источников (строка SofaScore — «завершённый матч», ~5 минут):
  `python scripts/coverage_report.py --host-read-only`.

## Что нельзя

- Общие `docker compose up`, `make up/up-lite/down`; сервисы — только в проектах
  `sofascore-airflow`/`sofascore-gw` с `--no-deps`.
- Включать DAG контура в общем scheduler или запускать общий `dag_iceberg_maintenance` из контура.
- Обходить drain: принудительный success, обнуление `state.json`/`failures.json`, переключение
  релиза под живой попыткой.
- Выдавать новый run ID, удалять manifest или raw, вручную ставить success в manifest.
- Править файлы `all-men/` с хоста от root (владелец — uid 50000, запись под замком DAG).
- Удалять WAL, ledger, `paid_requests.jsonl` или состояние шлюзов; отдавать один каталог
  состояния двум шлюзам.
- Читать или выводить пулы прокси и токены; подставлять общий `PROXY_POOL_JSON`.
- Повышать потолки, слоты, аренды или бюджет без владельца.
- Выкатывать вручную между merge правки автомата и обновлением его копии на хосте.
- Запускать replay с live/proxy/force-флагами: replay обязан сохранять `source_request_count=0`.

## Подробности (справка)

- [sofascore-production.md](sofascore-production.md) — полный регламент контура: полосы, ротация,
  автомат, карантин, отказы, DQ, знаменатель.
- [sofascore-raw-replay.md](sofascore-raw-replay.md) — offline replay raw в Bronze (#1367).
- [sofascore-pipeline-watchdog.md](sofascore-pipeline-watchdog.md) — сторож полос и его паузы.
- [sofascore-history-controller.md](sofascore-history-controller.md) — очередь истории и гейт 99 %;
  [слоты](sofascore-history-slots.md), [сводка групп](sofascore-history-groups-install.md),
  [учёт сезонов](sofascore-season-accounting.md), [порции сезонов](sofascore-season-chunks.md).
- [sofascore-schedule-discovery.md](sofascore-schedule-discovery.md) — результаты в холодных расписаниях;
  [доказательства актуалки](sofascore-refresh-evidence.md).
- [sofascore-gateway-registries.md](sofascore-gateway-registries.md) — учёт шлюза и ротация журналов.
- [sofascore-workload-calibration.md](sofascore-workload-calibration.md) — пересчёт бюджетов.
- [sofascore-partition-migration.md](sofascore-partition-migration.md),
  [пакетная миграция](sofascore-partition-batched-migration.md) — ключи партиций.
- [configs/sofascore/README.md](../../configs/sofascore/README.md) — реестр, знаменатель, политика бюджета.
- [sofascore.env.example](../../deploy/sofascore/sofascore.env.example) — ключи env и runtime-каталог.
