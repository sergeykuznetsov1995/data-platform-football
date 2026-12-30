# Transfermarkt: страница источника

Главный источник по решению ревью 14.12.2026 (#2678). Живое состояние (релиз, паузы, режим
доставки, пауза шлюза, разрешения) — `/root/handoffs/transfermarkt-latest.md`; эта страница его
не заменяет.

## Что собираем

- Единица покрытия — издание соревнования (competition × edition) из live core знаменателя
  [denominator.tsv](../../configs/transfermarkt/denominator.tsv).
- Список объектов сборщика — закреплённый реестр `registry/<sha256>.json`; его хэш —
  `TM_CORE_INVENTORY_SHA256` изолированного Airflow.
- Основные таблицы `iceberg.bronze`: `transfermarkt_players`, `_squad_memberships`, `_transfers`,
  `_transfer_events`, `_market_value_history`, `_market_value_points`, `_coaches`, `_coach_stints`,
  `_club_profile_observations`, `_stadium_observations`, `_club_staff_observations`,
  `_player_injury_history_observations`, `_referee_profiles`, `_rumour_observations`,
  `_achievement_observations`. Полный список разрешённых для записи таблиц —
  [standing_approval_policy.json](../../dags/configs/transfermarkt/standing_approval_policy.json).
- Служебные таблицы: `iceberg.ops.transfermarkt_core_pages_v1` (страницы),
  `iceberg.ops.transfermarkt_core_receipts_v1` (квитанции); платный трафик —
  `iceberg.ops.proxy_traffic_runs` (`source='transfermarkt'`).
- Сырьё: `s3://warehouse/raw/transfermarkt`; запись в Bronze идёт только из сохранённых оригиналов.

## Как устроено

- Изолированный контур: свой Airflow `transfermarkt-airflow` (metadb, scheduler, UI по профилю
  `ui` на 127.0.0.1:8084) и свой платный шлюз `transfermarkt_gw` (`--source-mode transfermarkt-only`).
- Код — замороженное дерево `/opt/transfermarkt/releases/release-<sha8>`; активное —
  `TRANSFERMARKT_RELEASE_ROOT` в `/etc/data-platform/transfermarkt.env`. Логи и состояние —
  `/root/transfermarkt-runtime`.
- DAG (все создаются на паузе):

| DAG | Расписание |
| --- | --- |
| [dag_ingest_transfermarkt](../../dags/dag_ingest_transfermarkt.py) (ежедневное автообновление [transfermarkt_daily_refresh_dag.py](../../dags/utils/transfermarkt_daily_refresh_dag.py), `TM_INGEST_ENGINE=daily_refresh`) | 04:00 UTC |
| [dag_discover_transfermarkt_registry](../../dags/dag_discover_transfermarkt_registry.py) | 13 слотов в сутки ([#2145](TRANSFERMARKT-DISCOVERY-2145.md)) |
| `dag_discover_transfermarkt_registry_manual` (тот же файл) | только по подтверждённым пакетам |
| [dag_backfill_transfermarkt](../../dags/dag_backfill_transfermarkt.py) | непрерывные порции |
| [dag_ingest_transfermarkt_achievements](../../dags/dag_ingest_transfermarkt_achievements.py) | ежечасно, до 45 мин |
| [dag_ingest_transfermarkt_referees](../../dags/dag_ingest_transfermarkt_referees.py) | `0 6 * * 0` |
| [dag_backfill_transfermarkt_referees](../../dags/dag_backfill_transfermarkt_referees.py) | история судей |
| [dag_dq_transfermarkt_referees](../../dags/dag_dq_transfermarkt_referees.py) | `0 1 * * *`, только чтение |
| [dag_transform_transfermarkt_silver](../../dags/dag_transform_transfermarkt_silver.py) | Charter §8 (16 таблиц Волны 1, `45 6 * * *` UTC, на паузе до пилота #2851) |

- Основной цикл: `wait_for_cycle_inputs` до часа ждёт `captures.json`, затем `run_bronze_cycle`
  сверяет цели с реестром, проверяет квитанции и пишет в Bronze. Пропуск страницы, отказ сайта или
  просроченный ответ останавливают задачу. Для записи нужны `TM_STANDING_POLICY_ENABLED` и точные
  таблицы в действующей политике.
- Доставка: автомат [auto_deliver.sh](../../deploy/transfermarkt/auto_deliver.sh) (cron `*/5`) ставит
  `origin/master`, когда полоса ingest/backfill свободна, и откатывает при провале; одна попытка на
  SHA. Ручной выкат — [freeze_release.sh](../../deploy/transfermarkt/freeze_release.sh) →
  [deploy.sh](../../deploy/transfermarkt/deploy.sh). Действующий режим — `delivery_mode` в handoff.
  Общие правила — [контракт автодоставки](../../deploy/shared/auto_deliver_contract.md).

## Как запустить и остановить

Любой запуск, снятие паузы, доставка и запись в Bronze влияют на production и
**требуют разрешения владельца**.

- Проверка на сохранённых страницах без записи: архив со штатным `manifest.json` в
  `/opt/airflow/logs/transfermarkt-core/replays/<package>`, затем ручной запуск
  `dag_ingest_transfermarkt` с параметрами `package`, `league`, `season`; число строк — в XCom.
- Публикация реестра и captures: `python -m dags.scripts.stage_transfermarkt_bronze_cycle registry`,
  затем `captures` с `--started-at`, `--attempts`, `--traffic` — под пользователем Airflow, по
  [deploy README](../../deploy/transfermarkt/README.md).
- Снятие паузы DAG — через изолированный Airflow и только после bounded E2E с квитанцией,
  readback и DQ.
- Ручной выкат: `bash deploy/transfermarkt/freeze_release.sh <sha>`, затем
  `bash deploy/transfermarkt/deploy.sh <release-root> [<old-release-root>]`. Коды: 2 — предпосылки,
  4 — контур занят, 5 — шлюз, 6 — импорт или приёмка, 7 — паузы.
- Остановка доставки — файл `auto-deliver/transfermarkt-auto-deliver.off` (автомат ставит его сам
  после трёх провалов подряд). Флаг дренажа `gateway-state/delivery-drain-until` ставит и снимает
  только автомат.
- Учения отката: `auto_deliver.sh --drill-rollback`.

## Как проверить состояние

Только чтение, около 2 минут:

```bash
bash deploy/transfermarkt/postdeploy_checks.sh        # дерево, монтирования, шлюз, DAG; код 1 — расхождение
docker exec transfermarkt-airflow-metadb psql -U airflow -d airflow -At \
  -c "SELECT dag_id, is_paused FROM dag WHERE dag_id LIKE '%transfermarkt%'"
/root/.claude/bin/trino-ro.sh "SELECT count(*), max(captured_at), max(acknowledged_at) FROM iceberg.ops.transfermarkt_core_pages_v1"
/root/.claude/bin/trino-ro.sh "SELECT run_date, sum(provider_metered_bytes) FROM iceberg.ops.proxy_traffic_runs WHERE source = 'transfermarkt' AND run_date >= current_date - INTERVAL '7' DAY GROUP BY 1 ORDER BY 1"
deploy/transfermarkt/rotate_state.sh --dry-run          # что удалила бы ротация
```

- Журналы доставки: `/root/transfermarkt-runtime/deploy.log` и
  `auto-deliver/transfermarkt-window-<дата>T<ЧЧММ>.env`.
- Покрытие всех источников (строка Transfermarkt — издания live core, ~5 минут):
  `python scripts/coverage_report.py --host-read-only`.

## Что нельзя

- Включать расписание или снимать паузу DAG без решения владельца; массовая история и backfill
  прошлых сезонов — отдельное решение.
- Трогать общий стек: `make up/down`, голый `docker compose up`, подключение TM к общему scheduler.
  Только свои проекты `transfermarkt-airflow` и `transfermarkt-gw`.
- Запускать python/pytest в `/opt/transfermarkt/releases/*` или править замороженное дерево.
- Обходить паузу шлюза при `human_verification` и серии отказов, решать CAPTCHA, ходить на сайт
  без шлюза. Без metered-прокси и raw store раннер работает только в режиме отказа.
- Писать в таблицы вне действующей standing policy; расширять политику, лимиты и бюджет без владельца.
- Запускать вручную `dag_discover_transfermarkt_registry`; длинный обход — только через
  `_manual` и по подтверждённым пакетам.
- Писать в поддержку Transfermarkt.
- Судьи: без матчей, назначений и событий матчей. Слухи не пишутся в `transfer_events`.
- Читать или выводить `/etc/data-platform/transfermarkt.env`, пулы прокси и токены шлюза.

## Подробности (справка)

- [deploy/transfermarkt/README.md](../../deploy/transfermarkt/README.md) — контур, основной сбор, установка, автомат, дренаж.
- [configs/transfermarkt/README.md](../../configs/transfermarkt/README.md) — знаменатель TSV и реестра, формат.
- [TRANSFERMARKT-DISCOVERY-2145.md](TRANSFERMARKT-DISCOVERY-2145.md) — порции discovery, слоты, ручной режим.
- [transfermarkt-achievements.md](transfermarkt-achievements.md), [transfermarkt-referees.md](transfermarkt-referees.md),
  [transfermarkt-rumours.md](transfermarkt-rumours.md), [TRANSFERMARKT-CLUB-VALUES-2291.md](TRANSFERMARKT-CLUB-VALUES-2291.md),
  [transfermarkt-club-stadiums.md](transfermarkt-club-stadiums.md) — разделы.
- [core.py](../../scrapers/transfermarkt/core.py), [section_contracts.py](../../scrapers/transfermarkt/section_contracts.py) —
  наблюдения ядра и контракты разделов.
