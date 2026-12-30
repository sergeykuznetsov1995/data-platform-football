# Скрипты мониторинга, резервного копирования и обслуживания хоста (`deploy/watchdog/`)

Эта папка хранит версионируемые копии боевых скриптов из `/root/watchdog/` (этап 1 ревью инфраструктуры от 30.12.2026).

> **Важно:** файлы здесь — каноническая копия в Git. Они **не** заменяют автоматически скрипты в `/root/watchdog/` — синхронизация на хост выполняется отдельным шагом с проверкой и разрешением владельца.

## Карта боевых скриптов и расписаний

| Скрипт в `deploy/watchdog/` | Живой путь на хосте | Расписание / вызов | Назначение |
| --- | --- | --- | --- |
| `status_page.py` | `/root/watchdog/status_page.py` | `25,55 * * * *`; утренний дайджест `09:00 МСК` | Страница `/status/` и ежедневная сводка в Telegram (0 запросов к Trino) |
| `morning_report.py` | `/root/watchdog/morning_report.py` | Совместимая обёртка | Перенаправляет ручной вызов в `status_page.py --notify` |
| `hourly_state.py` | `/root/watchdog/hourly_state.py` | `5 * * * *` | Часовой журнал состояния хоста и метабаз (без Trino) |
| `empty_runs_watch.py` | `/root/watchdog/empty_runs_watch.py` | `13,43 * * * *` | Тревога после 3 пустых успешных прогонов подряд |
| `worktree_janitor.py` | `/root/watchdog/worktree_janitor.py` | `05:00 UTC` (`08:00 МСК`) | Уборка слитых worktree |
| `pin_cpus.sh` | `/root/watchdog/pin_cpus.sh` | `2,12,22,32,42,52 * * * *` | Гибкие веса CPU на все 16 ядер (`2048`/`1024`/`256`, откат `--legacy-pin`) |
| `night_runner.sh` | `/root/watchdog/night_runner.sh` | `04:15 UTC` (`07:15 МСК`) | Ночной прогон компакции Bronze (состояние в `/var/lib/dpf/watchdog/night-runner`) |
| `stage2_cutover.sh` | Запускается вручную с `--check`/`--apply` | Разовое переключение Этапа 2 | Отвязка живых служб и cron от `.local/` + перевод на гибкие веса CPU |
| `stage3_timers_cutover.sh` | Запускается вручную с `--check`/`--apply`/`--rollback` | Переключение Этапа 3 | Перевод `identity-airflow` и `sofifa-airflow` на разовые systemd-таймеры с откатом |
| `stage4_wave1_cutover.sh` | Запускается вручную с `--check`/`--apply`/`--cleanup-legacy`/`--rollback` | Переключение Этапа 4 (Волна 1) | Перенос ESPN, ClubElo и Understat в `/opt/` + `/var/lib/dpf/` + `/usr/local/libexec/` и установка `safe_auto_deliver_guard.py` |
| `stage4_wave2a_cutover.sh` | Запускается вручную с `--check`/`--apply-archive`/`--apply-whoscored`/`--cleanup-whoscored-legacy`/`--rollback` | Переключение Этапа 4 (Волна 2a) | Архивация 4 неактивных папок `/root`, обновление бэкапа/сторожей и fail-closed перенос WhoScored |
| `stage4_wave2b_cutover.sh` | Запускается вручную с `--check`/`--apply-clubelo-gw`/`--apply-transfermarkt`/`--apply-all`/`--cleanup-legacy`/`--rollback` | Переключение Этапа 4 (Волна 2b) | Перенос Transfermarkt runtime и шлюза ClubElo в `/opt/`, `/var/lib/dpf/`, `/etc/data-platform/` и `/usr/local/libexec/` с откатом |
| `audit_local_cleanup.py` | Запускается вручную (строго read-only) | Аудит перед уборкой | Классификация `.local/tasks/`, остановленных контейнеров и `worktrees` |
| `acceptance_stale_check.py` | `/root/watchdog/acceptance_stale_check.py` | Временно выключен в cron | Проверка зависших приёмок |
| `platform_backup.sh` | `/root/watchdog/platform_backup.sh` | `20:10 UTC` (`23:10 МСК`) | Ночной полный бэкап БД, filer, метаданных Iceberg и конфигов |
| `platform_backup_metadata.py` | `/root/watchdog/platform_backup_metadata.py` | Помощник `platform_backup.sh` / `restore_drill` | Обход метаданных Iceberg с ограниченной распаковкой gzip |
| `platform_offsite_sync.sh` | `/root/watchdog/platform_offsite_sync.sh` | Вызывается из `platform_backup.sh` | Выгрузка бэкапа во внешнее хранилище (`restic`) |
| `platform_offsite_check.sh` | `/root/watchdog/platform_offsite_check.sh` | `22:05 UTC` (`01:05 МСК`) | Проверка успешности сегодняшней внешней копии |
| `platform_offsite_prune.sh` | `/root/watchdog/platform_offsite_prune.sh` | Воскресенье `04:00 UTC` (`07:00 МСК`) | Очистка старых снимков `restic` (`7 daily + 4 weekly`) |
| `platform_restore_drill.sh` | `/root/watchdog/platform_restore_drill.sh` | Воскресенье `21:00 UTC` (`00:00 МСК`) | Еженедельная учебная проверка восстановления |
| `platform_restore_verify_table.py` | `/root/watchdog/platform_restore_verify_table.py` | Помощник `platform_restore_drill.sh` | Проверка чтения Iceberg `StaticTable` при учебной проверке |
| `platform_stage_cleanup.py` | `/root/watchdog/platform_stage_cleanup.py` | Суббота `20:50 UTC` (`23:50 МСК`) | Чистка устаревших `__stg_`-таблиц (исключая `fbref_*`) |
| `clubelo_stall_watch.py` | `/root/watchdog/clubelo_stall_watch.py` | `40 * * * *` | Сторож простоя ClubElo |
| `fotmob_red_wave_watch.py` | `/root/watchdog/fotmob_red_wave_watch.py` | `3,18,33,48 * * * *` | Сторож красных волн FotMob |
| `fotmob_backup.sh` | `/root/watchdog/fotmob_backup.sh` | `02:33 UTC` (`05:33 МСК`) | Ночной бэкап состояния FotMob |

## Уже версионированные соседние скрипты

- ESPN stall watch: `deploy/espn/espn_stall_watch.py`
- FotMob compaction / window alert: `deploy/fotmob/compaction.sh`, `deploy/fotmob/window_alert.sh`
- SofaScore watchdogs: `deploy/sofascore/pipeline_watchdog.py`, `deploy/sofascore/gateway_lease_watchdog.py`
- ClubElo Trino RO wrapper / load meter: `deploy/clubelo/clubelo_trino_ro.sh`, `deploy/clubelo/trino_load_meter.py`
- Приёмник событий Trino: `scrapers/fotmob/load_meter_receiver.py`

> **Предупреждение:** НЕ останавливайте `fotmob-meter-receiver.service` (`172.22.0.1:18084`) — хотя cron-поллеры `fotmob_meter*` отключены 30.12.2026, сам приёмник обслуживает общие счётчики `clubelo_trino_meter` и `sofascore_trino_meter`.

## Зависимости на `.local/` (отвязываются на этапе 2 через `deploy/data_platform/` и `stage2_cutover.sh`)

1. `trino-484.yaml` внутри `.local/tasks/1896/trino-upgrade-query-20261110/canary/` → `deploy/data_platform/prod.override.yaml`
2. `.local/tasks/1892/night_runner.sh` → `deploy/watchdog/night_runner.sh` + `/var/lib/dpf/watchdog/night-runner/`
3. `.local/tasks/1937/pin_cpus.log` → `/var/lib/dpf/watchdog/pin_cpus.log`
4. `.local/tasks/2278-understat-recovery/*/api-receipt.json` → `/var/lib/dpf/watchdog/understat-2278-api-receipt.json`
5. `.local/runtime/sofascore-pipeline-watchdog/` → `/var/lib/dpf/sofascore/pipeline-watchdog/`
