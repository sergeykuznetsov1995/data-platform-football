# Единый контракт Safe Auto-Deliver (`master → prod`)

Цель: доставлять контрактно-совместимые low-risk правки из `master` в рабочий контур автоматически без участия владельца, а любые изменения контракта, схемы, бюджета, расписания или DML — гарантированно удерживать и ставить в очередь решений `/status/`.

## Граница классификации

### 1. `AUTO_SAFE` (разрешена автодоставка)
Коммит в `origin/master` может доставляться автоматом источника в разрешённое окно при одновременном выполнении условий:
1. Обязательные проверки GitHub CI на этом `SHA` зелёные.
2. Изменения относятся к допустимому контуру источника и **не** затрагивают общее ядро (`scrapers/base/**`, `scrapers/utils/**`, `deploy/shared_writer/**`).
3. Нет смены `PARSER_VERSION` / `SCHEMA_VERSION`, DDL/схемы таблиц Bronze или Silver, `workload_policy` / бюджетов / лимитов трафика, расписания DAG (`schedule`, `max_active_runs`, пулы), `compose.yaml` / `.env` / скриптов самого деплоя и деструктивных DML (`DROP TABLE`, `DELETE FROM`, `TRUNCATE`).
4. Автомат выполняет pre-check свободного контура, `postdeploy_checks` после выката и **немедленный автооткат** на `prev_sha` при любом сбое.

### 2. `NEEDS_OWNER` (автоматическая пауза + очередь решений)
При срабатывании любого из триггеров:
- изменение политики трафика/бюджета (`configs/<src>/workload_policy.json` и т.п.);
- изменение рецепта/окружения/деплоя (`deploy/<src>/*.compose.yaml`, `*.env.example`, `deploy.sh`, `auto_deliver.sh`);
- правка общего кода (`scrapers/base/**`, `scrapers/utils/**`, `deploy/shared_writer/**`);
- правка `PARSER_VERSION` / `SCHEMA_VERSION`, расписаний/пулов DAG или DDL/DML;
- правка определения таблиц/схем в контрактах источника (например `scrapers/sofascore/manifest.py`).

Автодоставка **не запускается**, источник помечается `needs_owner=true` с конкретной причиной (`owner_reasons`) в сводке `/status/` и утреннем Telegram-дайджесте (`09:00 МСК`).

## Единая реализация для всех контуров

- Единый классификатор и верификатор GitHub CI: [safe_auto_deliver_guard.py](safe_auto_deliver_guard.py) (совместимый пилот SofaScore: [deploy/sofascore/safe_auto_deliver_guard.py](../sofascore/safe_auto_deliver_guard.py)).
- Поддерживаемые контуры (`--source`): `clubelo`, `espn`, `fbref`, `fotmob`, `sofascore`, `transfermarkt`, `understat`, `whoscored`.
- Проверка GitHub CI (`--check-ci` / `--only-ci`): fail-closed сверка Check Runs (`unit-suite` обязателен в статусе `completed/success`, учёт перезапусков по максимальному `id`, отсутствие упавших проверок и commit statuses) на точном 40-символьном `target_sha`.
- Очередь решений и ручной допуск владельца (`--state-dir <STATE>`):
  - атомарная запись `<STATE>/<source>-needs-owner.json` для `/status/` и утреннего дайджеста;
  - одноразовый явный допуск конкретного коммита владельцем через файл `<STATE>/<source>-owner-approved-<40-char-sha>` (переводит `NEEDS_OWNER → OWNER_APPROVED`, но **не** отменяет обязательную проверку зелёного GitHub CI при `--check-ci`).
- Коды возврата CLI:
  - `0` — `AUTO_SAFE`, `NO_SOURCE_CHANGES` или `OWNER_APPROVED` (и `CI_GREEN`, если включён `--check-ci`/`--only-ci`)
  - `10` — `NEEDS_OWNER` (штатный hold до решения владельца, без сжигания `attempted-*`)
  - `11` — `CI_PENDING` (проверки GitHub CI ещё выполняются; повтор на следующем тике без сжигания `attempted-*`)
  - `12` — `CI_FAILED` (упавший GitHub CI на `target_sha`; выкат запрещён)
  - `2` — ошибка аргументов, `git` или GitHub API (fail-closed, выкат запрещён)
- Запрет root self-overwrite: автоматы доставки не перезаписывают свои исполняемые файлы на хосте из `origin/master`; расхождение установленного автомата с релизом удерживается до ручной синхронизации владельцем.
- Пример запуска:
  ```bash
  python3 deploy/shared/safe_auto_deliver_guard.py \
    --source sofascore \
    --repo /root/data-platform-football \
    --prod-sha 2f8a095f --target-sha HEAD \
    --state-dir /var/lib/sofascore-auto-deliver \
    --check-ci --json
  ```
