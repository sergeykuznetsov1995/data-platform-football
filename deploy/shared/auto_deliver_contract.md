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

## Пилотная реализация: SofaScore

- Классификатор: [safe_auto_deliver_guard.py](../sofascore/safe_auto_deliver_guard.py)
- Коды возврата CLI:
  - `0` — `AUTO_SAFE` или `NO_SOURCE_CHANGES`
  - `10` — `NEEDS_OWNER` (штатный hold до слова владельца)
  - `2` — ошибка аргументов или `git`
- Пример запуска:
  ```bash
  python3 deploy/sofascore/safe_auto_deliver_guard.py \
    --repo /root/data-platform-football \
    --prod-sha 2f8a095f --target-sha HEAD --json
  ```
