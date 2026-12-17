# WhoScored production operations — RETIRED (`#1493`)

> [!IMPORTANT]
> Старый контракт `#954` (платный шлюз, `direct_then_paid`, daily issuer, BuildKit provenance и церемония допуска `ready-v1`) **выведен из эксплуатации** решениями эпика `#1457` (`#1473`, `#1487`, `#1493`). Не выполняйте команды выпуска, промоушена или переключения контейнеров из архива `#954`.

## Действующая документация WhoScored Bronze

1. **Единственный действующий паспорт и операторский runbook:** [whoscored-bronze.md](whoscored-bronze.md) — раскладка изолированного контура `/root/whoscored-1017-runtime`, инварианты записи и бюджета Trino (`src_whoscored`), знаменатель, две полосы (`dag_ingest_whoscored` и `dag_backfill_whoscored`), учёт байт (`request_ledger.day.json`), быстрая read-only проверка за 2 минуты, известные пропуски и история ревью.
2. **Устройство compose-проектов контура и часовой автодоставки:** [deploy/whoscored/README.md](../../deploy/whoscored/README.md).
3. **Текущий `prod_sha`, окна приёмки и разрешения владельца на хосте:** `/root/handoffs/whoscored-latest.md`.
4. **Реестр санкционированных исторических пропусков:** [whoscored-events-backfill-known-missing.md](../decisions/whoscored-events-backfill-known-missing.md).

## Граница ответственности `#1493` и `#1489` (PR-C)

- Владелец операторской документации, списания старого паспорта и описаний OpenMetadata — **`#1493`**.
- Удаление остаточных артефактов церемонии `#954` на общем стеке (`scrapers/whoscored/runtime_contract.{py,lock}`, `docker/images/airflow/whoscored_runtime_startup.py`, `deploy/whoscored/gateway.compose.yaml`, `.github/workflows/whoscored-ci.yml` и связанных legacy-тестов) выполняется отдельной согласованной операцией **`#1489` (PR-C)**.
- Исторический текст `#954` сохранён только для архивной справки в [whoscored-production-954-retired.md](whoscored-production-954-retired.md).
