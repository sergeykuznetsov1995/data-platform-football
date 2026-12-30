# Изолированный контур SoFIFA v2 (`sofifa-airflow`)

Отдельный Airflow-контур сбора SoFIFA v2 Bronze (эпик `#2868`, Волна 3) по
целевой раскладке `#2882`: релизы кода в `/opt/sofifa/releases/release-<sha8>`,
долгоживущее состояние в `/var/lib/dpf/sofifa/{logs,raw,checkpoints}`,
конфигурация и секреты в `/etc/data-platform/sofifa.env`.

Полный эксплуатационный паспорт, первичная установка, bounded canary и
чек-лист допуска — в [sofifa-production.md](../../docs/operations/sofifa-production.md).

## Особенности изоляции

- **Zero-Trino:** в контуре нет `TRINO_*` переменных; запись всех 7 таблиц v2
  идёт напрямую через `PyIcebergBronzeWriter` в Lakekeeper REST + SeaweedFS S3
  по сети `dp-storage`.
- **Zero-Proxy:** нет шлюза прокси, `*_PROXY*` и `FLARESOLVERR*`; транспорт
  `SoFIFATransport` отключает `trust_env` и останавливается fail-closed при
  любой блокировке.
- **Один DAG в DagBag:** RE2-совместимый `.airflowignore` оставляет видимым
  только `dag_ingest_sofifa_v2.py` (создаётся на паузе).
- **Без `dp-backend`:** своя Postgres metadb (`sofifa-airflow-metadb`, том
  `sofifa_airflow_pgdata`), опциональный UI на `127.0.0.1:8086`.

## Состав каталога

| Файл | Назначение |
| --- | --- |
| `airflow.compose.yaml` | Compose-рецепт проекта `sofifa-airflow` (metadb, init, scheduler, UI profile) |
| `.airflowignore` | Точное RE2-дополнение: пускает в DagBag только `dag_ingest_sofifa_v2.py` |
| `sofifa.env.example` | Шаблон переменных `/etc/data-platform/sofifa.env` (только ключи `SOFIFA_*`) |
| `env.sh` | Строгий загрузчик env-файла, замок выката, проверки маунтов и чистоты окружения |
| `freeze_release.sh` | Заморозка неизменяемого релиза `release-<sha8>` с правами `755` |
| `deploy.sh` | Безопасный выкат/откат с паузой, проверкой простоя, `--no-deps` и приёмкой |
| `postdeploy_checks.sh` | Read-only проверка маунтов, сетей, `import_error=0`, пула и прав `uid 50000` |
| `safe_auto_deliver_guard.py` | Классификатор `AUTO_SAFE` / `NEEDS_OWNER` по [контракту автодоставки](../shared/auto_deliver_contract.md) |
| `oneshot.compose.yaml` | Одиночный сервис `sofifa-runner` (4 ГБ RAM, Zero-Trino, Zero-Proxy, без `metadb`/`scheduler`) |
| `run_oneshot.sh` | Разовый запуск `run_sofifa_v2_scraper.py` с fail-closed проверкой квитанции и `timer_last.json` |
| `dpf-sofifa-collect.service` / `.timer` | Воскресенье `05:20 UTC` (`08:20 МСК`), `Persistent=false`, **выключен по умолчанию** |
