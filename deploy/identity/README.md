# Изолированный контур `identity-airflow` (Epic `#2883`, P4b `#2888`)

| Файл | Назначение |
| --- | --- |
| `airflow.compose.yaml` | Compose-стек: своя `identity-airflow-metadb`, `airflow-init` (пул `identity_writer = 1`), `airflow-scheduler` (6 ГБ RAM, `dp-storage`, без `dp-backend`), опциональный `ui` |
| `.airflowignore` | Точное RE2-дополнение: пускает в DagBag только `dag_identity_daily.py` |
| `identity.env.example` | Шаблон `/etc/data-platform/identity.env` (пути по `#2882`: `/opt/dpf/...`, `/var/lib/dpf/identity/...`, защищённый доступ Trino HTTPS `8443` через `IDENTITY_TRINO_PASSWORD`) |

Боевой ежедневный запуск (`dag_identity_daily`, стоит на паузе до отдельного разрешения владельца) читает свежие срезы Silver и обновляет view `identity.current_*` через защищённое подключение Trino HTTPS `8443` с паролем (`identity/trino_client.py`) и инкрементальный резолвер (`identity/daily_extract.py`, `identity/daily_resolver.py`).

Полный регламент боевого выката (Этапы 2–3) — в [`docs/operations/identity-production.md`](../../docs/operations/identity-production.md).
