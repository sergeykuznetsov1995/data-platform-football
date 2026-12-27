# Изолированный контур `identity-airflow` (Epic `#2883`, P4b `#2888`)

| Файл | Назначение |
| --- | --- |
| `airflow.compose.yaml` | Compose-стек: своя `identity-airflow-metadb`, `airflow-init` (пул `identity_writer = 1`), `airflow-scheduler` (6 ГБ RAM, `dp-storage`, без `dp-backend`), опциональный `ui` |
| `.airflowignore` | Точное RE2-дополнение: пускает в DagBag только `dag_identity_daily.py` |
| `identity.env.example` | Шаблон `/etc/data-platform/identity.env` (пути по `#2882`: `/opt/dpf/...`, `/var/lib/dpf/identity/...`) |

Полный регламент боевого выката (Этап 2) — в [`docs/operations/identity-production.md`](../../docs/operations/identity-production.md).
