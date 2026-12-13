"""
Iceberg Maintenance DAG
=======================

Weekly bounded Silver/Gold compaction plus `expire_snapshots` and
`remove_orphan_files` over every table in `iceberg.{bronze,silver,gold}`.
The `iceberg.ops` journals (including `sofascore_capture_manifest`, formerly a
separate weekly task here) are maintained daily by `maintain_ops` in
`dag_iceberg_maintenance_daily.py` (full optimize + expire 3d, no orphan cleanup).

Why
---
Iceberg never garbage-collects old snapshots on its own. DAGs that do
delete-then-insert (e.g. `dag_ingest_whoscored`) accumulate old warehouse
objects indefinitely — `bronze.whoscored_events` reached a 12 538-file / 26 GB
warehouse footprint while current data was only 49 MB, exhausting the host
disk.

Retention threshold: 30d for the weekly sweep — страховка для time-travel
rollback на time-window E1-E7 этапов medallion-redesign'а (см.
`docs/MEDALLION_REDESIGN_ROADMAP.md` E0). Высокочастотные bronze-таблицы
дополнительно подметаются ежедневно из `dag_iceberg_maintenance_daily.py`:
WhoScored сохраняет 14d для оперативного rollback, остальные источники — 3d.
Это ограничивает metadata churn между weekly run'ами.

Schedule: Wednesdays 15:30 UTC (18:30 MSK) — quiet mid-week afternoon window
after 10:00–14:45 UTC WhoScored and 12:00–15:00 UTC FBref complete, avoiding
Sunday 20:10 UTC `platform_backup.sh` and 21:00 UTC `platform_restore_drill.sh`.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.default_args import SILVER_ARGS


def _maintain(**_ctx) -> Dict[str, Any]:
    # Lazy import so DAG parse stays cheap and never pulls scrapers/__init__.
    from utils.maintenance_tasks import maintain_iceberg_tables

    # Bronze rewrites belong to the bounded 00:00–02:00 UTC nightly pass.
    logical_date = _ctx.get("logical_date")
    rotation = logical_date.date().toordinal() // 7 if logical_date is not None else None
    result = maintain_iceberg_tables(
        compact_live_files=True, compaction_schemas=("silver", "gold"),
        compaction_rotation=rotation,
    )
    if result["failures"]:
        # Any partial failure must reach the normal Airflow alert callback;
        # returning a green maintenance DagRun would hide accumulating metadata.
        from airflow.exceptions import AirflowFailException

        raise AirflowFailException(
            f"Iceberg maintenance had {len(result['failures'])} table failure(s); see logs"
        )
    return result


with DAG(
    dag_id="dag_iceberg_maintenance",
    default_args=SILVER_ARGS,
    description="Weekly generic Iceberg cleanup for bronze/silver/gold",
    schedule="30 15 * * 3",  # Wednesday 15:30 UTC (18:30 MSK) — off Sunday 20:10 backup & 21:00 DR drill
    start_date=datetime(2026, 5, 1),
    catchup=False,
    max_active_runs=1,
    tags=["maintenance", "iceberg", "cleanup"],
    doc_md=__doc__,
) as dag:
    PythonOperator(
        task_id="maintain_iceberg_tables",
        python_callable=_maintain,
        pool="iceberg_maintenance_pool",
        # One task sweeps ~400 tables incl. orphan scans; the 30 min
        # SILVER_ARGS default is too short for it.
        execution_timeout=timedelta(hours=3),
    )
