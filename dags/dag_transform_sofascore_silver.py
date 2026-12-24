"""SofaScore Silver transformation DAG — 18 Charter §8 tables under src_sofascore (#2830, epic #2826).

Built on ``utils.silver_core_runner`` via ``utils.sofascore_silver_tasks`` under
the ``src_sofascore`` Trino principal without touching sealed
``utils.silver_tasks`` or A/B slots:

  1. ``silver_transforms`` (TaskGroup, serialized via ``pool='silver_compute'``
     and ``max_active_tasks=1``):
     - 11 ``[bronze_season]``-partitioned tables (`.sql.j2`): full ~62-season
       Bronze signals -> dirty-season stage -> per-partition >= 95%
       completeness guard -> ``DELETE + INSERT`` with automatic OOM split
       down to 1 season under 3GB/5GB Trino. Supports bounded canary runs via
       ``bronze_seasons`` without wiping out-of-scope seasons.
     - 7 unpartitioned tables (`.sql`): atomic ``CREATE OR REPLACE TABLE`` on
       Bronze signal or SQL template SHA change (or ``force_rebuild=True``).
  2. ``reconcile_sofascore_silver_with_bronze``: proves 18/18 row & distinct-PK
     parity vs Bronze, 0 duplicate natural keys, 0 NULL keys or
     ``_silver_created_at``, and reports explicit audit counters (legacy orphan
     player stats without events, ``player_ratings`` fallback delta,
     ``kickoff_time_plausible = false``, and heatmaps ``ok/empty/not_found``).
  3. ``record_sofascore_revision_log``: diffs match date/kickoff, score, and
     status against ``ops.sofascore_match_snapshot``, writes revisions to
     ``ops.sofascore_match_revision_log``, and refreshes the snapshot atomically.

Schedule: ``15 6 * * *`` UTC (09:15 MSK) — outside daily Iceberg maintenance
(02:45–05:00 UTC), outside Sunday weekly maintenance (19:15–22:30 UTC), and
outside ``dag_refresh_sofascore_all_mens`` (00:30/08:30/15:30 UTC). Created
paused until C5 (#2831).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from utils.default_args import SILVER_ARGS
from utils.silver_core_runner import SILVER_COMPUTE_POOL
from utils.sofascore_silver_tasks import (
    DEFAULT_MAX_PARTITIONS_PER_BATCH,
    MAX_PARTITIONS_PER_BATCH_CAP,
    SOFASCORE_SILVER_TABLES,
    reconcile_sofascore_silver_with_bronze,
    record_sofascore_revision_log,
    run_sofascore_silver_transform,
)

# 15 6 * * * UTC = 09:15 MSK: outside daily (02:45-05:00 UTC) & Sunday weekly
# (19:15-22:30 UTC) Iceberg maintenance blackouts, and after morning
# dag_refresh_sofascore_all_mens (00:30 UTC = 03:30 MSK).
SOFASCORE_SILVER_SCHEDULE = "15 6 * * *"
PARTITIONED_EXECUTION_TIMEOUT = timedelta(hours=3)
UNPARTITIONED_EXECUTION_TIMEOUT = timedelta(hours=1)
RECONCILE_EXECUTION_TIMEOUT = timedelta(hours=1)
REVISION_LOG_EXECUTION_TIMEOUT = timedelta(minutes=30)

DAG_DEFAULT_ARGS = {
    **SILVER_ARGS,
    "pool": SILVER_COMPUTE_POOL,
}

with DAG(
    dag_id="dag_transform_sofascore_silver",
    default_args=DAG_DEFAULT_ARGS,
    description=(
        "Transform SofaScore Bronze into 18 Charter §8 Silver Iceberg tables "
        "under src_sofascore with staged dirty-season rebuilds, reconciliation "
        "and revision_log (#2830)"
    ),
    schedule=SOFASCORE_SILVER_SCHEDULE,
    start_date=datetime(2026, 12, 24),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["transform", "sofascore", "silver", "football", "trino"],
    params={
        "bronze_seasons": Param(
            default=[],
            type="array",
            description=(
                "Optional list of Bronze season partition keys (e.g. [\"2526\"]) "
                "for bounded canary runs; empty = all seasons"
            ),
        ),
        "max_partitions_per_batch": Param(
            default=DEFAULT_MAX_PARTITIONS_PER_BATCH,
            type="integer",
            minimum=1,
            maximum=MAX_PARTITIONS_PER_BATCH_CAP,
            description=(
                "Maximum number of dirty bronze_season partitions per staged wave "
                "(heavy match tables cap automatically at 4)"
            ),
        ),
        "force_rebuild": Param(
            default=False,
            type="boolean",
            description=(
                "Force rebuild of in-scope partitions/tables even when Bronze "
                "signal and SQL hash match build_state"
            ),
        ),
        "allow_shrink": Param(
            default=False,
            type="boolean",
            description=(
                "Manual override to allow >= 5% row shrinkage or vanished season "
                "pruning (completeness guard stays enforced by default)"
            ),
        ),
    },
    doc_md="""
    ## SofaScore Silver Core (18 tables, Charter §8 — #2830 / epic #2826)

    Rebuilds the 18 `iceberg.silver.sofascore_*` tables declared in
    `configs/medallion/sofascore_silver/core_schema.yaml` under the dedicated
    `src_sofascore` Trino principal (`pool=silver_compute`):

    1. `silver_transforms`:
       - 11 `[bronze_season]`-partitioned tables: full ~62-season Bronze signals,
         staged dirty-season CTAS + per-partition >= 95% completeness guard
         before `DELETE + INSERT`, with automatic OOM halving down to 1 season.
       - 7 unpartitioned tables: atomic `CREATE OR REPLACE` on signal or SQL
         SHA-256 change.
    2. `reconcile_sofascore_silver_with_bronze`: 18/18 Bronze parity, 0 duplicate
       or NULL natural keys / `_silver_created_at`, plus audit counters (legacy
       orphans without events, `player_ratings` delta, implausible kickoffs,
       heatmaps `ok/empty/not_found`).
    3. `record_sofascore_revision_log`: logs match date/kickoff/score/status
       revisions against `ops.sofascore_match_snapshot` into
       `ops.sofascore_match_revision_log`.

    Schedule `15 6 * * *` UTC (09:15 MSK) stays paused until C5 (#2831).
    """,
) as dag:
    with TaskGroup(group_id="silver_transforms") as transforms_group:
        for spec in SOFASCORE_SILVER_TABLES:
            timeout = (
                PARTITIONED_EXECUTION_TIMEOUT
                if spec.partition_columns
                else UNPARTITIONED_EXECUTION_TIMEOUT
            )
            PythonOperator(
                task_id=spec.task_id,
                python_callable=run_sofascore_silver_transform,
                op_kwargs={"table_name": spec.table_name},
                pool=SILVER_COMPUTE_POOL,
                execution_timeout=timeout,
            )

    reconcile_task = PythonOperator(
        task_id="reconcile_sofascore_silver_with_bronze",
        python_callable=reconcile_sofascore_silver_with_bronze,
        pool=SILVER_COMPUTE_POOL,
        execution_timeout=RECONCILE_EXECUTION_TIMEOUT,
    )

    revision_log_task = PythonOperator(
        task_id="record_sofascore_revision_log",
        python_callable=record_sofascore_revision_log,
        pool=SILVER_COMPUTE_POOL,
        execution_timeout=REVISION_LOG_EXECUTION_TIMEOUT,
    )

    transforms_group >> reconcile_task >> revision_log_task
