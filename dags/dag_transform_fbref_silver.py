"""FBref Silver hybrid transformation DAG — 19 Charter §8 tables under src_fbref (#2716, epic #2712).

Uses the dedicated standalone runner (``utils.fbref_silver_tasks``) under the
``src_fbref`` Trino principal without touching the sealed ``utils.silver_tasks``:

  1. ``check_fbref_bronze_ready`` (ShortCircuitOperator): blocks/retries if any
     FBref Bronze writer or daily Iceberg maintenance DAG is actively running,
     selects the latest valid immutable ``fbref_target_scope`` generation,
     computes a semantic ``scope_hash`` (independent of ``control_run_id``),
     checks freshness and 95% scope completeness, verifies Bronze anchors, and
     pins one ``control_run_id`` for the entire DagRun.
  2. ``silver_transforms`` (TaskGroup, serialized at DAG level via
     ``max_active_tasks=1``):
     - 7 partitioned tables (``partitioning: [season]``): dirty-season detection
       via ``ops.fbref_silver_build_state`` -> stage table -> completeness guard
       (>= 95%, manual override ``allow_shrink``) -> ``DELETE + INSERT`` per
       ``season`` (state-floored retry guard).
     - 12 unpartitioned tables (``partitioning: []``): atomic ``CREATE OR REPLACE
       TABLE`` only when Bronze watermark or template SHA-256 changes (or
       ``force_rebuild=True``).
  3. ``reconcile_fbref_silver_with_bronze``: proves 100% key parity across all
     19 Silver tables vs fenced Bronze, 0 duplicate natural keys, 0 NULL keys
     or ``_silver_created_at``, and audits failed ``TRY_CAST`` rates.
  4. ``record_fbref_revision_log``: diffs match date/score against
     ``ops.fbref_match_snapshot``, writes changes to
     ``ops.fbref_match_revision_log``, and refreshes the snapshot.

Schedule: ``0 4 * * *`` (04:00 UTC / 07:00 MSK) — in the quiet window after
``dag_iceberg_maintenance_daily`` (03:00–03:30 UTC), outside 03:00–05:00 MSK
(00:00–02:00 UTC) compaction, and 2 hours before ``dag_ingest_fbref`` (06:00 UTC).
Created paused until C5 (#2717).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.utils.task_group import TaskGroup

from utils.default_args import SILVER_ARGS
from utils.fbref_silver_tasks import (
    FBREF_SILVER_TABLES,
    check_fbref_bronze_ready,
    reconcile_fbref_silver_with_bronze,
    record_fbref_revision_log,
    run_fbref_silver_transform,
)

# 04:00 UTC = 07:00 MSK: quiet window after dag_iceberg_maintenance_daily
# (03:00–03:30 UTC), outside 03:00–05:00 MSK (00:00–02:00 UTC) compaction,
# and 2 hours before dag_ingest_fbref (06:00 UTC).
FBREF_SILVER_SCHEDULE = "0 4 * * *"
PARTITIONED_EXECUTION_TIMEOUT = timedelta(hours=2)

with DAG(
    dag_id="dag_transform_fbref_silver",
    default_args=SILVER_ARGS,
    description=(
        "Transform FBref Bronze into 19 Charter §8 Silver Iceberg tables under "
        "src_fbref with dirty-season rebuilds, reconciliation and revision_log (#2716)"
    ),
    schedule=FBREF_SILVER_SCHEDULE,
    start_date=datetime(2026, 12, 18),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["transform", "fbref", "silver", "football", "trino"],
    params={
        "force_rebuild": Param(
            default=False,
            type="boolean",
            description=(
                "Manual override to bypass scope freshness and watermark/SQL-hash "
                "skip checks (completeness >= 95% remains enforced unless allow_shrink=True)"
            ),
        ),
        "allow_shrink": Param(
            default=False,
            type="boolean",
            description=(
                "Manual override to allow >= 5% row shrinkage or vanished season "
                "pruning in target_scope or partitioned Silver tables"
            ),
        ),
        "season_slugs": Param(
            default=[],
            type="array",
            description=(
                "Optional list of season slugs (e.g. [\"2526\", \"2025\"]) to limit "
                "partitioned rebuilds/reconciliation; empty = all seasons"
            ),
        ),
    },
    doc_md="""
    ## FBref Silver Core (19 tables, Charter §8 — #2716 / epic #2712)

    Rebuilds the 19 `iceberg.silver.fbref_*` tables declared in
    `configs/medallion/fbref_silver/core_schema.yaml` under the dedicated
    `src_fbref` Trino principal:

    1. `check_fbref_bronze_ready`: fails/retries if any FBref Bronze writer or
       daily Iceberg maintenance DAG is actively `running`, gates on fresh,
       immutable `fbref_target_scope` and non-empty Bronze anchors, and pins one
       `control_run_id` + semantic `scope_hash` for the run.
    2. `silver_transforms`: 7 `[season]`-partitioned tables (dirty-season stage
       + >= 95% completeness guard + `DELETE + INSERT`) and 12
       unpartitioned tables (atomic `CREATE OR REPLACE` on watermark/SQL-hash change).
    3. `reconcile_fbref_silver_with_bronze`: 100% key parity across all 19 tables,
       0 duplicate keys, 0 NULL keys/`_silver_created_at`, and `TRY_CAST` audit.
    4. `record_fbref_revision_log`: logs match date/score changes against
       `ops.fbref_match_snapshot` into `ops.fbref_match_revision_log`.

    Schedule `0 4 * * *` (04:00 UTC / 07:00 MSK).
    """,
) as dag:
    check_bronze_ready_task = ShortCircuitOperator(
        task_id="check_fbref_bronze_ready",
        python_callable=check_fbref_bronze_ready,
    )

    with TaskGroup(group_id="silver_transforms") as transforms_group:
        for spec in FBREF_SILVER_TABLES:
            operator_kwargs = {
                "task_id": spec.task_id,
                "python_callable": run_fbref_silver_transform,
                "op_kwargs": {"table_name": spec.table_name},
            }
            if spec.partitioning:
                operator_kwargs["execution_timeout"] = PARTITIONED_EXECUTION_TIMEOUT
            PythonOperator(**operator_kwargs)

    reconcile_task = PythonOperator(
        task_id="reconcile_fbref_silver_with_bronze",
        python_callable=reconcile_fbref_silver_with_bronze,
    )

    revision_log_task = PythonOperator(
        task_id="record_fbref_revision_log",
        python_callable=record_fbref_revision_log,
    )

    check_bronze_ready_task >> transforms_group >> reconcile_task >> revision_log_task
