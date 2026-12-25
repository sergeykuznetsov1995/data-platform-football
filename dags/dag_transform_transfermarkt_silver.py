"""Transfermarkt Silver transformation DAG — 16 Charter §8 tables under src_transfermarkt (#2851, epic #2847).

Built on ``utils.silver_core_runner`` via ``utils.transfermarkt_silver_tasks``
under the ``src_transfermarkt`` Trino principal without A/B slots, physical
partitioning, or touching sealed ``utils.silver_tasks``:

  1. ``silver_transforms`` (TaskGroup, serialized via ``pool='silver_compute'``
     and ``max_active_tasks=1``):
     - 16 unpartitioned Wave 1 tables (``partitioning=()``): atomic
       ``CREATE OR REPLACE TABLE`` only when Bronze watermark signal or SQL
       template SHA-256 changes (or ``force_rebuild=True``).
     - Optional ``exclude_tables`` parameter lets an owner-approved 15/15 pilot
       skip ``transfermarkt_player_representation`` if compaction is deferred.
  2. ``reconcile_transfermarkt_silver_with_bronze``: proves row parity vs Bronze
     across all active tables, 0 duplicate natural keys, 0 NULL keys or
     ``_silver_created_at``, 0 ``UPPER(competition_id)`` collisions, market value
     ``is_value_removed`` invariants, ``fee_kind`` breakdown with ``fee_eur = 0``
     only for ``free``, and closed ``observation_status`` enum alerting.

Schedule: ``45 6 * * *`` UTC (09:45 MSK) — outside daily Iceberg maintenance
(02:45–05:00 UTC) and Sunday weekly maintenance (19:15–22:30 UTC), and after
morning ``dag_ingest_transfermarkt`` (04:00 UTC) and SofaScore/ClubElo Silver
(06:15 UTC). Created paused until owner approval after the C4 pilot (#2851).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from utils.default_args import SILVER_ARGS
from utils.silver_core_runner import SILVER_COMPUTE_POOL
from utils.transfermarkt_silver_tasks import (
    TRANSFERMARKT_SILVER_TABLES,
    reconcile_transfermarkt_silver_with_bronze,
    run_transfermarkt_silver_transform,
)

# 45 6 * * * UTC = 09:45 MSK: outside daily (02:45-05:00 UTC) & Sunday weekly
# (19:15-22:30 UTC) Iceberg maintenance blackouts, after 04:00 UTC TM ingest and
# 06:15 UTC SofaScore/ClubElo Silver.
TRANSFERMARKT_SILVER_SCHEDULE = "45 6 * * *"
TRANSFORM_EXECUTION_TIMEOUT = timedelta(hours=1)
RECONCILE_EXECUTION_TIMEOUT = timedelta(hours=1)

DAG_DEFAULT_ARGS = {
    **SILVER_ARGS,
    "pool": SILVER_COMPUTE_POOL,
}

with DAG(
    dag_id="dag_transform_transfermarkt_silver",
    default_args=DAG_DEFAULT_ARGS,
    description=(
        "Transform native Transfermarkt Bronze into 16 Charter §8 Silver Iceberg "
        "tables under src_transfermarkt without A/B slots, with Bronze parity and DQ (#2851)"
    ),
    schedule=TRANSFERMARKT_SILVER_SCHEDULE,
    start_date=datetime(2026, 12, 25),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["transform", "transfermarkt", "silver", "football", "trino"],
    params={
        "force_rebuild": Param(
            default=False,
            type="boolean",
            description=(
                "Force rebuild of all active Silver tables even when Bronze "
                "watermark signal and SQL SHA-256 match build_state"
            ),
        ),
        "exclude_tables": Param(
            default=[],
            type="array",
            description=(
                "Optional list of Transfermarkt Silver table names to skip "
                "(e.g. [\"transfermarkt_player_representation\"] if compaction is deferred)"
            ),
        ),
    },
    doc_md="""
    ## Transfermarkt Silver Core (16 tables, Charter §8 — #2851 / epic #2847)

    Rebuilds the 16 unpartitioned `iceberg.silver.transfermarkt_*` Wave 1 tables
    declared in `configs/medallion/transfermarkt_silver/core_schema.yaml` under
    the dedicated `src_transfermarkt` Trino principal (`pool=silver_compute`):

    1. `silver_transforms`: 16 atomic `CREATE OR REPLACE TABLE` tasks triggered
       only when Bronze watermark signals or SQL SHA-256 change.
    2. `reconcile_transfermarkt_silver_with_bronze`: Bronze parity across active
       tables, 0 duplicate/NULL natural keys or `_silver_created_at`, 0
       `UPPER(competition_id)` collisions, `is_value_removed <=> value_eur IS NULL`,
       `fee_kind` breakdown (`fee_eur = 0` only when `fee_kind = 'free'`), and
       closed `observation_status` enum guard.

    Schedule `45 6 * * *` UTC (09:45 MSK) stays paused until owner approval after
    compaction (or deferral) of `player_representation_observations` and pilot.
    """,
) as dag:
    with TaskGroup(group_id="silver_transforms") as transforms_group:
        for spec in TRANSFERMARKT_SILVER_TABLES:
            PythonOperator(
                task_id=spec.task_id,
                python_callable=run_transfermarkt_silver_transform,
                op_kwargs={"table_name": spec.table_name},
                pool=SILVER_COMPUTE_POOL,
                execution_timeout=TRANSFORM_EXECUTION_TIMEOUT,
            )

    reconcile_task = PythonOperator(
        task_id="reconcile_transfermarkt_silver_with_bronze",
        python_callable=reconcile_transfermarkt_silver_with_bronze,
        pool=SILVER_COMPUTE_POOL,
        execution_timeout=RECONCILE_EXECUTION_TIMEOUT,
    )

    transforms_group >> reconcile_task
