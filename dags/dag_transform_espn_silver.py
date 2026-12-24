"""ESPN Silver transformation DAG — 7 Charter §8 tables under src_espn (#2706, epic #2702).

Uses the dedicated standalone runner (``utils.espn_silver_tasks``) under the
``src_espn`` Trino principal without touching ``espn-live``, sealed
``utils.silver_tasks``, or A/B slots:

  1. ``silver_transforms`` (TaskGroup, serialized at DAG level via
     ``max_active_tasks=1``):
     - Incrementally rebuilds only dirty ``(competition_slug, season_year)``
       partitions across all 7 ``iceberg.silver.espn_*`` tables declared in
       ``configs/medallion/espn_silver/core_schema.yaml`` in batches
       (default 20 partitions/batch) via stage table + completeness guard +
       ``DELETE + INSERT``.
  2. ``reconcile_espn_silver_with_bronze``:
     - Verifies 100% key parity vs fenced Bronze, explicit logging of
       ``in_flight_unfenced_keys``, 0 duplicate natural keys, 0 NULL keys or
       ``_silver_created_at``, and range DQ checks (percentages in ``[0, 100]``,
       ``xg``/``xgot >= 0`` and masked when ``has_xg IS DISTINCT FROM TRUE``,
       non-null non-negative score when ``played_final = true``).

Schedule: ``53 5 * * *`` UTC (08:53 MSK) — quiet window after hourly ``dag_espn_history``
``:07`` ticks (which finish at ``:49–:50``, leaving ``:51–:07`` quiet) and outside
both 03:00–05:00 MSK compaction and 03:00–05:00 UTC daily Iceberg maintenance.
Created paused until C5 (#2707).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from utils.default_args import SILVER_ARGS
from utils.espn_silver_tasks import (
    DEFAULT_MAX_PARTITIONS_PER_BATCH,
    ESPN_SILVER_TABLES,
    MAX_PARTITIONS_PER_BATCH_CAP,
    reconcile_espn_silver_with_bronze,
    run_espn_silver_transform,
)

# 53 5 * * * UTC = 08:53 MSK: quiet :51–:07 window after hourly dag_espn_history
# :07 ticks (42m budget ends :49–:50) and outside 03:00–05:00 MSK / UTC maintenance.
ESPN_SILVER_SCHEDULE = "53 5 * * *"
TRANSFORM_EXECUTION_TIMEOUT = timedelta(hours=2)
RECONCILE_EXECUTION_TIMEOUT = timedelta(minutes=30)

with DAG(
    dag_id="dag_transform_espn_silver",
    default_args=SILVER_ARGS,
    description=(
        "Incrementally transform native ESPN Bronze into 7 Charter §8 Silver "
        "Iceberg tables under src_espn with dirty-partition rebuilds and DQ (#2706)"
    ),
    schedule=ESPN_SILVER_SCHEDULE,
    start_date=datetime(2026, 12, 18),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["transform", "espn", "silver", "football", "trino"],
    params={
        "competitions": Param(
            default=[],
            type="array",
            description=(
                "Optional list of competition_slug strings (e.g. [\"eng.1\"]) "
                "for bounded canary runs; empty = all competitions"
            ),
        ),
        "season_years": Param(
            default=[],
            type="array",
            description=(
                "Optional list of integer season_year values (e.g. [2025, 2026]) "
                "for bounded canary runs; empty = all season years"
            ),
        ),
        "max_partitions_per_batch": Param(
            default=DEFAULT_MAX_PARTITIONS_PER_BATCH,
            type="integer",
            minimum=1,
            maximum=MAX_PARTITIONS_PER_BATCH_CAP,
            description=(
                "Maximum number of dirty (competition_slug, season_year) partitions "
                "rebuilt per stage batch"
            ),
        ),
        "full_rebuild": Param(
            default=False,
            type="boolean",
            description=(
                "Force rebuild of all in-scope partitions (and allow schema/pruning "
                "migration when unfiltered)"
            ),
        ),
    },
    doc_md="""
    ## ESPN Silver Core (7 tables, Charter §8 — #2706 / epic #2702)

    Incrementally materializes the 7 `iceberg.silver.espn_*` tables declared in
    `configs/medallion/espn_silver/core_schema.yaml` under `src_espn`:

    1. `silver_transforms`: sequentially detects dirty `(competition_slug, season_year)`
       partitions (fenced Bronze vs Silver count/watermark + SQL SHA-256) and
       rebuilds them in batches via stage table + completeness guard + `DELETE + INSERT`.
    2. `reconcile_espn_silver_with_bronze`: verifies 100% key parity vs fenced Bronze,
       logs `in_flight_unfenced_keys`, checks 0 duplicate/NULL keys, and validates
       percentage, xG, and `played_final` score DQ invariants.

    Schedule `53 5 * * *` UTC (08:53 MSK) stays paused until C5 (#2707).
    """,
) as dag:
    with TaskGroup(group_id="silver_transforms") as transforms_group:
        for spec in ESPN_SILVER_TABLES:
            PythonOperator(
                task_id=spec.task_id,
                python_callable=run_espn_silver_transform,
                op_kwargs={"table_name": spec.table_name},
                execution_timeout=TRANSFORM_EXECUTION_TIMEOUT,
            )

    reconcile_task = PythonOperator(
        task_id="reconcile_espn_silver_with_bronze",
        python_callable=reconcile_espn_silver_with_bronze,
        execution_timeout=RECONCILE_EXECUTION_TIMEOUT,
    )

    transforms_group >> reconcile_task
