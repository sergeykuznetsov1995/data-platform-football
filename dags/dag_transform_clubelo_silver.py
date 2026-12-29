"""ClubElo Silver transformation DAG — 6 unpartitioned tables without A/B slots (#2044, epic #2040).

Uses the standard atomic ``CREATE OR REPLACE`` runner (``utils.silver_tasks.run_silver_transform``)
under the dedicated ``src_clubelo`` Trino principal (#2132):

  1. ``check_bronze_ready`` (ShortCircuitOperator): verifies a fresh, complete
     ``rating_date`` in ``iceberg.bronze.clubelo_rank_snapshot`` (>= 85% of the
     previous date's clubs and >= 85% of ``EXPECTED_CLUBS``). Otherwise skips
     downstream publication so yesterday's Silver stays intact.
  2. ``silver_transforms`` (TaskGroup, serialized at DAG level via
     ``max_active_tasks=1``):
     materializes all 6 global unpartitioned Silver tables declared in
     ``configs/medallion/clubelo_silver/core_schema.yaml``.
  3. ``reconcile_silver_with_bronze``: proves exact Silver = Bronze row parity
     (respecting manifest fencing and natural-key dedup), non-empty tables,
     zero duplicate natural keys, and non-null ``_silver_created_at``.

Schedule: ``15 6 * * *`` (06:15 UTC / 09:15 MSK) — after the 04:30 UTC (07:30 MSK)
first daytime ClubElo ingest slot and outside both the 03:00–05:00 MSK compaction
window and 03:00–05:00 UTC daily Iceberg maintenance. Created paused until C5 (#2045).
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.utils.task_group import TaskGroup

from utils.clubelo_silver_tasks import (
    CLUBELO_SILVER_TABLES,
    DEFAULT_MAX_RATING_AGE_DAYS,
    check_bronze_ready,
    reconcile_silver_with_bronze,
    run_clubelo_silver_transform,
)
from utils.default_args import SILVER_ARGS

# 06:15 UTC = 09:15 MSK: after the 04:30 UTC (07:30 MSK) first daytime ingest
# run (45m max timeout) and outside both 03:00–05:00 MSK compaction and
# 03:00–05:00 UTC daily Iceberg maintenance.
CLUBELO_SILVER_SCHEDULE = "15 6 * * *"

with DAG(
    dag_id="dag_transform_clubelo_silver",
    default_args=SILVER_ARGS,
    description=(
        "Transform ClubElo Bronze tables into 6 unpartitioned Silver Iceberg "
        "tables without slots and reconcile counts against Bronze (#2044)"
    ),
    schedule=CLUBELO_SILVER_SCHEDULE,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["transform", "clubelo", "silver", "football", "trino"],
    params={
        "force_rebuild": Param(
            default=False,
            type="boolean",
            description=(
                "Manual override to bypass the rating_date freshness gate "
                "(completeness >= 85% remains enforced)"
            ),
        ),
        "max_rating_age_days": Param(
            default=DEFAULT_MAX_RATING_AGE_DAYS,
            type="integer",
            minimum=0,
            maximum=14,
            description="Maximum allowed age in UTC days for the latest Bronze rating_date",
        ),
    },
    doc_md="""
    ## ClubElo Silver Core (6 tables, no A/B slots — #2044 / epic #2040)

    Rebuilds the 6 unpartitioned global `iceberg.silver.clubelo_*` tables declared
    in `configs/medallion/clubelo_silver/core_schema.yaml` via atomic
    `CREATE OR REPLACE TABLE` (`utils.silver_tasks.run_silver_transform`) as
    `src_clubelo`:

    1. `check_bronze_ready`: skips publication (preserving yesterday's Silver) if
       Bronze has no fresh `rating_date` or fewer than 85% of the previous date's
       clubs (or of `EXPECTED_CLUBS`).
    2. `silver_transforms`: sequentially materializes `clubelo_club_rating_daily`,
       `clubelo_club`, `clubelo_club_elo_history`, `clubelo_club_match`,
       `clubelo_result`, and `clubelo_fixture`.
    3. `reconcile_silver_with_bronze`: fails the run on any row-count mismatch
       against Bronze, empty table, duplicate natural key, or NULL key /
       `_silver_created_at`.

    Schedule `15 6 * * *` (06:15 UTC / 09:15 MSK) stays paused until C5 (#2045).
    """,
) as dag:
    check_bronze_ready_task = ShortCircuitOperator(
        task_id="check_bronze_ready",
        python_callable=check_bronze_ready,
    )

    with TaskGroup(group_id="silver_transforms") as transforms_group:
        for spec in CLUBELO_SILVER_TABLES:
            PythonOperator(
                task_id=spec.task_id,
                python_callable=run_clubelo_silver_transform,
                op_kwargs={
                    "sql_file": spec.sql_file,
                    "table_name": spec.table_name,
                },
            )

    reconcile_task = PythonOperator(
        task_id="reconcile_silver_with_bronze",
        python_callable=reconcile_silver_with_bronze,
    )

    check_bronze_ready_task >> transforms_group >> reconcile_task
