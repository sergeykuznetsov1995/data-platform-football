"""WhoScored Silver transformation DAG — 22 Charter §8 tables under src_whoscored (#2867, epic #2853).

Built locally on ``utils.whoscored_silver_tasks`` (using only public primitives
from ``utils.silver_core_runner``) under the ``src_whoscored`` Trino principal
without touching sealed ``utils.silver_tasks``, shared ``utils.silver_core_runner``,
or A/B slots:

  1. ``prepare_ws2_batch_slice``: scans ``whoscored_match_ingest_manifest`` once
     per run to materialize ``iceberg.ops.whoscored_silver_ws2_latest_slice``.
  2. ``silver_transforms`` (TaskGroup, serialized via ``pool='silver_compute'``
     and ``max_active_tasks=1``):
     - 12 ``[league, season]``-partitioned tables (``.sql.j2``): split wave sizes
       (``1`` for the 3 heavy tables ``match_events``, ``player_match_stats``,
       ``team_match_stats``; ``20`` for the 9 lightweight tables),
       ``stage_before_delete=True`` + >= 95% completeness guard + ``build_state``
       invalidation *before* ``DELETE``, no auto-drop on incomplete manifest, and
       Plan B ``MOD(game_id, 4)`` bucketing on single-partition OOM.
     - 10 unpartitioned tables (``.sql``): atomic ``CREATE OR REPLACE TABLE`` on
       v2 Bronze signal or SQL template SHA change.
  3. ``reconcile_whoscored_silver_with_bronze``: per-partition parity vs v2
     Bronze across all 22 tables (no global ``COUNT(DISTINCT ROW(...))`` on
     ~450M rows), 0 duplicates / NULL / forbidden empty keys, and WhoScored DQ
     nuances (``v8`` NULL ``match_status``, historical ``OffsideGiven`` NULL
     ``team_event_id``, live ``VIEW iceberg.silver.whoscored_player_profile_current``).
  4. ``record_whoscored_revision_log``: tracks date/start_time, score, status,
     and parser version revisions against ``iceberg.ops.whoscored_match_snapshot``
     in ``iceberg.ops.whoscored_match_revision_log``.

Schedule: ``45 7 * * *`` UTC (10:45 MSK) — strictly outside daily Iceberg
maintenance (02:45–05:00 UTC), Sunday weekly maintenance (19:15–22:30 UTC),
and ``dag_ingest_whoscored`` (10:00 / 22:00 UTC). Created paused until C5.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from utils.default_args import SILVER_ARGS
from utils.silver_core_runner import SILVER_COMPUTE_POOL
from utils.whoscored_silver_tasks import (
    DEFAULT_MAX_PARTITIONS_PER_BATCH,
    HEAVY_SILVER_TABLES,
    MAX_PARTITIONS_PER_BATCH_CAP,
    WHOSCORED_SILVER_TABLES,
    prepare_ws2_batch_slice,
    reconcile_whoscored_silver_with_bronze,
    record_whoscored_revision_log,
    run_whoscored_silver_transform,
)

# 45 7 * * * UTC = 10:45 MSK: strictly outside daily (02:45-05:00 UTC) and Sunday
# weekly (19:15-22:30 UTC) Iceberg maintenance blackouts, after SofaScore/ESPN
# Silver runs, and well before dag_ingest_whoscored (10:00 / 22:00 UTC).
WHOSCORED_SILVER_SCHEDULE = "45 7 * * *"
SLICE_EXECUTION_TIMEOUT = timedelta(minutes=30)
HEAVY_PARTITIONED_EXECUTION_TIMEOUT = timedelta(hours=4)
LIGHT_PARTITIONED_EXECUTION_TIMEOUT = timedelta(hours=3)
UNPARTITIONED_EXECUTION_TIMEOUT = timedelta(hours=1)
RECONCILE_EXECUTION_TIMEOUT = timedelta(hours=2)
REVISION_LOG_EXECUTION_TIMEOUT = timedelta(minutes=30)

DAG_DEFAULT_ARGS = {
    **SILVER_ARGS,
    "pool": SILVER_COMPUTE_POOL,
}

with DAG(
    dag_id="dag_transform_whoscored_silver",
    default_args=DAG_DEFAULT_ARGS,
    description=(
        "Transform WhoScored v2 Bronze into 22 Charter §8 Silver Iceberg tables "
        "under src_whoscored with ws2 run slice, staged rebuilds, state invalidation "
        "before DELETE, Plan B MOD(game_id, 4), per-partition reconciliation and "
        "revision_log (#2867)"
    ),
    schedule=WHOSCORED_SILVER_SCHEDULE,
    start_date=datetime(2026, 12, 25),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["transform", "whoscored", "silver", "football", "trino"],
    params={
        "leagues": Param(
            default=[],
            type="array",
            description=(
                "Optional list of league partition keys (e.g. [\"ENG-Premier League\"]) "
                "for bounded pilot runs; empty = all leagues"
            ),
        ),
        "seasons": Param(
            default=[],
            type="array",
            description=(
                "Optional list of season partition keys (e.g. [\"2526\"]) "
                "for bounded pilot runs; empty = all seasons"
            ),
        ),
        "max_partitions_per_batch": Param(
            default=DEFAULT_MAX_PARTITIONS_PER_BATCH,
            type="integer",
            minimum=1,
            maximum=MAX_PARTITIONS_PER_BATCH_CAP,
            description=(
                "Maximum number of dirty (league, season) partitions per staged wave "
                "for lightweight tables (heavy tables always cap at 1)"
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
                "Manual override to allow >= 5% row shrinkage or vanished partition "
                "pruning (completeness guard stays enforced by default)"
            ),
        ),
        "use_game_id_buckets": Param(
            default=False,
            type="boolean",
            description=(
                "Force Plan B MOD(game_id, 4) bucketed staging for heavy single-partition "
                "builds instead of waiting for an automatic OOM fallback"
            ),
        ),
    },
    doc_md="""
    ## WhoScored Silver Core (22 tables, Charter §8 — #2867 / epic #2853)

    Rebuilds the 22 `iceberg.silver.whoscored_*` tables declared in
    `configs/medallion/whoscored_silver/core_schema.yaml` under the dedicated
    `src_whoscored` Trino principal (`pool=silver_compute`):

    1. `prepare_ws2_batch_slice`: scans `whoscored_match_ingest_manifest` once
       per run into `iceberg.ops.whoscored_silver_ws2_latest_slice`.
    2. `silver_transforms`:
       - 12 `[league, season]`-partitioned tables (heavy wave cap `1`,
         lightweight wave cap `20`): `stage_before_delete=True`, >= 95%
         completeness guard, `build_state` invalidation before `DELETE`,
         no auto-drop on incomplete manifest, Plan B `MOD(game_id, 4)` on OOM.
       - 10 unpartitioned tables: atomic `CREATE OR REPLACE` on v2 signal or
         SQL SHA-256 change.
    3. `reconcile_whoscored_silver_with_bronze`: per-partition parity vs v2
       Bronze (no global `COUNT(DISTINCT ROW(...))`), 0 dupes/NULL/empty keys,
       plus DQ checks for `v8` NULL `match_status`, `OffsideGiven` NULL
       `team_event_id`, and live `VIEW iceberg.silver.whoscored_player_profile_current`.
    4. `record_whoscored_revision_log`: logs date/start_time/score/status/
       parser_version revisions against `iceberg.ops.whoscored_match_snapshot`
       into `iceberg.ops.whoscored_match_revision_log`.

    Schedule `45 7 * * *` UTC (10:45 MSK) stays paused until C5.
    """,
) as dag:
    slice_task = PythonOperator(
        task_id="prepare_ws2_batch_slice",
        python_callable=prepare_ws2_batch_slice,
        pool=SILVER_COMPUTE_POOL,
        execution_timeout=SLICE_EXECUTION_TIMEOUT,
    )

    with TaskGroup(group_id="silver_transforms") as transforms_group:
        for spec in WHOSCORED_SILVER_TABLES:
            if not spec.partition_columns:
                timeout = UNPARTITIONED_EXECUTION_TIMEOUT
            elif spec.table_name in HEAVY_SILVER_TABLES:
                timeout = HEAVY_PARTITIONED_EXECUTION_TIMEOUT
            else:
                timeout = LIGHT_PARTITIONED_EXECUTION_TIMEOUT
            PythonOperator(
                task_id=spec.task_id,
                python_callable=run_whoscored_silver_transform,
                op_kwargs={"table_name": spec.table_name},
                pool=SILVER_COMPUTE_POOL,
                execution_timeout=timeout,
            )

    reconcile_task = PythonOperator(
        task_id="reconcile_whoscored_silver_with_bronze",
        python_callable=reconcile_whoscored_silver_with_bronze,
        pool=SILVER_COMPUTE_POOL,
        execution_timeout=RECONCILE_EXECUTION_TIMEOUT,
    )

    revision_log_task = PythonOperator(
        task_id="record_whoscored_revision_log",
        python_callable=record_whoscored_revision_log,
        pool=SILVER_COMPUTE_POOL,
        execution_timeout=REVISION_LOG_EXECUTION_TIMEOUT,
    )

    slice_task >> transforms_group >> reconcile_task >> revision_log_task
