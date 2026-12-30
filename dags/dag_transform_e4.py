"""
E4 Silver Transformation DAG (Medallion E4)
===========================================

Materialises the remaining MatchHistory Silver table from E4 (legacy Gold
facts retired in #2903; legacy ``silver.sofascore_player_ratings`` retired
in #2827):

    iceberg.silver.matchhistory_match_odds        -- pre-match + closing odds

Trigger model
-------------
``schedule=None`` -- triggered only by ``dag_master_pipeline`` or
``dag_sofascore_pipeline`` after ``dag_transform_e3`` succeeds. Direct/manual
runs have no exact active FotMob consumer binding and fail before the first
transform.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from utils.default_args import SILVER_ARGS
from utils.fotmob_publication import validate_fotmob_consumer_fence

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Per-stage task registries
# ---------------------------------------------------------------------------
# (task_id, sql_file (relative to /opt/airflow/), target table name)
SILVER_E4_TRANSFORMS = [
    # match_cards / match_substitutions were folded into the Gold facts (#382),
    # which were in turn superseded by gold.fct_match_timeline (#448).
    # Legacy sofascore_player_ratings was retired in #2827 (SofaScore Silver C1).
    (
        'matchhistory_match_odds',
        'dags/sql/silver/matchhistory_match_odds.sql',
        'matchhistory_match_odds',
    ),
]

# Legacy Gold E4 facts (fct_match_odds, fct_match_rating) retired in #2903.

# Silver tables whose Bronze upstream may be ABSENT in the current
# environment (R0.2B fallback / partial-backfill scenarios). The DAG
# runs ``check_bronze_table_exists`` before invoking the runner; on a
# miss the task raises AirflowSkipException so the rest of the DAG
# keeps moving and a Telegram alert is NOT fired (skip is benign).
#
# NB: a present-but-stale Bronze is still treated as a normal upstream;
# this guard only addresses the "table simply does not exist" race.
OPTIONAL_BRONZE_FOR_E4_SILVER: Dict[str, str] = {}


# ---------------------------------------------------------------------------
# Task callables -- imports are inside the callables so DAG parse stays cheap
# (the DAG parser must NOT pull ``scrapers/__init__.py`` ~1.5 GB).
# ---------------------------------------------------------------------------

def _run_silver_e4(sql_file: str, table_name: str, **context) -> Dict[str, Any]:
    """Run an E4 Silver CTAS via :func:`utils.silver_tasks.run_silver_transform`.

    Optional-Bronze guard: if the silver task is registered in
    :data:`OPTIONAL_BRONZE_FOR_E4_SILVER` and its Bronze upstream is
    missing, raise ``AirflowSkipException`` rather than letting Trino
    emit a ``TableNotFoundException`` mid-CTAS. This keeps the DAG
    green during R0.2B partial-backfill phases.
    """
    from airflow.exceptions import AirflowSkipException

    from utils.silver_tasks import (
        check_bronze_table_exists,
        run_silver_transform,
    )

    # Defensive optional-Bronze guard.
    bronze_dep = OPTIONAL_BRONZE_FOR_E4_SILVER.get(table_name)
    if bronze_dep is not None:
        if not check_bronze_table_exists(table_name=bronze_dep, schema='bronze'):
            msg = (
                f"silver_e4.{table_name}: bronze.{bronze_dep} is absent — "
                "skipping (R0.2B fallback). Re-enable once E4.1 backfill ships."
            )
            logger.warning(msg)
            raise AirflowSkipException(msg)

    result = run_silver_transform(
        sql_file=sql_file,
        table_name=table_name,
        schema='silver',
    )
    logger.info(
        "silver_e4.%s CTAS complete: %d rows in %s",
        table_name,
        result.get('rows', 0),
        result.get('table'),
    )
    return result


def _validate_e4(**context) -> Dict[str, Any]:
    """Run E4-scoped DQ checks and post a Telegram summary.

    DQ list comes from :func:`utils.e4_dq.build_all_e4_checks` (Silver
    ``silver.matchhistory_match_odds``; legacy Gold E4 facts retired in #2903).

    Severity model — ERROR-severity failures raise ``AirflowException``
    after the Telegram summary is posted. WARNING-severity failures are
    logged + reported but do NOT fail the DAG.
    """
    from airflow.exceptions import AirflowException

    from utils.alerts import telegram_dq_summary
    from utils.data_quality import run_checks
    from utils.e4_dq import build_all_e4_checks

    all_checks = build_all_e4_checks()
    logger.info("E4 DQ: running %d standard checks from utils.e4_dq", len(all_checks))

    # raise_on_error=False so Telegram fires before we re-raise on
    # ERROR-severity failures.
    report = run_checks(all_checks, raise_on_error=False)

    logger.info("E4 DQ: %s", report.summary())

    telegram_dq_summary(report, header="E4 Narrow Facts DQ")

    if report.errors:
        raise AirflowException(
            f"E4 DQ failed: {len(report.errors)} error(s). "
            + "; ".join(
                f"{r.name}: {r.details or r.error}"
                for r in report.errors[:5]
            )
        )

    return {
        'passed': len(report.passed),
        'total': len(report.results),
        'errors': [r.name for r in report.errors],
        'warnings': [r.name for r in report.warnings],
    }


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id='dag_transform_e4',
    default_args=SILVER_ARGS,
    description=(
        'Materialise E4 silver.matchhistory_match_odds '
        '(legacy Gold facts retired in #2903; sofascore_player_ratings retired in #2827). '
        'Triggered after dag_transform_e3 by master/sofascore pipeline.'
    ),
    schedule=None,                 # Triggered by dag_master_pipeline (E4.10)
    start_date=datetime(2026, 5, 9),
    catchup=False,
    tags=['silver', 'medallion-e4', 'transform'],
    max_active_runs=1,
    max_active_tasks=1,            # Sequential -- OOM-safety, same as Silver/xref/e3
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id='start_marker')

    publication_preflight = PythonOperator(
        task_id='validate_fotmob_publication_consumer',
        python_callable=validate_fotmob_consumer_fence,
        retries=0,
    )

    # =========================================================================
    # TaskGroup: silver_e4 (sequential pure-SQL CTAS, max_active_tasks=1)
    # =========================================================================
    with TaskGroup(group_id='silver_e4') as silver_group:
        prev = None
        for task_id, sql_file, table_name in SILVER_E4_TRANSFORMS:
            t = PythonOperator(
                task_id=task_id,
                python_callable=_run_silver_e4,
                op_kwargs={
                    'sql_file': sql_file,
                    'table_name': table_name,
                },
            )
            if prev is not None:
                prev >> t
            prev = t

    # =========================================================================
    # Validation -- DQ checks + Telegram summary
    # =========================================================================
    validate_task = PythonOperator(
        task_id='validate_e4',
        python_callable=_validate_e4,
        trigger_rule='none_failed',
    )

    end = EmptyOperator(task_id='end_marker')

    # =========================================================================
    # Dependencies
    # =========================================================================
    (
        start
        >> publication_preflight
        >> silver_group
        >> validate_task
        >> end
    )
