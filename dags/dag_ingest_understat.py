"""Daily source-native Understat ingestion.

The DAG owns the single 09:00 UTC current-data schedule.  Source discovery is
performed at task runtime and returns the rolling two-season source window
plus the next season when Understat starts publishing it.  Each discovered
``(league, season)`` scope is executed and validated independently; one
subprocess can therefore never hide another league's empty or partial result.

Historical seasons are deliberately not accepted as a UI override here.  The
self-draining ``dag_backfill_understat`` is created paused, owns history, and
resumes from the durable Understat publication manifest.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

from utils.config import DAG_TAGS, SCHEDULES, UNDERSTAT_LEAGUES
from utils.default_args import DEFAULT_ARGS, INGEST_SCRAPER_POOL
from utils.understat_tasks import (
    _close_understat_client,
    _deduplicate_scopes,
    UnderstatScopeOperator,
    maintain_understat_snapshots,
    scope_environment,
    validate_scope_result,
    validate_understat_leagues,
)


logger = logging.getLogger(__name__)

DAG_ID = "dag_ingest_understat"
CURRENT_PRIORITY = 100


def plan_current_scopes(**context: Any) -> list[dict[str, str]]:
    """Discover the bounded current window and prepare mapped runner inputs."""

    validate_understat_leagues(UNDERSTAT_LEAGUES)

    # Lazy import is intentional: DAG parsing must not open a source session or
    # require the scraper-only dependency set in the scheduler process.
    from scrapers.understat import UnderstatCatalog, UnderstatClient
    from scrapers.understat.closed_check import split_daily_plan

    run_boundary = (
        context.get("data_interval_end")
        or context.get("logical_date")
        or datetime.now(timezone.utc)
    )
    if run_boundary.tzinfo is None:
        run_boundary = run_boundary.replace(tzinfo=timezone.utc)
    else:
        run_boundary = run_boundary.astimezone(timezone.utc)
    from scrapers.understat.client import UnderstatPayloadError, is_retryable_error

    client = UnderstatClient(cache_dir=os.getenv(
        "UNDERSTAT_CACHE_DIR", str(Path.home() / "soccerdata/data/UnderstatNative")
    ))
    try:
        catalog = UnderstatCatalog(client, today=run_boundary.date())
        try:
            scopes = catalog.rolling_scopes(window=2, probe_next=True)
        except Exception as exc:
            if not is_retryable_error(exc):
                raise AirflowFailException(f"Understat discovery contract failed: {exc}") from exc
            attempt = getattr(context.get("ti"), "try_number", 1)
            if attempt <= 3:
                raise AirflowException(f"Understat discovery transport failed: {exc}") from exc
            logger.warning("Understat discovery exhausted retries; using calendar and last valid registry")
            try:
                scopes = catalog.calendar_scopes(window=2, probe_next=True)
            except UnderstatPayloadError as fallback_error:
                raise AirflowFailException(str(fallback_error)) from fallback_error
    finally:
        _close_understat_client(client)
    scopes = _deduplicate_scopes(scopes)
    if not scopes:
        raise AirflowFailException("Understat current discovery returned no scopes")

    # #1431: closed seasons leave the daily window; on Mondays they get one
    # league-hash check each, queued after every current scope.
    current_scopes, closed_scopes = split_daily_plan(scopes, run_boundary)

    raw_run_id = context.get("run_id")
    normalized_run_id = str(raw_run_id).strip() if raw_run_id is not None else ""
    run_id = normalized_run_id if normalized_run_id else "manual"
    plan = [
        scope_environment(
            scope,
            mode="current",
            run_id=run_id,
        )
        for scope in current_scopes
    ] + [
        scope_environment(
            scope,
            mode="closed_check",
            run_id=run_id,
        )
        for scope in closed_scopes
    ]
    logger.info(
        "Understat current plan contains %d scope(s): %s",
        len(plan),
        [
            (
                item["UNDERSTAT_LEAGUE"],
                item["UNDERSTAT_SEASON_SLUG"],
                item["UNDERSTAT_MODE"],
            )
            for item in plan
        ],
    )
    return plan


def finish_optional_enrichment() -> None:
    """An optional task infrastructure failure cannot fail the JSON DagRun."""
    logger.info("Optional Understat HTML step finished; see its task for details")


def fail_json_collection() -> None:
    """Keep JSON failures visible when the optional all_done leaf succeeds."""
    raise AirflowFailException("Understat JSON collection failed; see mapped scope tasks")


RUN_SCOPE_COMMAND = """
set -euo pipefail
cd /opt/airflow
exec /opt/legacy-scraper-venv/bin/python dags/scripts/run_understat_scraper.py \\
    --mode "${UNDERSTAT_MODE}" \\
    --league "${UNDERSTAT_LEAGUE}" \\
    --season-slug "${UNDERSTAT_SEASON_SLUG}" \\
    --source-season-id "${UNDERSTAT_SOURCE_SEASON_ID}" \\
    --source-discovered "${UNDERSTAT_SOURCE_DISCOVERED}" \\
    --run-id "${UNDERSTAT_RUN_ID}" \\
    --output -
"""


with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Discover and ingest the rolling Understat current window",
    schedule=SCHEDULES.get(DAG_ID, "0 9 * * *"),
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=12),
    render_template_as_native_obj=True,
    tags=DAG_TAGS.get("understat", ["scraping", "understat", "bronze"]),
    doc_md="""
    ## Understat current ingestion

    The source catalog is discovered at runtime. One dynamically mapped task
    ingests one exact league-season scope through the shared single-slot
    scraper pool. The rolling two-season window automatically admits a new
    season when Understat starts publishing it; expected pre-publication is an
    explicit result state, never an empty successful partition.
    """,
) as dag:
    plan_scopes = PythonOperator(
        task_id="plan_current_scopes",
        python_callable=plan_current_scopes,
        op_kwargs={
            "run_id": "{{ run_id }}",
        },
        pool=INGEST_SCRAPER_POOL,
        priority_weight=CURRENT_PRIORITY,
        retries=3,
        retry_delay=timedelta(minutes=15),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=45),
        execution_timeout=timedelta(minutes=5),
    )

    run_scope = UnderstatScopeOperator.partial(
        task_id="run_current_scope",
        bash_command=RUN_SCOPE_COMMAND,
        append_env=True,
        cwd="/opt/airflow",
        do_xcom_push=True,
        retries=2,
        pool=INGEST_SCRAPER_POOL,
        priority_weight=CURRENT_PRIORITY,
        execution_timeout=timedelta(minutes=45),
    ).expand(env=plan_scopes.output)

    enrich_matches = BashOperator(
        task_id="enrich_matches",
        bash_command=("cd /opt/airflow && exec /opt/legacy-scraper-venv/bin/python "
                      "dags/scripts/run_understat_scraper.py --enrich-matches"),
        env={"PYTHONPATH": "/opt/airflow:/opt/airflow/dags"},
        append_env=True,
        cwd="/opt/airflow",
        trigger_rule="all_done",
        retries=0,
        pool=INGEST_SCRAPER_POOL,
        priority_weight=1,
        execution_timeout=timedelta(minutes=10),
    )

    json_failure = PythonOperator(
        task_id="json_collection_failed",
        python_callable=fail_json_collection,
        trigger_rule="one_failed",
        retries=0,
        pool=INGEST_SCRAPER_POOL,
        priority_weight=CURRENT_PRIORITY,
    )

    enrichment_finished = PythonOperator(
        task_id="enrichment_finished",
        python_callable=finish_optional_enrichment,
        trigger_rule="all_done",
        retries=0,
    )

    maintain_snapshots = PythonOperator(
        task_id="maintain_snapshots",
        python_callable=maintain_understat_snapshots,
        trigger_rule="all_done",
        retries=1,
        priority_weight=1,
        execution_timeout=timedelta(minutes=30),
    )

    plan_scopes >> run_scope >> enrich_matches >> enrichment_finished >> maintain_snapshots
    run_scope >> json_failure


__all__ = [
    "dag",
    "plan_current_scopes",
    "scope_environment",
    "validate_scope_result",
]
