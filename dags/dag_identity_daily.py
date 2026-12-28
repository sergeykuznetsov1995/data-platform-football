"""Serialized daily single-writer DAG for iceberg.identity.* (Epic #2883, P4b #2888).

Runs inside the isolated ``identity-airflow`` contour (deploy/identity/) with all heavy
scientific packages isolated in ``/opt/identity-runner-venv``. Created paused until
explicit owner rollout approval (Stage 2).

Zero heavy imports (duckdb, pyiceberg, scipy, splink, ulid, trino) at DAG parse time.
"""

from __future__ import annotations

import logging
import os
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from utils.default_args import SILVER_ARGS

DAG_ID = "dag_identity_daily"
IDENTITY_WRITER_POOL = "identity_writer"
# 07:30 UTC = 10:30 MSK: strictly outside daily maintenance (02:45-05:00 UTC)
# and Sunday weekly maintenance (19:15-22:30 UTC), and after morning Silver builds (06:15 UTC).
IDENTITY_DAILY_SCHEDULE = "30 7 * * *"
DEFAULT_RUNNER_PYTHON = "/opt/identity-runner-venv/bin/python"
_LOG = logging.getLogger(__name__)
_MAX_LOG_CHARS = 16_000

DAG_DEFAULT_ARGS = {
    **SILVER_ARGS,
    "pool": IDENTITY_WRITER_POOL,
}


def _runner_python() -> str:
    return os.environ.get("IDENTITY_RUNNER_PYTHON", DEFAULT_RUNNER_PYTHON)


def _tail_for_log(text: str, limit: int = _MAX_LOG_CHARS) -> str:
    cleaned = text.rstrip()
    if len(cleaned) <= limit:
        return cleaned
    return f"...[truncated]...\n{cleaned[-limit:]}"


def _run_cli(args: list[str], *, env: dict[str, str] | None = None) -> None:
    cmd = [_runner_python(), "-m", "identity.daily_runner", *args]
    run_env = os.environ.copy()
    run_env.setdefault("PYTHONPATH", "/opt/airflow")
    if env:
        run_env.update(env)
    proc = subprocess.run(cmd, env=run_env, capture_output=True, text=True)
    if proc.stdout and proc.stdout.strip():
        _LOG.info("daily_runner stdout:\n%s", _tail_for_log(proc.stdout))
    if proc.stderr and proc.stderr.strip():
        log_fn = _LOG.error if proc.returncode != 0 else _LOG.warning
        log_fn("daily_runner stderr:\n%s", _tail_for_log(proc.stderr))
    if proc.returncode != 0:
        raise subprocess.CalledProcessError(
            proc.returncode, cmd, output=proc.stdout, stderr=proc.stderr
        )


def preflight_identity_window(**context) -> None:
    params = context.get("params") or {}
    cli_args = ["preflight"]
    if not params.get("enforce_window", True):
        cli_args.append("--skip-window-check")
    if params.get("dry_run", False):
        cli_args.append("--dry-run")
    _run_cli(cli_args)


def run_identity_incremental_publish(**context) -> None:
    params = context.get("params") or {}
    run_id = str(context.get("run_id") or "manual")
    cli_args = ["run", "--run-id", run_id]
    if params.get("dry_run", False):
        cli_args.append("--dry-run")
    if params.get("enforce_window", True):
        cli_args.append("--enforce-window")
    manifest_path = str(params.get("input_manifest_path") or "").strip()
    if manifest_path:
        cli_args.extend(["--input-manifest", manifest_path])
    slice_dir = str(params.get("slice_dir") or "").strip()
    if slice_dir:
        cli_args.extend(["--slice-dir", slice_dir])
    _run_cli(cli_args)


def sync_and_verify_identity_trino_views(**context) -> None:
    params = context.get("params") or {}
    if params.get("skip_views", False):
        return
    cli_args = ["sync-views"]
    if params.get("dry_run", False):
        cli_args.append("--dry-run")
    _run_cli(cli_args)


with DAG(
    dag_id=DAG_ID,
    default_args=DAG_DEFAULT_ARGS,
    description=(
        "Serialized daily incremental pipeline for iceberg.identity.* "
        "(PyIceberg writer, circuit breaker, human backup, Trino views — #2888)"
    ),
    schedule=IDENTITY_DAILY_SCHEDULE,
    start_date=datetime(2026, 12, 27),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["identity", "entity-resolution", "pyiceberg", "duckdb"],
    params={
        "dry_run": Param(
            default=False,
            type="boolean",
            description="Run against a local SqlCatalog warehouse and DuckDB view validator without live writes",
        ),
        "enforce_window": Param(
            default=True,
            type="boolean",
            description="Block execution during daily (02:45-05:00 UTC) and Sunday (19:15-22:30 UTC) maintenance windows",
        ),
        "skip_views": Param(
            default=False,
            type="boolean",
            description="Skip Trino view sync & readback verification step",
        ),
        "input_manifest_path": Param(
            default="",
            type="string",
            description="Optional path to pre-built InputSliceManifest JSON",
        ),
        "slice_dir": Param(
            default="",
            type="string",
            description="Optional directory containing input_manifest.json and slice Parquet files",
        ),
    },
    doc_md="""
    ## Daily Identity Layer (`iceberg.identity.*` — Epic #2883 / #2888)

    Runs in the isolated `identity-airflow` contour with `max_active_runs=1` and
    1-slot pool `identity_writer`, executing in `/opt/identity-runner-venv`:

    1. `preflight_identity_window`: checks Iceberg maintenance blackout windows,
       Silver rebuild locks, and writable durable directories.
    2. `run_identity_incremental_publish`: runs `identity.pipeline.run_incremental_pipeline`
       with DuckDB budget (`4GB` / `4` threads), input completeness guard, manual override
       enforcement, circuit breaker, PyIceberg publication, human backup, and monitoring.
    3. `sync_and_verify_identity_trino_views`: applies `configs/identity/ddl/trino_views.sql`
       and verifies `current_source_ref` uniqueness and verification views.

    Created paused until explicit owner approval for Stage 2 production rollout.
    """,
) as dag:
    preflight_task = PythonOperator(
        task_id="preflight_identity_window",
        python_callable=preflight_identity_window,
        pool=IDENTITY_WRITER_POOL,
        execution_timeout=timedelta(minutes=15),
    )

    publish_task = PythonOperator(
        task_id="run_identity_incremental_publish",
        python_callable=run_identity_incremental_publish,
        pool=IDENTITY_WRITER_POOL,
        execution_timeout=timedelta(hours=3),
    )

    views_task = PythonOperator(
        task_id="sync_and_verify_identity_trino_views",
        python_callable=sync_and_verify_identity_trino_views,
        pool=IDENTITY_WRITER_POOL,
        execution_timeout=timedelta(minutes=30),
    )

    preflight_task >> publish_task >> views_task
