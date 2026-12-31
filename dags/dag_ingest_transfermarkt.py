"""Daily smart auto-refresh DAG for Transfermarkt Bronze (PyIceberg)."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.config import SCHEDULES
from utils.default_args import SCRAPER_ARGS
from utils.transfermarkt_daily_refresh_dag import (
    DAG_ID,
    STATE_DIR,
    require_scheduled_writes,
    run_refresh_task,
    run_scan_task,
    validate_daily_refresh_standing_policy,
)

_engine = os.environ.get("TM_INGEST_ENGINE", "daily_refresh").strip() or "daily_refresh"
if _engine != "daily_refresh":
    raise ValueError(f"Unknown Transfermarkt ingest engine: {_engine!r}")

with DAG(
    dag_id=DAG_ID,
    default_args=SCRAPER_ARGS,
    description="Smart daily Transfermarkt Bronze auto-refresh (batched tmapi + targeted PyIceberg)",
    schedule=SCHEDULES[DAG_ID],
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=5),
    tags=["transfermarkt", "bronze", "daily-refresh"],
) as dag:
    scan = PythonOperator(
        task_id="scan_player_signals",
        python_callable=run_scan_task,
        pool="transfermarkt_control",
        retries=0,
        execution_timeout=timedelta(hours=4),
    )
    refresh = PythonOperator(
        task_id="refresh_changed_players",
        python_callable=run_refresh_task,
        pool="transfermarkt_proxy",
        retries=0,
        execution_timeout=timedelta(hours=2, minutes=30),
    )

__all__ = [
    "DAG_ID",
    "STATE_DIR",
    "dag",
    "require_scheduled_writes",
    "run_refresh_task",
    "run_scan_task",
    "validate_daily_refresh_standing_policy",
]
