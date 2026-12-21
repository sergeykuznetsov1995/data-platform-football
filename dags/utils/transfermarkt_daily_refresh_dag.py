"""Opt-in daily auto-refresh DAG definition for ``dag_ingest_transfermarkt``."""

from __future__ import annotations

import dataclasses
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.config import SCHEDULES
from utils.default_args import SCRAPER_ARGS

DAG_ID = "dag_ingest_transfermarkt"
STATE_DIR = Path("/opt/airflow/logs/transfermarkt-core/daily-refresh")


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    return float(raw) if raw else default


def run_scan_task(**context: Any) -> dict[str, Any]:
    """Sweep due players via batched tmapi /players packets under standing policy."""
    from dags.scripts.run_transfermarkt_bronze_cycle import require_scheduled_writes
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.transfermarkt.daily_refresh import (
        DEFAULT_STATE_FILE,
        build_live_client,
        load_player_universe,
        scan_player_signals,
    )
    from scrapers.transfermarkt.raw_store import RawResponseStore

    require_scheduled_writes()
    run_id = str(context.get("run_id") or context["dag_run"].run_id)
    writer = PyIcebergBronzeWriter()
    universe = load_player_universe(writer)
    client = build_live_client(cycle_id=run_id, task_id="scan_player_signals")
    try:
        summary = scan_player_signals(
            universe=universe,
            state_path=STATE_DIR / DEFAULT_STATE_FILE,
            client=client,
            raw_store=RawResponseStore.from_env(),
            cycle_id=run_id,
            min_rescan_hours=_float_env("TM_DAILY_REFRESH_MIN_RESCAN_HOURS", 20.0),
            max_packets=_int_env("TM_DAILY_REFRESH_MAX_PACKETS", 2500),
            max_duration_seconds=_float_env("TM_DAILY_REFRESH_MAX_SCAN_MINUTES", 210.0) * 60.0,
        )
    finally:
        client.close()
    return dataclasses.asdict(summary)


def run_refresh_task(**context: Any) -> dict[str, Any]:
    """Refresh queued changed players through PyIcebergBronzeWriter under standing policy."""
    from dags.scripts.run_transfermarkt_bronze_cycle import require_scheduled_writes
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.transfermarkt.daily_refresh import (
        DEFAULT_STATE_FILE,
        build_live_client,
        refresh_changed_players,
    )
    from scrapers.transfermarkt.raw_store import RawResponseStore

    require_scheduled_writes()
    run_id = str(context.get("run_id") or context["dag_run"].run_id)
    client = build_live_client(cycle_id=run_id, task_id="refresh_changed_players")
    try:
        summary = refresh_changed_players(
            state_path=STATE_DIR / DEFAULT_STATE_FILE,
            client=client,
            raw_store=RawResponseStore.from_env(),
            writer=PyIcebergBronzeWriter(),
            cycle_id=run_id,
            limit_players=_int_env("TM_DAILY_REFRESH_MAX_CHANGED_PLAYERS", 500),
            players_per_commit=_int_env("TM_DAILY_REFRESH_PLAYERS_PER_COMMIT", 100),
            max_duration_seconds=_float_env("TM_DAILY_REFRESH_MAX_REFRESH_MINUTES", 45.0) * 60.0,
        )
    finally:
        client.close()
    return dataclasses.asdict(summary)


def build_daily_refresh_dag() -> DAG:
    """Build Transfermarkt daily signal-sweep + targeted Bronze refresh DAG."""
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
            pool="transfermarkt_proxy",
            retries=0,
            execution_timeout=timedelta(hours=4),
        )
        refresh = PythonOperator(
            task_id="refresh_changed_players",
            python_callable=run_refresh_task,
            pool="transfermarkt_proxy",
            retries=0,
            execution_timeout=timedelta(hours=1),
        )
        scan >> refresh
    return dag
