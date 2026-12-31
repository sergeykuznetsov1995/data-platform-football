"""Opt-in daily auto-refresh DAG definition for ``dag_ingest_transfermarkt``."""

from __future__ import annotations

import dataclasses
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.config import SCHEDULES
from utils.default_args import SCRAPER_ARGS

try:
    from utils.transfermarkt_approval import (
        DEFAULT_STANDING_POLICY_PATH,
        required_daily_refresh_tables,
        validate_daily_refresh_standing_policy,
    )
except ImportError:
    from dags.utils.transfermarkt_approval import (
        DEFAULT_STANDING_POLICY_PATH,
        required_daily_refresh_tables,
        validate_daily_refresh_standing_policy,
    )

DAG_ID = "dag_ingest_transfermarkt"
STATE_DIR = Path("/opt/airflow/logs/transfermarkt-core/daily-refresh")


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    return float(raw) if raw else default


def require_scheduled_writes() -> None:
    validate_daily_refresh_standing_policy()


def run_scan_task(**context: Any) -> dict[str, Any]:
    """Sweep due players via batched tmapi /players packets under standing policy."""
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.transfermarkt.daily_refresh import (
        DEFAULT_STATE_FILE,
        build_live_client,
        load_player_universe,
        mark_scan_finished,
        mark_scan_started,
        scan_player_signals,
    )
    from scrapers.transfermarkt.raw_store import RawResponseStore

    require_scheduled_writes()
    run_id = str(context.get("run_id") or context["dag_run"].run_id)
    state_path = STATE_DIR / DEFAULT_STATE_FILE
    min_rescan_hours = _float_env("TM_DAILY_REFRESH_MIN_RESCAN_HOURS", 20.0)
    max_packets = _int_env("TM_DAILY_REFRESH_MAX_PACKETS", 2500)
    packets_per_lease = max(1, _int_env("TM_DAILY_REFRESH_PACKETS_PER_LEASE", 500))
    tmapi_rpm = _int_env(
        "TM_DAILY_REFRESH_TMAPI_RPM",
        _int_env("TM_TMAPI_REQUESTS_PER_MINUTE", 18),
    )
    max_duration_seconds = _float_env("TM_DAILY_REFRESH_MAX_SCAN_MINUTES", 210.0) * 60.0
    started = time.monotonic()

    totals: dict[str, Any] = {
        "universe_total": 0,
        "due_players": 0,
        "packets_planned": 0,
        "packets_fetched": 0,
        "players_scanned": 0,
        "players_changed": 0,
        "players_unchanged": 0,
        "players_seeded": 0,
        "players_missing": 0,
        "packet_errors": 0,
        "stopped_reason": None,
        "requests": 0,
        "provider_metered_bytes": 0,
        "chunks_executed": 0,
    }

    chunk_idx = 0
    mark_scan_started(state_path, run_id)
    try:
        writer = PyIcebergBronzeWriter()
        universe = load_player_universe(writer)
        totals["universe_total"] = len(universe)
        raw_store = RawResponseStore.from_env()
        while totals["packets_fetched"] < max_packets:
            remaining_packets = max_packets - totals["packets_fetched"]
            remaining_seconds = max_duration_seconds - (time.monotonic() - started)
            if max_duration_seconds > 0 and remaining_seconds <= 0:
                totals["stopped_reason"] = totals["stopped_reason"] or "max_duration_reached"
                break
            chunk_idx += 1
            chunk_limit = min(remaining_packets, packets_per_lease)
            chunk_cycle_id = f"{run_id}-c{chunk_idx}"
            client = build_live_client(
                cycle_id=chunk_cycle_id,
                task_id="scan_player_signals",
                rate_max_requests=tmapi_rpm,
                lane="tmapi",
            )
            try:
                summary = scan_player_signals(
                    universe=universe,
                    state_path=state_path,
                    client=client,
                    raw_store=raw_store,
                    cycle_id=chunk_cycle_id,
                    min_rescan_hours=min_rescan_hours,
                    max_packets=chunk_limit,
                    max_duration_seconds=remaining_seconds if max_duration_seconds > 0 else None,
                )
            finally:
                client.close()

            totals["chunks_executed"] += 1
            if chunk_idx == 1:
                totals["universe_total"] = summary.universe_total
                totals["due_players"] = summary.due_players
            totals["packets_planned"] += summary.packets_planned
            totals["packets_fetched"] += summary.packets_fetched
            totals["players_scanned"] += summary.players_scanned
            totals["players_changed"] += summary.players_changed
            totals["players_unchanged"] += summary.players_unchanged
            totals["players_seeded"] += summary.players_seeded
            totals["players_missing"] += summary.players_missing
            totals["packet_errors"] += summary.packet_errors
            totals["requests"] += summary.requests
            totals["provider_metered_bytes"] += summary.provider_metered_bytes
            totals["stopped_reason"] = summary.stopped_reason

            if (
                summary.packets_fetched == 0
                or summary.due_players == 0
                or summary.packets_planned < chunk_limit
                or summary.packets_fetched < summary.packets_planned
                or summary.packet_errors > 0
                or summary.stopped_reason is not None
            ):
                break
    finally:
        mark_scan_finished(state_path, run_id)

    fatal_stop = bool(
        totals["stopped_reason"] and totals["stopped_reason"] != "max_duration_reached"
    )
    if (
        totals["packet_errors"] > 0
        or (totals["packets_planned"] > 0 and totals["packets_fetched"] == 0)
        or fatal_stop
    ):
        raise RuntimeError(
            "Transfermarkt daily signal scan failed: "
            f"packets_fetched={totals['packets_fetched']}/{totals['packets_planned']} "
            f"packet_errors={totals['packet_errors']} stopped_reason={totals['stopped_reason']}"
        )

    return totals


def run_refresh_task(**context: Any) -> dict[str, Any]:
    """Refresh queued changed players through PyIcebergBronzeWriter under standing policy."""
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.transfermarkt.daily_refresh import (
        DEFAULT_STATE_FILE,
        build_live_client,
        refresh_changed_players,
    )
    from scrapers.transfermarkt.raw_store import RawResponseStore

    require_scheduled_writes()
    run_id = str(context.get("run_id") or context["dag_run"].run_id)
    web_rpm = _int_env("TM_DAILY_REFRESH_WEB_RPM", 11)
    client = build_live_client(
        cycle_id=run_id,
        task_id="refresh_changed_players",
        rate_max_requests=web_rpm,
        lane="default",
    )
    try:
        summary = refresh_changed_players(
            state_path=STATE_DIR / DEFAULT_STATE_FILE,
            client=client,
            raw_store=RawResponseStore.from_env(),
            writer=PyIcebergBronzeWriter(),
            cycle_id=run_id,
            limit_players=_int_env("TM_DAILY_REFRESH_MAX_CHANGED_PLAYERS", 500),
            players_per_commit=_int_env("TM_DAILY_REFRESH_PLAYERS_PER_COMMIT", 100),
            max_duration_seconds=_float_env("TM_DAILY_REFRESH_MAX_REFRESH_MINUTES", 120.0) * 60.0,
            await_scan_run_id=run_id,
            scan_startup_grace_seconds=_float_env("TM_DAILY_REFRESH_SCAN_STARTUP_GRACE_SECONDS", 120.0),
        )
    finally:
        client.close()
    if summary.players_failed > 0 or (
        summary.players_planned > 0
        and summary.players_refreshed == 0
        and summary.players_signal_only == 0
        and summary.stopped_reason is not None
    ):
        raise RuntimeError(
            "Transfermarkt daily refresh failed: "
            f"players_refreshed={summary.players_refreshed}/{summary.players_planned} "
            f"players_failed={summary.players_failed} stopped_reason={summary.stopped_reason}"
        )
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
    return dag
