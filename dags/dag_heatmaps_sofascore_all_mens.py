"""SofaScore player heatmaps collection DAG (#1373) in the isolated contour.

Collects per-match player heatmap coordinates via the shared-lease Safari TLS
transport on ``sofascore_gw_players``, persists match-level raw bundles to
SeaweedFS S3 first, and atomically commits typed rows into
``iceberg.bronze.sofascore_player_heatmaps``.

Shares ``sofascore_players_pool`` so active leases across ``dag_players`` and
``dag_heatmaps`` stay within the gateway's concurrency cap, while running in
quiet gaps and overnight windows clear of maintenance/compaction crunches.
Created ``paused`` by default (explicit owner approval required to unpause).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from utils.default_args import DEFAULT_ARGS as BASE_DEFAULT_ARGS


DAG_ID = "dag_heatmaps_sofascore_all_mens"
HEATMAP_SCRIPT = "/opt/airflow/scripts/run_sofascore_heatmaps.py"
DEFAULT_CHECKPOINT_PATH = "/opt/airflow/runtime/sofascore/all-men/heatmaps-checkpoint.json"
DEFAULT_RUN_ROOT = "/opt/airflow/runtime/sofascore/all-men/heatmaps-runs"

HEATMAP_SCOPES = ("fresh", "top20", "all")
DEFAULT_SCOPE = "all"
DEFAULT_WORKERS = 4
DEFAULT_RATE_LIMIT_PER_MINUTE = 240
DEFAULT_BUDGET_CAP_MB = 50
DEFAULT_FLUSH_MATCHES = 100
DEFAULT_MIN_MATCH_AGE_HOURS = 18
DEFAULT_MAX_MATCHES = 3000
DEFAULT_MAX_RUNTIME_SECONDS = 5700

# Ten runs/day UTC (00:30, 03:30, 06:30, 08:30, 10:30, 12:30, 14:30, 16:30, 18:30, 22:30):
# - 10 * 50 MB = 500 MB/day <= 1100 MB gateway cap (leaves >=600 MB for dag_players).
# - Shared pool has 4 slots (3 player tasks + 1 heatmap task), so 06:30 no longer starves.
# - Clear of 01:20-03:15 Trino/compaction (00:30 plans before 01:20; collect uses zero Trino),
#   Sunday 05:00-06:00 manifest maintenance, and 20:10-21:30 backup/restore.
HEATMAPS_SCHEDULE = os.environ.get(
    "SOFASCORE_HEATMAPS_SCHEDULE", "30 0,3,6,8,10,12,14,16,18,22 * * *"
)
HEATMAPS_POOL = (
    os.environ.get("SOFASCORE_HEATMAPS_POOL", "").strip()
    or os.environ.get("SOFASCORE_PLAYERS_POOL", "").strip()
    or "sofascore_players_pool"
)
HEATMAPS_PLAN_TIMEOUT = timedelta(minutes=15)
HEATMAPS_EXECUTION_TIMEOUT = timedelta(minutes=110)
HEATMAPS_DAGRUN_TIMEOUT = timedelta(hours=2, minutes=30)

DEFAULT_ARGS: dict[str, Any] = {**BASE_DEFAULT_ARGS, "retries": 0}

PARAMS: dict[str, Any] = {
    "scope": Param(DEFAULT_SCOPE, enum=list(HEATMAP_SCOPES)),
    "workers": Param(DEFAULT_WORKERS, type="integer", minimum=1, maximum=8),
    "rate_limit_per_minute": Param(
        DEFAULT_RATE_LIMIT_PER_MINUTE, type="integer", minimum=1, maximum=600
    ),
    "budget_cap_mb": Param(DEFAULT_BUDGET_CAP_MB, type="integer", minimum=1, maximum=60),
    "flush_matches": Param(DEFAULT_FLUSH_MATCHES, type="integer", minimum=1, maximum=500),
    "min_match_age_hours": Param(
        DEFAULT_MIN_MATCH_AGE_HOURS, type="integer", minimum=0, maximum=168
    ),
    "max_matches": Param(DEFAULT_MAX_MATCHES, type="integer", minimum=0),
}


def _safe_run_component(run_id: object) -> str:
    text = str(run_id or "manual")
    prefix = re.sub(r"[^A-Za-z0-9_.-]+", "_", text).strip(".") or "run"
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:10]
    return f"{prefix[:64]}-{digest}"


def _run_dir_for_run_id(run_id: object) -> Path:
    root = os.environ.get("SOFASCORE_HEATMAPS_RUN_DIR", "").strip() or DEFAULT_RUN_ROOT
    return Path(root) / _safe_run_component(run_id)


def _require_int_range(params: dict[str, Any], name: str, default: int, *, low: int, high: int) -> int:
    value = params.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int) or not (low <= value <= high):
        raise AirflowException(f"Heatmap DAG param {name!r} must be an integer in {low}..{high}, got {value!r}")
    return value


def _runtime_seconds_limit() -> int:
    raw = os.environ.get("SOFASCORE_HEATMAPS_RUNTIME_SECONDS", "").strip()
    if not raw:
        return DEFAULT_MAX_RUNTIME_SECONDS
    try:
        value = int(raw)
    except ValueError as exc:
        raise AirflowException(f"SOFASCORE_HEATMAPS_RUNTIME_SECONDS must be an integer, got {raw!r}") from exc
    if not (1 <= value <= 7200):
        raise AirflowException(f"SOFASCORE_HEATMAPS_RUNTIME_SECONDS must be in 1..7200, got {value}")
    return value


def prepare_heatmaps_run(**context: Any) -> list[dict[str, str]]:
    """Validate DAG params and build per-run file/env paths for the Bash workers."""
    params = dict(context.get("params") or {})
    scope = str(params.get("scope", DEFAULT_SCOPE))
    if scope not in HEATMAP_SCOPES:
        raise AirflowException(f"Heatmap DAG param 'scope' must be one of {HEATMAP_SCOPES}, got {scope!r}")

    workers = _require_int_range(params, "workers", DEFAULT_WORKERS, low=1, high=8)
    rate_limit = _require_int_range(
        params, "rate_limit_per_minute", DEFAULT_RATE_LIMIT_PER_MINUTE, low=1, high=600
    )
    budget_cap_mb = _require_int_range(params, "budget_cap_mb", DEFAULT_BUDGET_CAP_MB, low=1, high=60)
    flush_matches = _require_int_range(params, "flush_matches", DEFAULT_FLUSH_MATCHES, low=1, high=500)
    min_age_hours = _require_int_range(
        params, "min_match_age_hours", DEFAULT_MIN_MATCH_AGE_HOURS, low=0, high=168
    )
    max_matches = _require_int_range(params, "max_matches", DEFAULT_MAX_MATCHES, low=0, high=1_000_000)
    max_runtime_seconds = _runtime_seconds_limit()

    checkpoint_path = os.environ.get("SOFASCORE_HEATMAPS_CHECKPOINT", "").strip() or DEFAULT_CHECKPOINT_PATH
    run_dir = _run_dir_for_run_id(context.get("run_id"))
    run_dir.mkdir(parents=True, exist_ok=True)
    Path(checkpoint_path).parent.mkdir(parents=True, exist_ok=True)

    env: dict[str, str] = {
        "HEATMAP_SCOPE": scope,
        "HEATMAP_WORKERS": str(workers),
        "HEATMAP_RATE_LIMIT_PER_MINUTE": str(rate_limit),
        "HEATMAP_BUDGET_CAP_MB": str(budget_cap_mb),
        "HEATMAP_FLUSH_MATCHES": str(flush_matches),
        "HEATMAP_MIN_MATCH_AGE_HOURS": str(min_age_hours),
        "HEATMAP_MAX_MATCHES": str(max_matches),
        "HEATMAP_MAX_RUNTIME_SECONDS": str(max_runtime_seconds),
        "HEATMAP_CHECKPOINT_PATH": checkpoint_path,
        "HEATMAP_PLAN_FILE": str(run_dir / "plan.json"),
        "HEATMAP_PLAN_SUMMARY_FILE": str(run_dir / "plan_summary.json"),
        "HEATMAP_COLLECT_SUMMARY_FILE": str(run_dir / "collect_summary.json"),
    }
    control_url = (
        os.environ.get("SOFASCORE_HEATMAPS_PROXY_CONTROL_URL", "").strip()
        or os.environ.get("SOFASCORE_PLAYERS_PROXY_CONTROL_URL", "").strip()
    )
    if control_url:
        env["SOFASCORE_PLAYERS_PROXY_CONTROL_URL"] = control_url
    return [env]


def validate_heatmaps_run(**context: Any) -> dict[str, Any]:
    """Verify the run's JSON summary completed cleanly with zero halted or failed matches."""
    summary_path = _run_dir_for_run_id(context.get("run_id")) / "collect_summary.json"
    try:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise AirflowException(f"Heatmap collect summary is unreadable at {summary_path}: {exc}") from exc
    if not isinstance(summary, dict):
        raise AirflowException(f"Heatmap collect summary must be a JSON object: {summary_path}")

    halted_reason = summary.get("halted_reason")
    if halted_reason:
        raise AirflowException(f"Heatmap run halted: {halted_reason}")

    matches_failed = int(summary.get("matches_failed") or 0)
    if matches_failed > 0:
        raise AirflowException(f"Heatmap run recorded {matches_failed} failed match(es)")

    return {
        "status": "success",
        "matches_planned": int(summary.get("matches_planned") or 0),
        "matches_completed": int(summary.get("matches_completed") or 0),
        "matches_skipped_done": int(summary.get("matches_skipped_done") or 0),
        "rows_written": int(summary.get("rows_written") or 0),
        "provider_bytes": int(summary.get("provider_bytes") or 0),
        "stopped_reason": summary.get("stopped_reason"),
    }


PLAN_COMMAND = f"""
set -euo pipefail
cd /opt/airflow
MAX_MATCHES_ARGS=()
if [ "${{HEATMAP_MAX_MATCHES:-0}}" -gt 0 ]; then
  MAX_MATCHES_ARGS=(--max-matches "${{HEATMAP_MAX_MATCHES}}")
fi
/opt/legacy-scraper-venv/bin/python {HEATMAP_SCRIPT} \\
  --mode plan \\
  --scope "${{HEATMAP_SCOPE}}" \\
  --min-match-age-hours "${{HEATMAP_MIN_MATCH_AGE_HOURS}}" \\
  --checkpoint "${{HEATMAP_CHECKPOINT_PATH}}" \\
  --plan-file "${{HEATMAP_PLAN_FILE}}" \\
  --out "${{HEATMAP_PLAN_SUMMARY_FILE}}" \\
  ${{MAX_MATCHES_ARGS[@]+"${{MAX_MATCHES_ARGS[@]}}"}}
"""

COLLECT_COMMAND = f"""
set -euo pipefail
cd /opt/airflow
/opt/legacy-scraper-venv/bin/python {HEATMAP_SCRIPT} \\
  --mode collect \\
  --lease-mode shared \\
  --plan-file "${{HEATMAP_PLAN_FILE}}" \\
  --checkpoint "${{HEATMAP_CHECKPOINT_PATH}}" \\
  --workers "${{HEATMAP_WORKERS}}" \\
  --rate-limit-per-minute "${{HEATMAP_RATE_LIMIT_PER_MINUTE}}" \\
  --budget-cap-mb "${{HEATMAP_BUDGET_CAP_MB}}" \\
  --flush-matches "${{HEATMAP_FLUSH_MATCHES}}" \\
  --max-runtime-seconds "${{HEATMAP_MAX_RUNTIME_SECONDS}}" \\
  --use-bronze-writer-lock \\
  --out "${{HEATMAP_COLLECT_SUMMARY_FILE}}"
"""


with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Collect SofaScore player heatmaps into Bronze via shared Safari TLS lease",
    schedule=HEATMAPS_SCHEDULE,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    dagrun_timeout=HEATMAPS_DAGRUN_TIMEOUT,
    params=PARAMS,
    tags=["sofascore", "heatmaps", "all-men"],
) as dag:
    prepare = PythonOperator(
        task_id="prepare_heatmaps_run",
        python_callable=prepare_heatmaps_run,
        retries=0,
    )
    plan = BashOperator.partial(
        task_id="plan_heatmaps",
        bash_command=PLAN_COMMAND,
        append_env=True,
        do_xcom_push=False,
        retries=0,
        execution_timeout=HEATMAPS_PLAN_TIMEOUT,
    ).expand(env=prepare.output)
    collect = BashOperator.partial(
        task_id="collect_heatmaps",
        bash_command=COLLECT_COMMAND,
        append_env=True,
        pool=HEATMAPS_POOL,
        pool_slots=1,
        priority_weight=1,
        do_xcom_push=False,
        retries=0,
        execution_timeout=HEATMAPS_EXECUTION_TIMEOUT,
    ).expand(env=prepare.output)
    validate = PythonOperator(
        task_id="validate_heatmaps_run",
        python_callable=validate_heatmaps_run,
        retries=0,
    )

    prepare >> plan >> collect >> validate


__all__ = ["DAG_ID", "dag"]
