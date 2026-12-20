#!/usr/bin/env python3
"""Bounded recovery CLI for prematurely-closed SofaScore matches (#2768).

Default mode is read-only ``--dry-run``: it lists mature finished matches
whose ``statistics`` or ``shotmap`` endpoint was stamped ``not_supported``
(HTTP 404) before ``start_timestamp + maturity_hours`` (default 48 h),
skipping per-endpoint ``low_availability`` scopes.

Passing ``--execute`` runs ``run_sofascore_scope_cycle.py`` per selected scope
with ``--phase matches --season-evidence bronze --force-replace`` and
``SOFASCORE_RECHECK_MATCH_IDS_JSON``, promoting both upgraded 200 payloads
and confirmed 404s back to canonical ``final`` so matches are never retried
forever.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "dags") not in sys.path:
    sys.path.insert(0, str(ROOT / "dags"))

from dags.scripts.run_sofascore_scope_cycle import _atomic_json  # noqa: E402
from dags.utils import sofascore_all_mens_state as state  # noqa: E402
from scrapers.sofascore.iceberg_reads import read_late_postmatch_candidates  # noqa: E402
from scrapers.sofascore.late_postmatch_recheck import (  # noqa: E402
    DEFAULT_LOOKBACK_DAYS,
    DEFAULT_MATURITY_HOURS,
    LateRecheckScopeCandidate,
)


def _positive_int(raw: str) -> int:
    value = int(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("value must be a positive integer")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "List or execute bounded post-maturity rechecks for SofaScore "
            "matches prematurely closed with HTTP 404 before Opta upload."
        )
    )
    parser.add_argument(
        "--league",
        action="append",
        dest="leagues",
        help="Filter by canonical league key (repeatable, e.g. SS-709).",
    )
    parser.add_argument(
        "--season",
        action="append",
        dest="seasons",
        help="Filter by canonical season label (repeatable, e.g. 2627).",
    )
    parser.add_argument(
        "--maturity-hours",
        type=_positive_int,
        default=DEFAULT_MATURITY_HOURS,
        help="Minimum hours after kickoff before a 404 is considered mature (default: 48).",
    )
    parser.add_argument(
        "--lookback-days",
        type=_positive_int,
        default=None,
        help=(
            "Optional max age in days since kickoff. Defaults to 14 when no "
            "--league/--season filter is set, or unlimited when filtered."
        ),
    )
    parser.add_argument(
        "--max-scopes",
        type=_positive_int,
        default=10,
        help="Maximum number of scopes to select/execute (default: 10).",
    )
    parser.add_argument(
        "--max-matches",
        type=_positive_int,
        default=100,
        help="Maximum total matches to select/execute across scopes (default: 100).",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute live bounded rechecks. Without this flag, runs read-only dry-run.",
    )
    parser.add_argument(
        "--snapshot",
        default=os.environ.get(
            "SOFASCORE_ALL_MENS_SNAPSHOT",
            "/opt/airflow/runtime/sofascore/all-men/snapshot.json",
        ),
    )
    parser.add_argument(
        "--policy",
        default=os.environ.get(
            "SOFASCORE_ALL_MENS_POLICY",
            "/opt/airflow/configs/sofascore/all_mens_campaign.json",
        ),
    )
    parser.add_argument(
        "--workload-artifact",
        default=os.environ.get(
            "SOFASCORE_PROXY_BUDGET_ARTIFACT",
            "/opt/airflow/runtime/sofascore/proxy_budget_canary.json",
        ),
    )
    parser.add_argument(
        "--result-dir",
        default=os.environ.get(
            "SOFASCORE_REFRESH_RESULT_DIR",
            state.DEFAULT_REFRESH_RESULT_DIR,
        ),
    )
    parser.add_argument(
        "--scope-timeout-s",
        type=_positive_int,
        default=1800,
        help="Per-scope timeout in seconds during --execute (default: 1800).",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Explicit run ID for --execute (default: UTC timestamped manual id).",
    )
    parser.add_argument(
        "--proxy-control-url",
        default=os.environ.get("SOFASCORE_REFRESH_PROXY_CONTROL_URL", "").strip(),
        help="Optional proxy gateway control URL override for --execute.",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Optional path to write the JSON summary report atomically.",
    )
    parser.add_argument(
        "--allow-during-refresh",
        action="store_true",
        help=(
            "Permit --execute even while dag_refresh_sofascore_all_mens is active "
            "(default: stop cleanly to avoid writer-lock contention)."
        ),
    )
    return parser


def _is_refresh_dag_active(environ: Optional[Mapping[str, str]] = None) -> bool:
    """Return True if dag_refresh_sofascore_all_mens currently has a running/queued DagRun."""
    env = os.environ if environ is None else environ
    raw_dsn = str(env.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "")).strip()
    if not raw_dsn:
        return False
    from scrapers.sofascore.writer_lock import _writer_lock_dsn
    import psycopg2

    conn = psycopg2.connect(
        _writer_lock_dsn(env),
        connect_timeout=5,
        options="-c statement_timeout=5000",
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM dag_run "
                "WHERE dag_id = %s AND state IN ('running', 'queued')",
                ("dag_refresh_sofascore_all_mens",),
            )
            return bool(cur.fetchone()[0])
    finally:
        conn.close()


def _slice_candidates(
    candidates: Sequence[LateRecheckScopeCandidate],
    *,
    max_scopes: int,
    max_matches: int,
) -> list[LateRecheckScopeCandidate]:
    selected: list[LateRecheckScopeCandidate] = []
    remaining_matches = max_matches
    for cand in candidates:
        if len(selected) >= max_scopes or remaining_matches <= 0:
            break
        if len(cand.match_ids) > remaining_matches:
            cand = replace(cand, match_ids=cand.match_ids[:remaining_matches])
        selected.append(cand)
        remaining_matches -= len(cand.match_ids)
    return selected


def _serialize_candidate(cand: LateRecheckScopeCandidate) -> dict[str, Any]:
    return {
        "league": cand.league,
        "season": cand.season,
        "source_tournament_id": cand.source_tournament_id,
        "source_season_id": cand.source_season_id,
        "match_count": len(cand.match_ids),
        "has_endpoint_success": cand.has_endpoint_success,
        "trigger_endpoints": dict(cand.trigger_endpoints),
        "sample_match_ids": list(cand.match_ids[:10]),
    }


def _run_scope(env: Mapping[str, str], *, timeout_s: int) -> dict[str, Any]:
    scope_script = str(ROOT / "dags" / "scripts" / "run_sofascore_scope_cycle.py")
    command = [
        sys.executable,
        scope_script,
        "--snapshot", env["SOFASCORE_CAMPAIGN_SNAPSHOT"],
        "--tournament-id", env["SOFASCORE_TOURNAMENT_ID"],
        "--source-season-id", env["SOFASCORE_SOURCE_SEASON_ID"],
        "--expected-snapshot-id", env["SOFASCORE_EXPECTED_SNAPSHOT_ID"],
        "--expected-campaign-id", env["SOFASCORE_EXPECTED_CAMPAIGN_ID"],
        "--phase", "matches",
        "--season-evidence", "bronze",
        "--allow-pending-season",
        "--registry-overlay",
        "--force-replace",
        "--output-dir", env["SOFASCORE_SCOPE_OUTPUT_DIR"],
        "--output", env["SOFASCORE_SCOPE_RESULT_PATH"],
        "--workload-artifact", env["SOFASCORE_WORKLOAD_ARTIFACT"],
        "--run-id", env["SOFASCORE_SCOPE_RUN_ID"],
    ]
    run_env = {
        **os.environ,
        **env,
        "PYTHONPATH": f"{ROOT}:{ROOT / 'dags'}",
        "AIRFLOW_CTX_DAG_ID": "dag_refresh_sofascore_all_mens",
        "AIRFLOW_CTX_TASK_ID": "recheck_late_postmatch",
    }
    started = time.monotonic()
    try:
        completed = subprocess.run(
            command,
            cwd=str(ROOT),
            env=run_env,
            timeout=timeout_s,
            capture_output=True,
            text=True,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return {
            "scope_key": env["SOFASCORE_SCOPE_KEY"],
            "run_id": env["SOFASCORE_SCOPE_RUN_ID"],
            "exit_code": None,
            "status": "timeout",
            "elapsed_s": round(time.monotonic() - started, 1),
        }

    outcome: dict[str, Any] = {
        "scope_key": env["SOFASCORE_SCOPE_KEY"],
        "run_id": env["SOFASCORE_SCOPE_RUN_ID"],
        "exit_code": completed.returncode,
        "elapsed_s": round(time.monotonic() - started, 1),
        "match_count": len(json.loads(env.get("SOFASCORE_RECHECK_MATCH_IDS_JSON") or "[]")),
    }
    try:
        payload = json.loads(
            Path(env["SOFASCORE_SCOPE_RESULT_PATH"]).read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        payload = None
    if isinstance(payload, dict):
        for field in ("status", "errors", "bytes"):
            if field in payload:
                outcome[field] = payload[field]
        dq = payload.get("bronze_dq")
        if isinstance(dq, dict):
            outcome["bronze_dq_status"] = dq.get("status")
    if completed.returncode != 0:
        outcome.setdefault("status", "failed")
        outcome["stderr_tail"] = completed.stderr.splitlines()[-10:]
    else:
        outcome.setdefault("status", "success")
    return outcome


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parser().parse_args(argv)
    effective_lookback = args.lookback_days
    if effective_lookback is None and not args.leagues and not args.seasons:
        effective_lookback = DEFAULT_LOOKBACK_DAYS

    all_candidates = read_late_postmatch_candidates(
        maturity_hours=args.maturity_hours,
        lookback_days=effective_lookback,
        leagues=args.leagues,
        seasons=args.seasons,
    )
    selected = _slice_candidates(
        all_candidates,
        max_scopes=args.max_scopes,
        max_matches=args.max_matches,
    )

    summary: dict[str, Any] = {
        "mode": "execute" if args.execute else "dry_run",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "maturity_hours": args.maturity_hours,
        "lookback_days": effective_lookback,
        "total_candidate_scopes": len(all_candidates),
        "total_candidate_matches": sum(len(c.match_ids) for c in all_candidates),
        "selected_scopes": len(selected),
        "selected_matches": sum(len(c.match_ids) for c in selected),
        "scopes": [_serialize_candidate(c) for c in selected],
    }

    exit_code = 0
    if args.execute and selected:
        min_required = max(
            state.late_recheck_min_timeout_s(len(c.match_ids)) for c in selected
        )
        if args.scope_timeout_s < min_required:
            raise ValueError(
                f"--scope-timeout-s {args.scope_timeout_s}s is below minimum "
                f"runner headroom {min_required}s for batch size "
                f"{max(len(c.match_ids) for c in selected)}"
            )
        run_id = args.run_id or (
            "manual__late_recheck__"
            + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        )
        task_env: dict[str, str] = {}
        if args.proxy_control_url:
            task_env["SOFASCORE_PROXY_CONTROL_URL"] = args.proxy_control_url
        snapshot = state.read_refresh_snapshot(args.snapshot, policy_path=args.policy)
        envs, unresolved = state.plan_late_recheck_batch(
            snapshot,
            selected,
            scope_timeout_s=args.scope_timeout_s,
            snapshot_path=args.snapshot,
            policy_path=args.policy,
            result_dir=args.result_dir,
            workload_artifact=args.workload_artifact,
            dag_run_id=run_id,
            task_env=task_env,
        )
        outcomes: list[dict[str, Any]] = []
        stopped_reason = "completed"
        for env in envs:
            if not args.allow_during_refresh and _is_refresh_dag_active():
                stopped_reason = "refresh_dag_active"
                break
            outcomes.append(_run_scope(env, timeout_s=args.scope_timeout_s))
        failed = sum(1 for item in outcomes if item.get("exit_code") != 0)
        summary["run_id"] = run_id
        summary["unresolved"] = [f"{lg}|{sn}|{sid}" for lg, sn, sid in unresolved]
        summary["stopped_reason"] = stopped_reason
        summary["outcomes"] = outcomes
        summary["failed_scopes"] = failed
        if failed > 0:
            exit_code = 1

    if args.output:
        _atomic_json(Path(args.output), summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
