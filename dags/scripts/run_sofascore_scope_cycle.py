#!/usr/bin/env python3
"""Run one immutable source-native SofaScore tournament-season scope."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "dags") not in sys.path:
    sys.path.insert(0, str(ROOT / "dags"))

from dags.utils.sofascore_dq import run_scope_bronze_dq  # noqa: E402
from scrapers.sofascore import trino_accounting  # noqa: E402
from scrapers.sofascore.all_mens_campaign import (  # noqa: E402
    ScopeOverlayPaths,
    load_exact_scope,
    render_scope_overlays,
)


# #1358: wall-clock epoch by which the capture runner must have stopped taking
# allocations (it keeps a margin for the final MERGE and the manifest flush).
SCOPE_DEADLINE_ENV = "SOFASCORE_SCOPE_DEADLINE_EPOCH"
WINDOW_DEADLINE_ENV = "SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH"
# #1374: the players phase buys player profiles of a closed history scope; it
# runs as its own lane and never inside ``all``.  #1368: season_fields is the
# refresh lane's cheap seasonal renewal — the four normalized season
# endpoints on an admission-day key, no schedule pages.
PLAN_PHASES = {
    "season": "season",
    "season_fields": "season_fields",
    "matches": "targets",
    "players": "players",
}
CAPTURE_ENTITIES = {
    "season": "all",
    "season_fields": "season_fields",
    "matches": "match_capture",
    "players": "player_capture",
}


def _history_match_ids(environ=None) -> Optional[tuple[str, ...]]:
    """Read the controller-only exact universe; ordinary calls stay unchanged."""
    env = os.environ if environ is None else environ
    raw = env.get("SOFASCORE_HISTORY_MATCH_IDS_JSON")
    if raw is None:
        return None
    if (
        env.get("SOFASCORE_HISTORY_PHASE") != "matches"
        or env.get("SOFASCORE_HISTORY_SEASON_EVIDENCE") != "bronze"
    ):
        raise ValueError("history match IDs require history phase=matches and evidence=bronze")
    try:
        values = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("SOFASCORE_HISTORY_MATCH_IDS_JSON must be a JSON array") from exc
    if not isinstance(values, list):
        raise ValueError("SOFASCORE_HISTORY_MATCH_IDS_JSON must be a JSON array")
    from dags.scripts.prepare_sofascore_workload import normalize_explicit_match_ids

    return normalize_explicit_match_ids(values)


def _recheck_match_ids(environ=None) -> Optional[tuple[str, ...]]:
    """Read an explicit post-maturity recheck match universe (#2768)."""
    env = os.environ if environ is None else environ
    raw = env.get("SOFASCORE_RECHECK_MATCH_IDS_JSON")
    if raw is None:
        return None
    try:
        values = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("SOFASCORE_RECHECK_MATCH_IDS_JSON must be a JSON array") from exc
    if not isinstance(values, list):
        raise ValueError("SOFASCORE_RECHECK_MATCH_IDS_JSON must be a JSON array")
    from dags.scripts.prepare_sofascore_workload import normalize_explicit_match_ids

    return normalize_explicit_match_ids(values)


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _phase_report(path: Path) -> dict[str, Any]:
    """Read what the capture runner wrote for this phase, if anything.

    The runner already records its failure messages and endpoint counters in
    ``<output-dir>/<phase>.json``; without this the cycle result kept only an
    exit code and every red attempt looked reasonless (#1260).
    """

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"errors": []}
    if not isinstance(payload, dict):
        return {"errors": []}
    report: dict[str, Any] = {
        "errors": [str(message) for message in payload.get("errors") or []]
    }
    traffic = payload.get("traffic")
    if isinstance(traffic, dict):
        for field in (
            "status_counts",
            "status_counts_stage",
            "endpoints",
            "request_count",
            "source_request_count",
            "replay_hits",
            "control_channel_failures",
            "accounting_uncertain",
            "player_universe_gaps",
            "trino_queries",
        ):
            if field in traffic:
                report[field] = traffic[field]
    if isinstance(traffic, dict) and "paid_proxy_bytes" in traffic:
        report["paid_proxy_bytes"] = traffic["paid_proxy_bytes"]
    # #1352: rows refused one by one instead of failing the phase.  #1358:
    # ``partial`` is a capture that stopped at its own ceiling.
    for field in (
        "schedule_rows", "league_table_rows", "rounds_rows",
        "cup_trees_rows", "participants_rows", "referee_profile_rows",
        "rejected_rows", "rejected_players", "rejected_endpoints", "partial",
        "endpoint_availability",
        "schedule_inventory",
        "match_phase_ready", "full_complete", "optional_endpoint_errors",
        "planned_endpoints", "terminal_endpoints", "endpoint_completeness",
        "matches_total", "matches_skipped_existing", "matches_complete",
        "fallback", "fallback_reason", "season_field_guard_rejects",
        "source_incomplete",
    ):
        if field in payload:
            report[field] = payload[field]
    if "player_universe_gaps" not in report and isinstance(
        payload.get("player_universe_gaps"), list
    ):
        report["player_universe_gaps"] = len(payload["player_universe_gaps"])
    return report


def verified_empty_schedule(phase: Mapping[str, Any], scope: Mapping[str, Any]) -> bool:
    """Only a committed, fully enumerated exact season can justify waiting.

    A missing target signature or an empty Bronze lookup is not this evidence.
    In particular, overdue notstarted rows remain unresolved schedule data;
    waiting does not claim that they are future games or that history is done.
    """
    inventory = phase.get("schedule_inventory")
    return (
        phase.get("phase") == "season" and phase.get("status") == "success"
        and isinstance(inventory, dict) and inventory.get("verified") is True
        and all(inventory.get(key) == scope.get(key) and scope.get(key) is not None
                for key in ("tournament_id", "source_season_id", "canonical_season"))
        and type(inventory.get("finished_matches")) is int
        and inventory["finished_matches"] == 0
        and type(inventory.get("schedule_events")) is int
        and inventory["schedule_events"] >= 0
    )


def waiting_for_finished_matches(result: Mapping[str, Any], scope: Mapping[str, Any]) -> bool:
    """Validate the waiting outcome at consumer boundaries, including retries."""
    phases = result.get("phases")
    return (
        result.get("status") == "waiting"
        and result.get("waiting_reason") == "season_has_no_finished_matches"
        and isinstance(phases, list) and len(phases) == 1
        and isinstance(phases[0], dict) and verified_empty_schedule(phases[0], scope)
    )


def run_phase(
    phase: str,
    scope: Mapping[str, Any],
    *,
    output_dir: str | Path,
    workload_artifact: str | Path,
) -> dict[str, Any]:
    """Prepare and execute one signed existing capture phase."""

    from dags.scripts.prepare_sofascore_workload import (
        CompetitionSeason,
        PlayerEvidenceNotReady,
        SourceHasNoPlayers,
        prepare_workload_plan,
    )
    from dags.scripts.run_sofascore_scraper import main as run_capture
    from scrapers.sofascore.pipeline import build_manifest_store

    if phase not in PLAN_PHASES:
        raise ValueError("phase must be season, season_fields, matches or players")
    # #1357: count this phase's Trino round-trips from zero.
    trino_accounting.reset()
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    capture_key = str(scope["capture_key"])
    canonical = str(scope["canonical_season"])
    base_run_id = str(scope["run_id"])
    plan_phase = PLAN_PHASES[phase]
    entity = CAPTURE_ENTITIES[phase]
    dag_id = str(scope.get("dag_id") or "dag_backfill_sofascore_all_mens")
    try:
        manifest_store = build_manifest_store(
            str(scope.get("manifest_backend") or "trino")
        )
        plan = prepare_workload_plan(
            dag_id=dag_id,
            base_run_id=base_run_id,
            phase=plan_phase,
            competition_seasons=[CompetitionSeason(capture_key, canonical)],
            artifact_path=workload_artifact,
            output_path=destination / f"{plan_phase}-plan.json",
            raw_store_uri=scope.get("raw_store_uri"),
            manifest_backend=str(scope.get("manifest_backend") or "trino"),
            manifest_store=manifest_store,
            force_replace=bool(scope.get("force_replace")),
            allow_inactive_season=True,
            # #1368: the fields renewal resolves its admission-day key in
            # the preparation itself, so every retry of one day reuses the
            # same frozen plan (and key) instead of drifting across dates.
            season_freshness_key=(
                None if phase == "season_fields" else "final"
            ),
            season_evidence=str(scope.get("season_evidence") or "pages"),
            players_force=True,
            **({"explicit_match_ids": scope["explicit_match_ids"]}
               if "explicit_match_ids" in scope else {}),
            **({"recheck_match_ids": scope["recheck_match_ids"]}
               if "recheck_match_ids" in scope else {}),
        )
    except PlayerEvidenceNotReady as exc:
        # #1374: the season's match evidence has not closed yet.  No plan was
        # written and the runner never started, so zero paid traffic left the
        # cycle — an everyday early-season wait, not an incident.
        return {
            "phase": phase,
            "status": "deferred",
            "exit_code": None,
            "plan": None,
            "deferral_reason": f"{type(exc).__name__}: {exc}",
            "source_request_count": 0,
            "trino_queries": trino_accounting.snapshot(),
        }
    except SourceHasNoPlayers as exc:
        # SofaScore publishes no squads/lineups for this finished competition.
        # Write terminal zero-universe metadata so validate/Bronze DQ can verify
        # zero Bronze players fail-closed without false alerting (#1374).
        _atomic_json(
            destination / f"{phase}.json",
            {
                "entity": entity,
                "tables": [],
                "rows": 0,
                "profile_players": 0,
                "season_stats_rows": 0,
                "season_stats_players": 0,
                "universe_players": 0,
                "players_total": 0,
                "fallback": True,
                "fallback_reason": "no_players_in_source",
                "errors": [],
            },
        )
        return {
            "phase": phase,
            "status": "success",
            "exit_code": 0,
            "plan": None,
            "fallback": True,
            "fallback_reason": "no_players_in_source",
            "note": f"{type(exc).__name__}: {exc}",
            "source_request_count": 0,
            "trino_queries": trino_accounting.snapshot(),
        }
    except Exception as exc:
        # #1351: a plan that cannot be prepared from the scope's stored state
        # (schema-rejected raw, max_pages) is a failed phase with its reason,
        # not a cycle result with ``phases=[]`` that reads as unknown traffic
        # and never builds a quarantine streak (урок 101).  Preparation reads
        # only local raw, the manifest and config — it sends no request to the
        # source, so 0 is the measured count, not a guess.
        return {
            "phase": phase,
            "status": "failed",
            "exit_code": None,
            "plan": None,
            "errors": [f"workload_plan_prepare: {type(exc).__name__}: {exc}"],
            "source_request_count": 0,
            "trino_queries": trino_accounting.snapshot(),
        }
    argv = [
        "--entity", entity,
        "--league", capture_key,
        "--canonical-season", canonical,
        "--allow-inactive-season",
        "--manifest-backend", str(scope.get("manifest_backend") or "trino"),
        "--workload-plan", str(plan),
        "--output", str(destination / f"{phase}.json"),
    ]
    if scope.get("raw_store_uri"):
        argv.extend(["--raw-store-uri", str(scope["raw_store_uri"])])
    if scope.get("force_replace"):
        argv.append("--force-replace")
    report_path = destination / f"{phase}.json"
    # An Airflow retry reuses this directory (sofascore_all_mens_state.py
    # hashes the DagRun id, not the try number), so a report left by the
    # previous try must not be read as this one's.
    report_path.unlink(missing_ok=True)
    exit_code = int(run_capture(argv, manifest_store=manifest_store))
    report = _phase_report(report_path)
    # A runner report without ``traffic`` still gets the phase's count.
    report.setdefault("trino_queries", trino_accounting.snapshot())
    status = "success" if exit_code == 0 else "failed"
    if exit_code == 0 and isinstance(report.get("partial"), dict):
        status = "partial"
    return {
        "phase": phase,
        "status": status,
        "exit_code": exit_code,
        "plan": str(plan),
        **report,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--tournament-id", required=True, type=int)
    parser.add_argument("--source-season-id", required=True, type=int)
    parser.add_argument("--expected-snapshot-id", required=True)
    parser.add_argument("--expected-campaign-id", required=True)
    parser.add_argument(
        "--phase",
        choices=("metadata", "season", "season_fields", "matches", "players", "all"),
        default="all"
    )
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--workload-artifact", required=True)
    parser.add_argument("--raw-store-uri")
    parser.add_argument(
        "--manifest-backend",
        default="trino",
        choices=("pyiceberg", "trino"),
    )
    parser.add_argument("--force-replace", action="store_true")
    parser.add_argument("--run-id")
    parser.add_argument(
        "--season-evidence",
        choices=("pages", "bronze"),
        default="pages",
        help=(
            "bronze: plan the matches phase from finished games already in "
            "bronze.sofascore_schedule instead of season pages (refresh lane; "
            "--phase matches only)."
        ),
    )
    parser.add_argument(
        "--allow-pending-season",
        action="store_true",
        help="Accept a snapshot season whose metadata is still pending.",
    )
    parser.add_argument(
        "--registry-overlay",
        action="store_true",
        help="Refresh lane: overlay the daily registry leagues (#1370).",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    from dags.scripts.prepare_sofascore_workload import PlayerEvidenceNotReady

    parser = _parser()
    args = parser.parse_args(argv)
    if args.season_evidence == "bronze" and args.phase != "matches":
        parser.error("--season-evidence bronze requires --phase matches")
    if args.phase == "players" and args.allow_pending_season:
        # A scope must be captured before its profiles are planned: accepting
        # a pending season here would plan profiles for matches that never
        # closed (#1374).
        parser.error(
            "--phase players cannot use --allow-pending-season: player "
            "profiles are planned only for an already captured scope"
        )
    explicit_ids = _history_match_ids()
    recheck_ids = _recheck_match_ids()
    if explicit_ids is not None and recheck_ids is not None:
        parser.error("history match IDs and recheck match IDs are mutually exclusive")
    if explicit_ids is not None and (
        args.phase != "matches" or args.season_evidence != "bronze" or args.force_replace
    ):
        parser.error("history match IDs require --phase matches --season-evidence bronze without --force-replace")
    if recheck_ids is not None and (
        args.phase != "matches" or args.season_evidence != "bronze" or not args.force_replace
    ):
        parser.error("recheck match IDs require --phase matches --season-evidence bronze with --force-replace")
    output_dir = Path(args.output_dir).resolve()
    output = Path(args.output).resolve()
    started = time.monotonic()
    result: dict[str, Any] = {"status": "running", "phases": [], "errors": [],
                              "started_at": datetime.now(timezone.utc).isoformat()}
    scope: Optional[dict[str, Any]] = None
    previous_registry = os.environ.get("SOFASCORE_REGISTRY_PATH")
    previous_medallion = os.environ.get("MEDALLION_CONFIG_DIR")
    previous_run_id = os.environ.get("SOFASCORE_RUN_ID")
    previous_deadline = os.environ.get(SCOPE_DEADLINE_ENV)
    # #1358: the task's own timeout, counted from the start of this process
    # (the task), so the capture runner stops taking allocations in time.
    timeout_s = os.environ.get("SOFASCORE_SCOPE_TIMEOUT_S", "").strip()
    if timeout_s:
        deadline = time.time() + float(timeout_s)
        # The refresh batch's own deadline (window + retry reserve) caps every
        # task and every retry, whose timeout would otherwise start afresh.
        window = os.environ.get(WINDOW_DEADLINE_ENV, "").strip()
        if window:
            deadline = min(deadline, float(window))
        os.environ[SCOPE_DEADLINE_ENV] = str(deadline)

    def _run_bronze_dq(status: str) -> bool:
        if scope is None or not result["phases"]:
            return True
        # A subset post-maturity recheck (#2768) only revisits already-closed
        # matches and must not fail full-season completeness when an unrelated
        # match in the same active season finishes concurrently; all structural,
        # PK, nullability and counter DQ checks still run unchanged.
        require_complete = (
            status == "success"
            and args.phase in {"matches", "all"}
            and recheck_ids is None
        )
        try:
            report: Any = run_scope_bronze_dq(
                scope, result["phases"], require_complete=require_complete
            )
        except Exception as exc:
            report = {
                "status": "failed",
                "errors": [f"{type(exc).__name__}: {exc}"],
            }
        if report is not None:
            result["bronze_dq"] = report
        if isinstance(report, Mapping) and report.get("status") == "success":
            return True
        details: list[str] = []
        if isinstance(report, Mapping):
            for field in ("violations", "errors"):
                for item in report.get(field) or []:
                    if isinstance(item, Mapping):
                        details.append(
                            str(item.get("message") or item.get("name") or item)
                        )
                    else:
                        details.append(str(item))
        if details:
            summary = "; ".join(details[:5])
        elif isinstance(report, Mapping):
            summary = f"status={report.get('status')!r}"
        else:
            summary = f"unexpected report {type(report).__name__}"
        result["errors"].append(f"Bronze DQ failed: {summary}")
        result["status"] = "failed"
        return False

    def _finish(status: str) -> int:
        result["status"] = status
        result["elapsed_s"] = round(time.monotonic() - started, 1)
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        result["bytes"] = sum(
            int(phase.get("paid_proxy_bytes") or 0) for phase in result["phases"]
        )
        if status == "failed":
            exit_code = 1
        elif status == "deferred":
            exit_code = 0
        else:
            exit_code = 0 if _run_bronze_dq(status) else 1
        _atomic_json(output, result)
        directory = os.environ.get("SOFASCORE_REFRESH_EVIDENCE_DIR", "").strip()
        if directory:
            import hashlib
            from scrapers.sofascore.refresh_evidence import write_immutable
            # Preserve each physical attempt before a retry overwrites output.
            # The existing runner remains the sole producer of its result.
            attempt = hashlib.sha256((str(result.get("run_id")) + result["started_at"]).encode()).hexdigest()[:24]
            write_immutable(Path(directory) / "scope-attempts" / (attempt + ".json"), result)
        return exit_code

    try:
        scope = load_exact_scope(
            args.snapshot,
            tournament_id=args.tournament_id,
            source_season_id=args.source_season_id,
            expected_snapshot_id=args.expected_snapshot_id,
            expected_campaign_id=args.expected_campaign_id,
            allow_pending_season=bool(args.allow_pending_season),
            registry_overlay=bool(args.registry_overlay),
        )
        paths = render_scope_overlays(scope, output_dir / "scope")
        run_id = args.run_id or (
            "manual__sofascore-all-men__"
            + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            + "__"
            + str(scope["scope_digest"])[:16]
        )
        scope.update({
            "run_id": run_id,
            "raw_store_uri": args.raw_store_uri,
            "manifest_backend": args.manifest_backend,
            "force_replace": bool(args.force_replace),
            "season_evidence": args.season_evidence,
            "dag_id": (
                os.environ.get("AIRFLOW_CTX_DAG_ID")
                or "dag_backfill_sofascore_all_mens"
            ),
        })
        if explicit_ids is not None:
            scope["explicit_match_ids"] = explicit_ids
        if recheck_ids is not None:
            scope["recheck_match_ids"] = recheck_ids
        os.environ["SOFASCORE_REGISTRY_PATH"] = str(paths.registry_path)
        os.environ["MEDALLION_CONFIG_DIR"] = str(paths.competitions_path.parent)
        os.environ["SOFASCORE_RUN_ID"] = run_id
        result.update({
            "snapshot_id": scope["snapshot_id"],
            "campaign_id": scope["campaign_id"],
            "scope_digest": scope["scope_digest"],
            "tournament_id": scope.get("tournament_id", args.tournament_id),
            "source_season_id": scope.get(
                "source_season_id", args.source_season_id
            ),
            "capture_key": scope["capture_key"],
            "canonical_season": scope["canonical_season"],
            "run_id": run_id,
        })
        phases = {
            "metadata": (),
            "season": ("season",),
            "season_fields": ("season_fields",),
            "matches": ("matches",),
            "players": ("players",),
            "all": ("season", "matches"),
        }[args.phase]
        for phase in phases:
            phase_result = run_phase(
                phase,
                scope,
                output_dir=output_dir,
                workload_artifact=args.workload_artifact,
            )
            result["phases"].append(phase_result)
            phase_errors = phase_result.get("errors") or []
            result["errors"].extend(f"{phase}: {message}" for message in phase_errors)
            if phase_result.get("status_counts") is not None:
                result["status_counts"] = phase_result["status_counts"]
                result.pop("status_counts_stage", None)
                if phase_result.get("status_counts_stage") is not None:
                    result["status_counts_stage"] = phase_result[
                        "status_counts_stage"
                    ]
            if phase_result.get("status") == "partial":
                partial = phase_result["partial"]
                for field in ("remaining_matches", "stop_reason"):
                    result[field] = partial.get(field)
                result["capture_elapsed_s"] = partial.get("elapsed_s")
                return _finish("partial")
            if phase_result.get("status") == "deferred":
                # #1374: the players lane waits for the season's match
                # evidence to close; zero paid traffic left the cycle.
                # No capture ran, so Bronze DQ does not apply to this wait.
                result["deferral_reason"] = str(
                    phase_result.get("deferral_reason") or ""
                )
                return _finish("deferred")
            if phase_result.get("status") != "success":
                if not phase_errors:
                    result["errors"].append(
                        f"{phase}: exit_code={phase_result.get('exit_code')}, "
                        "phase report missing"
                    )
                return _finish("failed")
            if args.phase == "all" and verified_empty_schedule(phase_result, scope):
                result["waiting_reason"] = "season_has_no_finished_matches"
                return _finish("waiting")
        return _finish("success")
    except PlayerEvidenceNotReady as exc:
        # #1374: the scope was too early and no paid traffic happened.
        # No capture ran, so Bronze DQ does not apply to this wait.
        result["deferral_reason"] = f"{type(exc).__name__}: {exc}"
        return _finish("deferred")
    except Exception as exc:
        result["errors"].append(f"{type(exc).__name__}: {exc}")
        return _finish("failed")
    finally:
        for key, previous in (
            ("SOFASCORE_REGISTRY_PATH", previous_registry),
            ("MEDALLION_CONFIG_DIR", previous_medallion),
            ("SOFASCORE_RUN_ID", previous_run_id),
            (SCOPE_DEADLINE_ENV, previous_deadline),
        ):
            if previous is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = previous


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["ScopeOverlayPaths", "main", "run_phase", "run_scope_bronze_dq",
           "verified_empty_schedule", "waiting_for_finished_matches"]
