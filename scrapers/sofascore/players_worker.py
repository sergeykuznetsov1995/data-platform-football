"""Continuous slot-refill worker for SofaScore player profiles (lane P, Stage 2).

Mirrors ``history_worker`` / ``history_controller`` slot reservation while keeping
player-lane accounting (``players-state.json``, ``players-failures.json``) and
``--phase players`` semantics strictly separate from history.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Optional

from dags.utils import sofascore_all_mens_state as state
from scrapers.sofascore import history_controller, history_worker

PLAYERS_CONTROLLER_SCHEMA_VERSION = 1
DEADLINE_RESERVE_SECONDS = 20 * 60
NEW_SCOPE_MIN_HEADROOM_SECONDS = 25 * 60
DEFAULT_SCOPE_TIMEOUT_SECONDS = 40 * 60
RETRY_SLEEP_SECONDS = 120
UNSTARTED_SEASON_REASON = "season_has_no_finished_matches"
NO_PLAYERS_IN_SOURCE_REASON = "no_players_in_source"

door_open = history_worker.door_open
bronze_dq_failure_reason = history_worker.bronze_dq_failure_reason


def _digest(payload: Any) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def _slot_digest(run: Mapping[str, Any]) -> str:
    return _digest({k: v for k, v in run.items() if k != "slot_digest"})


def _read(path: Path, campaign_id: str) -> dict[str, Any]:
    if not path.exists():
        return {
            "schema_version": PLAYERS_CONTROLLER_SCHEMA_VERSION,
            "campaign_id": campaign_id,
            "snapshot_id": "",
            "run": None,
        }
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:
        raise state.CampaignPlanningError(
            f"cannot read players checkpoint: {exc}"
        ) from exc
    if (
        not isinstance(value, dict)
        or value.get("schema_version") != PLAYERS_CONTROLLER_SCHEMA_VERSION
        or value.get("campaign_id") != campaign_id
    ):
        raise state.CampaignPlanningError("players checkpoint does not match campaign")
    run = value.get("run")
    if run:
        if run.get("plan_digest") != _digest(run.get("plan")):
            raise state.CampaignPlanningError("players checkpoint plan digest mismatch")
        if run.get("mode") == "slots" and run.get("slot_digest") != _slot_digest(run):
            raise state.CampaignPlanningError("players slot ledger digest mismatch")
    return value


def _write(path: Path, document: Mapping[str, Any]) -> None:
    run = document.get("run")
    if isinstance(run, dict) and run.get("mode") == "slots":
        run["slot_digest"] = _slot_digest(run)
    state._write_document_atomically(path, document)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _slot_run(document: Mapping[str, Any], run_id: str) -> dict[str, Any]:
    run = document.get("run")
    if (
        not isinstance(run, dict)
        or run.get("run_id") != run_id
        or run.get("mode") != "slots"
        or run.get("finalized")
    ):
        raise state.CampaignPlanningError("players slot reservation mismatch")
    return run


def read_summary(path: str | Path, campaign_id: str) -> dict[str, Any]:
    return _read(Path(path), campaign_id)


def write_reservation(
    path: str | Path,
    *,
    campaign_id: str,
    snapshot_id: str,
    run_id: str,
    plan: list[dict[str, str]],
    slot_count: int,
    deadline: Optional[str] = None,
    task_env: Mapping[str, str] | None = None,
) -> list[dict[str, str]]:
    """Persist one breadth-first players queue and return its slot worker envs."""
    if isinstance(slot_count, bool) or not isinstance(slot_count, int) or slot_count < 1:
        raise state.CampaignPlanningError("slot_count must be a positive integer")
    destination = Path(path)
    extra_env = {str(k): str(v) for k, v in (task_env or {}).items()}
    deadline_iso = deadline or (
        datetime.now(timezone.utc) + timedelta(hours=4, minutes=30)
    ).isoformat()
    with state._state_lock(destination):
        current = _read(destination, campaign_id)
        existing = current.get("run")
        if existing and not existing.get("finalized") and existing.get("run_id") != run_id:
            raise state.CampaignPlanningError(
                "players controller already holds an active reservation"
            )
        workers = [
            {
                **env,
                **extra_env,
                "SOFASCORE_PLAYERS_SLOT": str(index),
                "SOFASCORE_PLAYERS_CONTROLLER": str(destination),
                "SOFASCORE_PLAYERS_RUN_ID": run_id,
            }
            for index, env in enumerate(plan[:slot_count])
        ]
        document = {
            "schema_version": PLAYERS_CONTROLLER_SCHEMA_VERSION,
            "campaign_id": campaign_id,
            "snapshot_id": snapshot_id,
            "run": {
                "mode": "slots",
                "run_id": run_id,
                "plan": plan,
                "plan_digest": _digest(plan),
                "workers": workers,
                "cursor": 0,
                "slots": {},
                "items": {},
                "deadline": deadline_iso,
                "finalized": not plan,
            },
        }
        _write(destination, document)
        return workers


def claim_scope(
    path: str | Path,
    *,
    campaign_id: str,
    run_id: str,
    slot: int | str,
    now: Optional[datetime] = None,
) -> Optional[tuple[int, dict[str, str]]]:
    """Claim the next unissued scope in FIFO order; restart returns active scope."""
    now = now or datetime.now(timezone.utc)
    destination = Path(path)
    with state._state_lock(destination):
        document = _read(destination, campaign_id)
        run = _slot_run(document, run_id)
        slot_key = str(slot)
        if slot_key not in {str(i) for i in range(len(run["workers"]))}:
            raise state.CampaignPlanningError("unknown players slot")
        active = run["slots"].get(slot_key)
        if active is not None:
            return int(active), run["plan"][run["items"][str(active)]["plan_index"]]
        if now >= datetime.fromisoformat(run["deadline"]):
            return None
        issued = {item["plan_index"] for item in run["items"].values()}
        busy = {
            run["plan"][run["items"][str(idx)]["plan_index"]]["SOFASCORE_TOURNAMENT_ID"]
            for idx in run["slots"].values()
            if idx is not None
        }
        # Prefer spreading across tournaments; fall back to first unissued item
        # when all remaining candidates share a busy tournament.
        next_plan = next(
            (
                i
                for i, env in enumerate(run["plan"])
                if i not in issued and env["SOFASCORE_TOURNAMENT_ID"] not in busy
            ),
            None,
        )
        if next_plan is None:
            next_plan = next(
                (i for i in range(len(run["plan"])) if i not in issued),
                None,
            )
        if next_plan is None:
            return None
        index = run["cursor"]
        run["cursor"] += 1
        run["slots"][slot_key] = index
        run["items"][str(index)] = {
            "slot": slot_key,
            "plan_index": next_plan,
            "started_at": now.isoformat(),
            "attempts": 0,
            "outcome": None,
            "accounted": False,
        }
        _write(destination, document)
        return index, run["plan"][next_plan]


def record_scope(
    path: str | Path,
    *,
    campaign_id: str,
    run_id: str,
    slot: int | str,
    index: int,
    outcome: Optional[dict[str, Any]] = None,
    accounted: bool = False,
    started_attempt: bool = False,
) -> None:
    """Persist outcome before accounting; retain slot until accounting succeeds."""
    destination = Path(path)
    with state._state_lock(destination):
        document = _read(destination, campaign_id)
        run = _slot_run(document, run_id)
        item = run["items"].get(str(index))
        if item is None or item["slot"] != str(slot):
            raise state.CampaignPlanningError("players slot owner mismatch")
        if item["accounted"]:
            return
        if run["slots"].get(str(slot)) != index:
            raise state.CampaignPlanningError("players slot active scope mismatch")
        if started_attempt:
            item["attempts"] += 1
        if outcome is not None:
            if item["outcome"] is not None and item["outcome"] != outcome:
                raise state.CampaignPlanningError("players scope outcome is immutable")
            item["outcome"] = outcome
            item["finished_at"] = datetime.now(timezone.utc).isoformat()
        if accounted:
            if item["outcome"] is None:
                raise state.CampaignPlanningError("players scope has no outcome")
            item["accounted"] = True
            run["slots"][str(slot)] = None
        _write(destination, document)


def finalize(path: str | Path, *, campaign_id: str, run_id: str) -> None:
    destination = Path(path)
    with state._state_lock(destination):
        document = _read(destination, campaign_id)
        run = document.get("run")
        if not run or run.get("run_id") != run_id:
            raise state.CampaignPlanningError("players finalize reservation mismatch")
        if not run["finalized"]:
            if run.get("mode") == "slots" and (
                any(v is not None for v in run["slots"].values())
                or any(not item["accounted"] for item in run["items"].values())
            ):
                raise state.CampaignPlanningError("players slots are not accounted")
            run["finalized"] = True
            _write(destination, document)


def players_scope_command(env: Mapping[str, str]) -> list[str]:
    return [
        sys.executable,
        "dags/scripts/run_sofascore_scope_cycle.py",
        "--snapshot",
        env["SOFASCORE_CAMPAIGN_SNAPSHOT"],
        "--tournament-id",
        env["SOFASCORE_TOURNAMENT_ID"],
        "--source-season-id",
        env["SOFASCORE_SOURCE_SEASON_ID"],
        "--expected-snapshot-id",
        env["SOFASCORE_EXPECTED_SNAPSHOT_ID"],
        "--expected-campaign-id",
        env["SOFASCORE_EXPECTED_CAMPAIGN_ID"],
        "--phase",
        "players",
        "--output-dir",
        env["SOFASCORE_SCOPE_OUTPUT_DIR"],
        "--output",
        env["SOFASCORE_SCOPE_RESULT_PATH"],
        "--workload-artifact",
        env["SOFASCORE_WORKLOAD_ARTIFACT"],
        "--run-id",
        env["SOFASCORE_SCOPE_RUN_ID"],
    ]


def execute_scope(env: Mapping[str, str], timeout: float) -> int:
    history_worker._enable_subreaper()
    process = subprocess.Popen(
        players_scope_command(env),
        env={**os.environ, **env},
        start_new_session=True,
    )
    identity = history_worker._process_identity(process.pid)
    try:
        return process.wait(timeout=timeout)
    finally:
        owned = history_worker._kill_owned_tree(process, identity)
        process.wait()
        for _ in range(2):
            for pid in owned:
                if pid != process.pid:
                    try:
                        os.waitpid(pid, 0)
                    except ChildProcessError:
                        pass


def scope_outcome(env: Mapping[str, str], exit_code: int) -> dict[str, Any]:
    path = Path(env["SOFASCORE_SCOPE_RESULT_PATH"])
    try:
        if env.get("SOFASCORE_CAMPAIGN_ACTION") != "players":
            raise ValueError("unknown SofaScore campaign action")
        result = json.loads(path.read_text(encoding="utf-8"))
        campaign, tournament, season = env["SOFASCORE_SCOPE_KEY"].split(":")
        valid = (
            result.get("campaign_id") == campaign
            and int(result.get("tournament_id", 0)) == int(tournament)
            and int(result.get("source_season_id", 0)) == int(season)
            and result.get("run_id") == env.get("SOFASCORE_SCOPE_RUN_ID")
        )
        if not valid:
            raise ValueError("scope result provenance mismatch")
        status = result.get("status")
        if exit_code == 0 and status == "deferred":
            return {
                "status": "deferred",
                "reason": str(result.get("deferral_reason") or ""),
                "source_requests": 0,
            }
        report = result.get("bronze_dq")
        if exit_code == 0 and status == "success":
            dq_reason = bronze_dq_failure_reason(report)
            if dq_reason is not None:
                return {
                    "status": "failed",
                    "reason": dq_reason,
                    "source_requests": state.read_scope_outcome(path)[1],
                    **({"bronze_dq": report} if isinstance(report, dict) else {}),
                }
            players_path = Path(env["SOFASCORE_SCOPE_OUTPUT_DIR"]) / "players.json"
            try:
                players = json.loads(players_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                return {
                    "status": "failed",
                    "reason": f"players result is unreadable: {exc}",
                    "source_requests": state.read_scope_outcome(path)[1],
                    "bronze_dq": report,
                }
            universe = int(players.get("universe_players") or 0)
            if universe <= 0 and players.get("fallback_reason") not in (
                UNSTARTED_SEASON_REASON,
                NO_PLAYERS_IN_SOURCE_REASON,
            ):
                return {
                    "status": "failed",
                    "reason": "players capture committed no player universe",
                    "source_requests": state.read_scope_outcome(path)[1],
                    "bronze_dq": report,
                }
            return {"status": "success", "bronze_dq": report}
        reason, requests = state.read_scope_outcome(path)
        outcome: dict[str, Any] = {
            "status": "failed",
            "reason": reason or "scope cycle failed",
            "source_requests": requests,
        }
        if isinstance(report, dict):
            outcome["bronze_dq"] = report
        return outcome
    except (OSError, ValueError, TypeError) as exc:
        return {
            "status": "failed",
            "reason": f"scope validation: {exc}",
            "source_requests": None,
        }


def stamp_result(
    env: Mapping[str, str],
    item: Mapping[str, Any],
    outcome: Mapping[str, Any],
    run_id: str,
) -> None:
    path = Path(env["SOFASCORE_SCOPE_RESULT_PATH"])
    try:
        result = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        result = {
            "run_id": env["SOFASCORE_SCOPE_RUN_ID"],
            "campaign_id": env["SOFASCORE_EXPECTED_CAMPAIGN_ID"],
            "tournament_id": int(env["SOFASCORE_TOURNAMENT_ID"]),
            "source_season_id": int(env["SOFASCORE_SOURCE_SEASON_ID"]),
            "scope_digest": env["SOFASCORE_SCOPE_KEY"],
            "phases": [],
            "status": outcome["status"],
            "errors": [outcome.get("reason", "missing result")],
        }
    result["players_slot"] = {
        "slot": int(item["slot"]),
        "dag_run_id": run_id,
        "started_at": item["started_at"],
        "finished_at": item.get("finished_at"),
        "terminal_state": outcome["status"],
    }
    result["players_scope_attempt"] = outcome["status"] != "not_started"
    state._write_document_atomically(path, result)


def account_scope(
    environment: Mapping[str, str],
    outcome: Mapping[str, Any],
    *,
    state_path: str | Path,
    failures_path: str | Path,
    release: str,
) -> None:
    campaign = environment["SOFASCORE_EXPECTED_CAMPAIGN_ID"]
    scope_key = environment["SOFASCORE_SCOPE_KEY"]
    run_id = environment["SOFASCORE_SCOPE_RUN_ID"]
    status = outcome["status"]
    if status == "not_started":
        return
    if status == "deferred":
        state.mark_failed(
            failures_path,
            campaign_id=campaign,
            scope_key=scope_key,
            run_id=run_id,
            reason=str(outcome.get("reason") or ""),
            source_requests=0,
            release=release,
            quarantine_on_no_traffic=False,
        )
        return
    if status == "failed" and history_controller.control_plane_failure(outcome):
        return
    if status == "success":
        state.mark_completed(state_path, campaign_id=campaign, scope_key=scope_key)
        state.clear_failed(failures_path, campaign_id=campaign, scope_key=scope_key)
        return
    state.mark_failed(
        failures_path,
        campaign_id=campaign,
        scope_key=scope_key,
        run_id=run_id,
        reason=outcome.get("reason"),
        source_requests=outcome.get("source_requests"),
        release=release,
        season_identity=environment.get("SOFASCORE_SEASON_ALIGNMENT_IDENTITY"),
    )


def run_slot(
    *,
    checkpoint: str | Path,
    campaign_id: str,
    run_id: str,
    slot: int | str,
    state_path: str | Path,
    failures_path: str | Path,
    admitted,
    execute=execute_scope,
    clock=lambda: datetime.now(timezone.utc),
    sleep=time.sleep,
    release: Optional[str] = None,
) -> int:
    """Validate and account each scope before claiming the next FIFO item."""
    release = state.current_release() if release is None else release
    terminated = False
    while True:
        report = read_summary(checkpoint, campaign_id)
        run = report["run"]
        active = run.get("slots", {}).get(str(slot))
        if active is None:
            if not admitted() or clock() >= datetime.fromisoformat(
                run["deadline"]
            ) - timedelta(seconds=NEW_SCOPE_MIN_HEADROOM_SECONDS):
                break
        claimed = claim_scope(
            checkpoint,
            campaign_id=campaign_id,
            run_id=run_id,
            slot=slot,
            now=clock(),
        )
        if claimed is None:
            break
        index, env = claimed
        item = read_summary(checkpoint, campaign_id)["run"]["items"][str(index)]
        outcome = item["outcome"]
        if outcome is None:
            if item["attempts"] > 0 and Path(env["SOFASCORE_SCOPE_RESULT_PATH"]).is_file():
                outcome = scope_outcome(env, 0)
            while outcome is None or outcome["status"] == "failed":
                if not admitted():
                    outcome = outcome or {
                        "status": "not_started" if item["attempts"] == 0 else "failed",
                        "reason": "players admission closed before capture",
                        "source_requests": 0 if item["attempts"] == 0 else None,
                    }
                    break
                if item["attempts"] >= 2:
                    outcome = outcome or {
                        "status": "failed",
                        "reason": "players retry budget exhausted after interruption",
                        "source_requests": None,
                    }
                    break
                remaining = (
                    datetime.fromisoformat(run["deadline"]) - clock()
                ).total_seconds() - DEADLINE_RESERVE_SECONDS
                scope_cap = int(
                    env.get("SOFASCORE_SCOPE_TIMEOUT_S") or DEFAULT_SCOPE_TIMEOUT_SECONDS
                )
                timeout = min(scope_cap, remaining)
                if timeout <= 0:
                    outcome = {
                        "status": "not_started" if item["attempts"] == 0 else "failed",
                        "reason": "players deadline reached",
                        "source_requests": 0 if item["attempts"] == 0 else None,
                    }
                    break
                record_scope(
                    checkpoint,
                    campaign_id=campaign_id,
                    run_id=run_id,
                    slot=slot,
                    index=index,
                    started_attempt=True,
                )
                Path(env["SOFASCORE_SCOPE_RESULT_PATH"]).unlink(missing_ok=True)
                try:
                    code = execute(env, timeout)
                    outcome = scope_outcome(env, code)
                except (Exception, KeyboardInterrupt) as exc:
                    terminated = isinstance(exc, KeyboardInterrupt)
                    outcome = {
                        "status": "failed",
                        "reason": f"scope process: {type(exc).__name__}: {exc}",
                        "source_requests": None,
                    }
                item = read_summary(checkpoint, campaign_id)["run"]["items"][str(index)]
                remaining = (
                    datetime.fromisoformat(run["deadline"]) - clock()
                ).total_seconds() - DEADLINE_RESERVE_SECONDS
                if (
                    terminated
                    or outcome["status"] in {"success", "deferred"}
                    or item["attempts"] >= 2
                    or not admitted()
                    or remaining <= RETRY_SLEEP_SECONDS
                ):
                    break
                try:
                    sleep(RETRY_SLEEP_SECONDS)
                except KeyboardInterrupt:
                    terminated = True
                    break
            record_scope(
                checkpoint,
                campaign_id=campaign_id,
                run_id=run_id,
                slot=slot,
                index=index,
                outcome=outcome,
            )
        item = read_summary(checkpoint, campaign_id)["run"]["items"][str(index)]
        stamp_result(env, item, outcome, run_id)
        account_scope(
            env,
            outcome,
            state_path=state_path,
            failures_path=failures_path,
            release=release,
        )
        record_scope(
            checkpoint,
            campaign_id=campaign_id,
            run_id=run_id,
            slot=slot,
            index=index,
            accounted=True,
        )
        if terminated:
            break
    return 1 if terminated else 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--campaign-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--slot", required=True, type=int)
    parser.add_argument("--state", required=True)
    parser.add_argument("--failures", required=True)
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--pool", required=True)
    args = parser.parse_args(argv)

    def stopped(signum, frame):
        raise KeyboardInterrupt("players worker termination")

    signal.signal(signal.SIGTERM, stopped)
    return run_slot(
        checkpoint=args.checkpoint,
        campaign_id=args.campaign_id,
        run_id=args.run_id,
        slot=args.slot,
        state_path=args.state,
        failures_path=args.failures,
        admitted=lambda: door_open(args.dag_id, args.pool),
    )


if __name__ == "__main__":
    raise SystemExit(main())
