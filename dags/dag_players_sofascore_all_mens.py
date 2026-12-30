"""Player profiles of every closed adult-men SofaScore scope (lane P, #1374).

Every scheduled run the lane takes tournament-seasons the history lane has
already CLOSED — every match committed to Bronze, which is exactly what the
players phase of the scope cycle demands — and buys their player profiles on
the lane's own gateway (``sofascore_gw_players``) and its own Airflow pool
(``sofascore_players_pool``).  The queue is the history lane's ``state.json``,
read-only here; the lane keeps its own ``players-state.json`` and
``players-failures.json`` next to it, so a scope parked by the history lane
is not parked here and vice versa.

The registry leagues of the daily ingest are NOT excluded by a knob: the
denominator (#1353) decides — a ``queue_priority 0`` tournament is never
planned and every core scope of every year ranks before any disputed one
(``state.plan_players_batch``).

The cadence runs 17 times/day across nearly 24 h (avoiding 01:00-03:59 UTC
night Trino crunch/compaction, Sunday 05:00-06:00 UTC manifest maintenance,
and the 20:00-21:59 UTC backup/restore window).  Manual/rare-window delivery
replaces the former 13 h overnight idle gap.  ``max_active_runs=1`` and
``catchup=False`` prevent overlapping runs if a slow batch hits retries.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from scrapers.sofascore import players_worker
from utils import sofascore_all_mens_state as state
from utils.default_args import DEFAULT_ARGS
from utils.sofascore_dq import summarize_bronze_dq_reports


DAG_ID = "dag_players_sofascore_all_mens"
SNAPSHOT_PATH = os.environ.get(
    "SOFASCORE_ALL_MENS_SNAPSHOT",
    "/opt/airflow/runtime/sofascore/all-men/snapshot.json",
)
POLICY_PATH = os.environ.get(
    "SOFASCORE_ALL_MENS_POLICY",
    "/opt/airflow/configs/sofascore/all_mens_campaign.json",
)
# The history lane's memory is the QUEUE of this lane, read-only here.
HISTORY_STATE_PATH = os.environ.get(
    "SOFASCORE_ALL_MENS_STATE",
    "/opt/airflow/runtime/sofascore/all-men/state.json",
)
STATE_PATH = os.environ.get(
    "SOFASCORE_PLAYERS_STATE",
    "/opt/airflow/runtime/sofascore/all-men/players-state.json",
)
FAILURES_PATH = str(Path(STATE_PATH).with_name("players-failures.json"))
CONTROLLER_PATH = str(Path(STATE_PATH).with_name("players-controller.json"))
RESULT_DIR = (
    os.environ.get("SOFASCORE_PLAYERS_RESULT_DIR", "").strip()
    or state.DEFAULT_PLAYERS_RESULT_DIR
)
WORKLOAD_ARTIFACT = os.environ.get(
    "SOFASCORE_PROXY_BUDGET_ARTIFACT",
    "/opt/airflow/runtime/sofascore/proxy_budget_canary.json",
)

# Stage 1 speedup: 17 runs/day (eliminates the former 13 h overnight idle gap)
# while staying clear of 01:00-03:59 UTC Trino crunch/compaction, Sunday
# 05:00-06:00 UTC manifest maintenance, and 20:00-21:59 UTC backup/restore.
# Overridable via SOFASCORE_PLAYERS_SCHEDULE.
# ``max_active_runs=1`` + ``catchup=False`` prevent overlap, and the 4.5 h
# dagrun_timeout still holds the full worst-case batch plus booking reserve.
PLAYERS_SCHEDULE = os.environ.get(
    "SOFASCORE_PLAYERS_SCHEDULE",
    "5 0,4,6,7,8,9,10,11,12,13,14,15,16,17,18,22,23 * * *",
)
PLAYERS_DAGRUN_TIMEOUT = timedelta(hours=4, minutes=30)
# Scopes run in parallel waves of ``PLAYERS_MAX_ACTIVE_TASKS`` (default 3), and a
# scope may be attempted twice (``retries=1``), so the window has to hold BOTH
# attempts for each wave (lesson of Sol round 12 on the refresh lane: counting
# one attempt made the arithmetic decorative).  Live measurement 2026-09-04: the
# largest league took 34 min end to end; campaign tournaments are smaller.
# 40 min, not 45: at 45 the worst case (3 waves x 2 attempts) spends the whole
# 270-minute DagRun and ``validate`` and ``finalize`` never run, so a scope whose
# capture SUCCEEDED is not booked and gets bought again next run.  40 leaves
# 30 min of slack and keeps PLAYERS_BATCH_FITS at 3 * PLAYERS_MAX_ACTIVE_TASKS (9).
PLAYERS_SCOPE_TIMEOUT = timedelta(minutes=40)
PLAYERS_SCOPE_ATTEMPTS = 2
# What validate/finalize may keep of the window in the worst case: a batch
# that eats it books nothing and re-buys its scopes next run.
PLAYERS_BOOKING_RESERVE = timedelta(minutes=20)
PLAYERS_MAX_ACTIVE_TASKS = state.env_int(
    "SOFASCORE_PLAYERS_MAX_ACTIVE_TASKS", 3, 1, 16
)
PLAYERS_SLOT_QUEUE_SIZE = state.env_int(
    "SOFASCORE_PLAYERS_SLOT_QUEUE_SIZE", 90, 1, 256
)
PLAYERS_WORKER_TIMEOUT = PLAYERS_DAGRUN_TIMEOUT - PLAYERS_BOOKING_RESERVE
PLAYERS_BATCH_WAVES_FIT = int(
    PLAYERS_DAGRUN_TIMEOUT / (PLAYERS_SCOPE_TIMEOUT * PLAYERS_SCOPE_ATTEMPTS)
)
PLAYERS_BATCH_FITS = PLAYERS_BATCH_WAVES_FIT * PLAYERS_MAX_ACTIVE_TASKS
PLAYERS_BATCH_SIZE = min(
    state.env_int(
        "SOFASCORE_PLAYERS_BATCH_SIZE", state.DEFAULT_PLAYERS_BATCH_SIZE, 1, 64
    ),
    PLAYERS_BATCH_FITS,
)
PLAYERS_BATCH_WAVES = math.ceil(PLAYERS_BATCH_SIZE / PLAYERS_MAX_ACTIVE_TASKS)
if (
    PLAYERS_DAGRUN_TIMEOUT
    - PLAYERS_BATCH_WAVES * PLAYERS_SCOPE_TIMEOUT * PLAYERS_SCOPE_ATTEMPTS
    < PLAYERS_BOOKING_RESERVE
):
    raise AirflowException(
        "players window does not keep the booking reserve: waves x timeout x "
        "attempts leaves less than "
        f"{PLAYERS_BOOKING_RESERVE} for validate and finalize"
    )
# A literal default, NOT ``INGEST_SCRAPER_POOL``: a silent fall back into the
# shared pool would bring back exactly the 429 ``concurrency_limited`` storm
# the three lanes of #1244 were separated to end.  An empty override is not
# an invitation to share the daily ingest's pool either.
PLAYERS_POOL = (
    os.environ.get("SOFASCORE_PLAYERS_POOL", "").strip() or "sofascore_players_pool"
)
PLAYERS_MAX_SCOPE_ATTEMPTS = state.env_int(
    "SOFASCORE_PLAYERS_MAX_SCOPE_ATTEMPTS", state.DEFAULT_MAX_SCOPE_ATTEMPTS, 1, 100
)
# Forwarded into every planned task.  The freshness key lives HERE and never in
# the scheduler environment: there it would freeze the daily ingest's weekly
# profile rotation.  "final" is the campaign's key for a closed season, so a
# retry or a resumed scope replays from raw for free instead of paying twice.
# #1374: pace at 60 req/min (same default as history, configurable via
# SOFASCORE_PLAYERS_RATE_LIMIT_PER_MINUTE) and pass the task timeout so a giant
# tournament stops cleanly before Airflow SIGTERM without latching a lease.
PLAYERS_RATE_LIMIT_PER_MINUTE = state.env_int(
    "SOFASCORE_PLAYERS_RATE_LIMIT_PER_MINUTE", 60, 1, 60
)
PLAYERS_TASK_ENV: dict[str, str] = {
    "SOFASCORE_PLAYER_FRESHNESS_KEY": "final",
    "SOFASCORE_RATE_LIMIT_PER_MINUTE": str(PLAYERS_RATE_LIMIT_PER_MINUTE),
    "SOFASCORE_SCOPE_TIMEOUT_S": str(int(PLAYERS_SCOPE_TIMEOUT.total_seconds())),
}
_control_url = os.environ.get("SOFASCORE_PLAYERS_PROXY_CONTROL_URL", "").strip()
if _control_url:
    PLAYERS_TASK_ENV["SOFASCORE_PROXY_CONTROL_URL"] = _control_url
PLAYERS_TASK_IDS = frozenset({
    "plan_players_batch",
    "run_players_scope",
    "validate_players_scope",
    "finalize_players_run",
})
# ``run_sofascore_scraper`` stamps this fallback reason into players.json when
# a season simply has not started; kept as a literal because importing the
# runner at DAG parse would drag the whole scraper stack in.  The scope cycle
# stamps the same text as its waiting reason.
UNSTARTED_SEASON_REASON = "season_has_no_finished_matches"
NO_PLAYERS_IN_SOURCE_REASON = "no_players_in_source"


def _recover_players_reservation(snapshot: dict[str, Any], run_id: str) -> None:
    if not Path(CONTROLLER_PATH).exists():
        return
    report = players_worker.read_summary(CONTROLLER_PATH, snapshot["campaign_id"])
    previous = report.get("run")
    if not previous or previous["finalized"] or previous["run_id"] == run_id:
        return
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    with create_session() as session:
        old = session.query(DagRun).filter(
            DagRun.dag_id == DAG_ID, DagRun.run_id == previous["run_id"],
        ).one_or_none()
        if old is None or _task_state(old) not in {"success", "failed"}:
            raise AirflowException("previous players reservation has no terminal DagRun")

        class RecoveredTI:
            def xcom_pull(self, **kwargs):
                return previous["plan"]

            def xcom_push(self, **kwargs):
                pass

        _finalize_players_run(ti=RecoveredTI(), dag_run=old, run_id=previous["run_id"])


def _players_pool_slots(pool_name: str) -> int | None:
    """Return live slot count for ``pool_name``, or ``None`` when offline."""
    if not os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "").strip():
        return None
    try:
        from airflow.models import Pool
        from airflow.utils.session import create_session

        with create_session() as session:
            lane = session.query(Pool).filter(Pool.pool == pool_name).one_or_none()
            return int(lane.slots) if lane is not None else None
    except Exception:
        return None


def _plan_players_batch(**context: Any) -> list[dict[str, str]]:
    snapshot = state.read_snapshot(SNAPSHOT_PATH, policy_path=POLICY_PATH)
    campaign_id = str(snapshot.get("campaign_id") or "")
    run_id = str(context.get("run_id") or "manual")
    _recover_players_reservation(snapshot, run_id)
    # When deploy.sh drains the players pool to 0 slots, do not open a new
    # 0-byte controller reservation that would park tasks in wait_drained.
    slots = _players_pool_slots(PLAYERS_POOL)
    if slots is not None and slots <= 0:
        return []
    dag_run = context.get("dag_run")
    deadline = (
        (dag_run.start_date + PLAYERS_DAGRUN_TIMEOUT).isoformat()
        if dag_run is not None and getattr(dag_run, "start_date", None)
        else None
    )
    # Keep the continuous slot queue decoupled from the legacy
    # SOFASCORE_PLAYERS_BATCH_SIZE knob (airflow.compose.yaml always exports
    # SOFASCORE_PLAYERS_BATCH_SIZE:-9); operators cap the queue via
    # SOFASCORE_PLAYERS_SLOT_QUEUE_SIZE.
    slot_queue_size = PLAYERS_SLOT_QUEUE_SIZE
    # No ``exclude_tournament_ids``: the denominator decides which tournaments
    # belong to the daily ingest and which queue tier the rest sit in.
    return state.plan_players_batch(
        snapshot,
        completed=state.read_completed(HISTORY_STATE_PATH, campaign_id=campaign_id),
        players_completed=state.read_completed(STATE_PATH, campaign_id=campaign_id),
        failures=state.read_failures(FAILURES_PATH, campaign_id=campaign_id),
        max_scope_attempts=PLAYERS_MAX_SCOPE_ATTEMPTS,
        batch_size=PLAYERS_BATCH_SIZE,
        snapshot_path=SNAPSHOT_PATH,
        policy_path=POLICY_PATH,
        result_dir=RESULT_DIR,
        workload_artifact=WORKLOAD_ARTIFACT,
        dag_run_id=run_id,
        task_env={
            **PLAYERS_TASK_ENV,
            "SOFASCORE_PLAYERS_STATE": STATE_PATH,
            "SOFASCORE_PLAYERS_FAILURES": FAILURES_PATH,
            "SOFASCORE_PLAYERS_POOL": PLAYERS_POOL,
        },
        controller_path=CONTROLLER_PATH,
        players_slots=PLAYERS_MAX_ACTIVE_TASKS,
        players_deadline=deadline,
        slot_queue_size=slot_queue_size,
    )


def _read_scope_dq_report(environment: dict[str, Any]) -> dict[str, Any] | None:
    path = environment.get("SOFASCORE_SCOPE_RESULT_PATH")
    if not path:
        return None
    try:
        result = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    report = result.get("bronze_dq") if isinstance(result, dict) else None
    return report if isinstance(report, dict) else None


def _validate_players_scope(**environment: str) -> dict[str, Any]:
    if "SOFASCORE_PLAYERS_SLOT" in environment:
        run = players_worker.read_summary(
            environment["SOFASCORE_PLAYERS_CONTROLLER"],
            environment["SOFASCORE_EXPECTED_CAMPAIGN_ID"],
        )["run"]
        slot = environment["SOFASCORE_PLAYERS_SLOT"]
        if (
            run.get("mode") != "slots"
            or run["run_id"] != environment["SOFASCORE_PLAYERS_RUN_ID"]
            or run["slots"].get(slot) is not None
            or any(
                not item["accounted"]
                for item in run["items"].values()
                if item["slot"] == slot
            )
        ):
            raise AirflowException("players slot accounting incomplete")
        return {"status": "slot_accounted", "slot": slot}
    result_path = Path(environment["SOFASCORE_SCOPE_RESULT_PATH"])
    try:
        result = json.loads(result_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise AirflowException(f"scope result is unreadable: {exc}") from exc
    if environment.get("SOFASCORE_CAMPAIGN_ACTION") != "players":
        raise AirflowException("unknown SofaScore campaign action")
    campaign_id, tournament_id, season_id = environment[
        "SOFASCORE_SCOPE_KEY"
    ].split(":")
    # The result's snapshot_id is the revision the scope actually ran on; the
    # refresh lane's metadata enrichment may have advanced it after planning
    # (#1354), which leaves the campaign identity and this exact scope intact.
    # The RUN identity is strict: the gateway holds one immutable signed plan
    # per run_id, so a result of another attempt must never book this one.
    if (
        result.get("campaign_id") != campaign_id
        or int(result.get("tournament_id", 0)) != int(tournament_id)
        or int(result.get("source_season_id", 0)) != int(season_id)
        or result.get("run_id") != environment.get("SOFASCORE_SCOPE_RUN_ID")
    ):
        raise AirflowException("scope result provenance mismatch")
    if result.get("status") == "deferred":
        # The match evidence of this scope is not all in Bronze yet.  No paid
        # traffic happened (the runner defers before planning), so the task
        # stays green.  A routine evidence wait is not an incident: the branch
        # opts out of the no-traffic streak, so the scope is never
        # quarantined until a new release — the failure memory only counts
        # attempts and parks the scope for a cooldown window, which brings it
        # back to the head of the queue on its own.
        state.mark_failed(
            FAILURES_PATH,
            campaign_id=campaign_id,
            scope_key=environment["SOFASCORE_SCOPE_KEY"],
            run_id=str(result.get("run_id") or "manual"),
            reason=str(result.get("deferral_reason") or ""),
            source_requests=0,
            release=state.current_release(),
            quarantine_on_no_traffic=False,
        )
        return {
            "status": "deferred",
            "scope_key": environment["SOFASCORE_SCOPE_KEY"],
            "reason": str(result.get("deferral_reason") or ""),
        }
    if result.get("status") != "success":
        raise AirflowException("scope cycle did not finish successfully")
    players_path = (
        Path(environment["SOFASCORE_SCOPE_OUTPUT_DIR"]) / "players.json"
    )
    try:
        players = json.loads(players_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise AirflowException(f"players result is unreadable: {exc}") from exc
    # "Green but empty" guard on the UNIVERSE, not on written rows: a scope that
    # only had to top up legitimately writes zero rows, and a row threshold
    # would park a genuinely finished scope forever.  A season with nothing
    # played says so explicitly through the runner's fallback reason.
    universe = int(players.get("universe_players") or 0)
    if universe <= 0 and players.get("fallback_reason") not in (
        UNSTARTED_SEASON_REASON,
        NO_PLAYERS_IN_SOURCE_REASON,
    ):
        raise AirflowException("players capture committed no player universe")
    state.mark_completed(
        STATE_PATH,
        campaign_id=campaign_id,
        scope_key=environment["SOFASCORE_SCOPE_KEY"],
    )
    state.clear_failed(
        FAILURES_PATH,
        campaign_id=campaign_id,
        scope_key=environment["SOFASCORE_SCOPE_KEY"],
    )
    return {"status": "complete", "scope_key": environment["SOFASCORE_SCOPE_KEY"]}


def _task_state(task_instance: Any) -> str:
    value = getattr(task_instance.state, "value", task_instance.state)
    return str(value or "none").casefold().split(".")[-1]


def _finalize_players_slots(
    reservation: dict[str, Any],
    snapshot: dict[str, Any],
    context: dict[str, Any],
    release: str,
) -> dict[str, Any]:
    campaign, run_id = snapshot["campaign_id"], reservation["run_id"]
    dag_run = context.get("dag_run")
    for index, item in reservation["items"].items():
        if item["accounted"]:
            continue
        ti = (
            dag_run.get_task_instance("run_players_scope", map_index=int(item["slot"]))
            if dag_run
            else None
        )
        if ti is None or _task_state(ti) not in {
            "success", "failed", "upstream_failed", "skipped", "removed",
        }:
            raise AirflowException("players slot is not terminal; cannot reconcile")
        environment = reservation["plan"][item["plan_index"]]
        outcome = item["outcome"]
        if outcome is None and item["attempts"] > 0:
            saved = players_worker.scope_outcome(environment, 0)
            if saved["status"] in {"success", "deferred"}:
                outcome = saved
        outcome = outcome or {
            "status": "not_started" if item["attempts"] == 0 else "failed",
            "reason": "players worker interrupted before accounting",
            "source_requests": 0 if item["attempts"] == 0 else None,
        }
        players_worker.record_scope(
            CONTROLLER_PATH,
            campaign_id=campaign,
            run_id=run_id,
            slot=item["slot"],
            index=int(index),
            outcome=outcome,
        )
        current = players_worker.read_summary(CONTROLLER_PATH, campaign)["run"]["items"][index]
        players_worker.stamp_result(environment, current, outcome, run_id)
        players_worker.account_scope(
            environment,
            outcome,
            state_path=STATE_PATH,
            failures_path=FAILURES_PATH,
            release=release,
        )
        players_worker.record_scope(
            CONTROLLER_PATH,
            campaign_id=campaign,
            run_id=run_id,
            slot=item["slot"],
            index=int(index),
            accounted=True,
        )
    reservation = players_worker.read_summary(CONTROLLER_PATH, campaign)["run"]
    reports = []
    for item in reservation["items"].values():
        outcome = item.get("outcome")
        report = outcome.get("bronze_dq") if isinstance(outcome, dict) else None
        if not isinstance(report, dict):
            report = _read_scope_dq_report(reservation["plan"][item["plan_index"]])
        if isinstance(report, dict):
            reports.append(report)
    bronze_dq = summarize_bronze_dq_reports(reports)
    receipt = {
        "players_slots_receipt": True,
        "dag_run_id": run_id,
        "campaign_id": campaign,
        "finalized": True,
        "claimed_count": reservation["cursor"],
        "plan_digest": reservation["plan_digest"],
        "plan_length": len(reservation["plan"]),
        "items": [
            dict(item, index=int(index), environment=reservation["plan"][item["plan_index"]])
            for index, item in reservation["items"].items()
        ],
        "bronze_dq": bronze_dq,
    }
    destination = Path(RESULT_DIR) / (
        "players-slots-" + hashlib.sha256(run_id.encode()).hexdigest()[:20] + ".json"
    )
    receipt["receipt_digest"] = hashlib.sha256(
        json.dumps(receipt, sort_keys=True).encode()
    ).hexdigest()
    state._write_document_atomically(destination, receipt)
    descriptor = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    players_worker.finalize(CONTROLLER_PATH, campaign_id=campaign, run_id=run_id)
    failed = sum(
        1
        for item in reservation["items"].values()
        if isinstance(item.get("outcome"), dict)
        and item["outcome"].get("status") == "failed"
    )
    return {
        "planned": len(reservation["plan"]),
        "claimed": reservation["cursor"],
        "failed": failed,
        "receipt": str(destination),
        "bronze_dq": bronze_dq,
    }


def _finalize_players_run(**context: Any) -> dict[str, Any]:
    planned = context["ti"].xcom_pull(task_ids="plan_players_batch") or []
    dag_run = context.get("dag_run")
    release = state.current_release()
    run_id = str(context.get("run_id") or "manual")
    if Path(CONTROLLER_PATH).exists():
        snapshot = state.read_snapshot(SNAPSHOT_PATH, policy_path=POLICY_PATH)
        report = players_worker.read_summary(CONTROLLER_PATH, snapshot["campaign_id"])
        reservation = report.get("run")
        if (
            reservation
            and reservation.get("mode") == "slots"
            and reservation["run_id"] == run_id
        ):
            return _finalize_players_slots(reservation, snapshot, context, release)
    failed = 0
    for index, environment in enumerate(planned):
        scope_key = environment.get("SOFASCORE_SCOPE_KEY")
        if not scope_key or dag_run is None:
            continue
        # BOTH mapped tasks, not just the bash one (lesson of PR #1216): a scope
        # whose capture succeeded but whose validation failed would be neither
        # completed nor failed, come back at the head of the queue and be paid
        # for in full again, every single day.
        states = set()
        for task_id in ("run_players_scope", "validate_players_scope"):
            task_instance = dag_run.get_task_instance(task_id, map_index=index)
            if task_instance is not None:
                states.add(_task_state(task_instance))
        if not states & {"failed", "upstream_failed"}:
            continue
        failed += 1
        # #1351: quarantine needs the class of the failure, whether the attempt
        # reached the source at all, and which release ran it.
        reason, source_requests = state.read_scope_outcome(
            environment.get("SOFASCORE_SCOPE_RESULT_PATH")
        )
        state.mark_failed(
            FAILURES_PATH,
            campaign_id=environment["SOFASCORE_EXPECTED_CAMPAIGN_ID"],
            scope_key=scope_key,
            run_id=str(context.get("run_id") or "manual"),
            reason=reason,
            source_requests=source_requests,
            release=release,
            season_identity=environment.get("SOFASCORE_SEASON_ALIGNMENT_IDENTITY"),
        )
    return {"planned": len(planned), "failed": failed}


def _propagate_status(**context: Any) -> dict[str, Any]:
    dag_run = context.get("dag_run")
    if dag_run is None:
        raise AirflowException("players watcher has no DagRun")
    failures = []
    for task_instance in dag_run.get_task_instances():
        if task_instance.task_id not in PLAYERS_TASK_IDS:
            continue
        if _task_state(task_instance) in {"failed", "upstream_failed"}:
            failures.append(task_instance.task_id)
    if failures:
        raise AirflowException(
            "SofaScore players attempt failed: " + ", ".join(sorted(failures))
        )
    return {"status": "success"}


RUN_SCOPE_COMMAND = """
set -euo pipefail
cd /opt/airflow
if [ -n "${SOFASCORE_PLAYERS_SLOT:-}" ]; then
  exec /opt/legacy-scraper-venv/bin/python -m scrapers.sofascore.players_worker \
    --checkpoint "${SOFASCORE_PLAYERS_CONTROLLER}" \
    --campaign-id "${SOFASCORE_EXPECTED_CAMPAIGN_ID}" \
    --run-id "${AIRFLOW_CTX_DAG_RUN_ID}" --slot "${SOFASCORE_PLAYERS_SLOT}" \
    --state "${SOFASCORE_PLAYERS_STATE}" --failures "${SOFASCORE_PLAYERS_FAILURES}" \
    --dag-id "${AIRFLOW_CTX_DAG_ID}" --pool "${SOFASCORE_PLAYERS_POOL}"
fi
/opt/legacy-scraper-venv/bin/python \
  dags/scripts/run_sofascore_scope_cycle.py \
  --snapshot "${SOFASCORE_CAMPAIGN_SNAPSHOT}" \
  --tournament-id "${SOFASCORE_TOURNAMENT_ID}" \
  --source-season-id "${SOFASCORE_SOURCE_SEASON_ID}" \
  --expected-snapshot-id "${SOFASCORE_EXPECTED_SNAPSHOT_ID}" \
  --expected-campaign-id "${SOFASCORE_EXPECTED_CAMPAIGN_ID}" \
  --phase players \
  --output-dir "${SOFASCORE_SCOPE_OUTPUT_DIR}" \
  --output "${SOFASCORE_SCOPE_RESULT_PATH}" \
  --workload-artifact "${SOFASCORE_WORKLOAD_ARTIFACT}" \
  --run-id "${SOFASCORE_SCOPE_RUN_ID}"
"""


with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Player profiles of every closed adult-men SofaScore scope",
    schedule=PLAYERS_SCHEDULE,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=PLAYERS_MAX_ACTIVE_TASKS,
    is_paused_upon_creation=True,
    dagrun_timeout=PLAYERS_DAGRUN_TIMEOUT,
    # No native rendering: ``env`` is a template field, and a native render
    # turns the numeric strings back into ints, which Popen refuses to encode.
    tags=["sofascore", "players", "all-men"],
) as dag:
    plan = PythonOperator(
        task_id="plan_players_batch",
        python_callable=_plan_players_batch,
        retries=0,
    )
    run = BashOperator.partial(
        task_id="run_players_scope",
        bash_command=RUN_SCOPE_COMMAND,
        append_env=True,
        pool=PLAYERS_POOL,
        # Below the current-season lanes: profiles of closed seasons wait.
        priority_weight=1,
        do_xcom_push=False,
        max_active_tis_per_dag=PLAYERS_MAX_ACTIVE_TASKS,
        # One retry keeps the same run_id: the gateway reuses the signed plan
        # and finished allocations replay from raw for free.
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=PLAYERS_WORKER_TIMEOUT,
    ).expand(env=plan.output)
    validate = PythonOperator.partial(
        task_id="validate_players_scope",
        python_callable=_validate_players_scope,
        # A batch is a batch of independent scopes (lesson of the history
        # lane): with the default ``all_success`` one failed ``run[i]`` marks
        # EVERY validation upstream_failed, and finalize then books two paid,
        # healthy scopes as failures.  ``all_done`` lets each validation reach
        # its own check and decide on its own result.
        trigger_rule="all_done",
        retries=0,
    ).expand(op_kwargs=plan.output)
    finalize = PythonOperator(
        task_id="finalize_players_run",
        python_callable=_finalize_players_run,
        trigger_rule="all_done",
        retries=0,
    )
    propagate = PythonOperator(
        task_id="propagate_players_status",
        python_callable=_propagate_status,
        trigger_rule="all_done",
        retries=0,
    )

    plan >> run >> validate
    [plan, validate] >> finalize >> propagate


__all__ = ["DAG_ID", "dag"]
