"""Source-native WhoScored daily ingestion DAG.

Runs twice a day (10:00 and 22:00, #1474).  One isolated runner refreshes the
persisted men's-competition catalog once a week (Monday gate inside the runner,
a short-circuit otherwise) and then ingests the explicit daily denominator
(``scrapers/whoscored/catalog.py`` denominator: class-A tournaments plus probe scopes):
schedule and matches (events, lineups, match stats) in ``ingest_matches``,
the weekly stage-statistics feeds in a separate ``ingest_stages`` task whose
failure never fails the matches.  Traffic egresses through the residential
proxy pool: WhoScored blocks the datacentre host IP at Cloudflare, so the
transport reads ``WHOSCORED_PROXY_FILE`` and routes the direct curl/FlareSolverr
requests through one sticky pool member (see ``WhoScoredTransport``).

Data lands on the VM only: Bronze Iceberg (``iceberg.bronze.whoscored_*`` via
Trino) plus raw blobs in SeaweedFS (``WHOSCORED_RAW_STORE_URI``).  There is no
paid gateway, approval, pointer or off-host backup on this path.

History is a separate manual DAG (``dag_backfill_whoscored``); this DAG only
keeps the current window fresh.
"""

import json
import logging
import os
import shlex
import subprocess
import sys
from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from utils.config import DAG_TAGS
from utils.default_args import SCRAPER_ARGS

logger = logging.getLogger(__name__)

DAG_ID = "dag_ingest_whoscored"
RUNNER = "dags/scripts/run_whoscored_scraper.py"
DISCOVERY_PATH = "/tmp/whoscored_discovery_{{ ts_nodash }}.json"
RESULT_PATH = "/tmp/whoscored_result_{{ ts_nodash }}.json"
STAGES_RESULT_PATH = "/tmp/whoscored_stages_result_{{ ts_nodash }}.json"
PROFILES_RESULT_PATH = "/tmp/whoscored_profiles_result_{{ ts_nodash }}.json"
WEEKLY_PROFILES_LIMIT = 1500
# Two runs a day (#1474).  Set here, not in dags/utils/config.py (locked).
SCHEDULE = "0 10,22 * * *"
# Tree the Bash tasks run from; the isolated WhoScored stack mounts it outside
# /opt/airflow and sets WHOSCORED_RUNTIME_ROOT.
RUNTIME_ROOT = os.environ.get("WHOSCORED_RUNTIME_ROOT", "/opt/airflow")

# The scraper subprocess reads the residential pool from WHOSCORED_PROXY_FILE
# (host:port:user:pass, one sticky member per task).  No default: an unset pool
# fails discover instead of egressing from the host IP.
_TASK_ENV = {
    "PYTHONPATH": f"{RUNTIME_ROOT}:{RUNTIME_ROOT}/dags",
    "PATH": "/usr/local/bin:/usr/bin:/bin:/home/airflow/.local/bin",
    "HOME": "/home/airflow",
    "WHOSCORED_PROXY_FILE": os.environ.get("WHOSCORED_PROXY_FILE", ""),
}


def _preview_first_scopes(previous: Any, run_id: str) -> str:
    """Give previews the next turn in scopes where match collection stopped."""
    if isinstance(previous, str):
        try:
            previous = json.loads(previous)
        except ValueError:
            return ""
    if not isinstance(previous, dict) or previous.get("command") != "daily":
        return ""
    airflow = previous.get("airflow")
    errors = previous.get("error_details")
    if not isinstance(airflow, dict) or not isinstance(errors, list):
        return ""
    if not airflow.get("dag_run_id") or airflow["dag_run_id"] == run_id:
        return ""
    scopes = {
        error["scope"]
        for error in errors
        if isinstance(error, dict) and error.get("entity") == "matches"
        and isinstance(error.get("scope"), str) and error["scope"].isprintable()
    }
    return "\n".join(sorted(scopes))


def _load_report(path: str) -> dict[str, Any]:
    try:
        with Path(path).open("r", encoding="utf-8") as handle:
            report = json.load(handle)
    except (OSError, ValueError) as exc:
        raise AirflowException(
            f"WhoScored runner report {path} is unavailable — the runner died "
            f"before writing it: {exc}"
        ) from exc
    if not isinstance(report, dict) or report.get("schema_version") != 3:
        raise AirflowException(f"WhoScored report {path} is not report schema v3")
    return report


# Honest colour (#1476).  Red means someone must act:
#   (a) a denominator scope (class-A tournaments; probe scopes excluded) is not
#       ``success`` - failed, retryable, still running or never started;
#   (b) outside the denominator (probe scopes) more than 5 % did not succeed;
#   (c) the run had no successful network answer or the pool was dead
#       (report status ``source_unavailable``);
#   (d) the reference SQL finds a denominator game past its deadline
#       (kickoff + 26 h) without a success and without a proven "not at the
#       source";
#   (e) the schedule of an active denominator scope is older than 48 h, or
#       a denominator scope (active or finished) has no schedule at all; a
#       finished season is not re-read daily, so its age is not a signal.
# The message lists every rule that fired and its scopes.
WHOSCORED_DAILY_MAX_FAILED_SCOPE_SHARE = 0.05
_LISTED = 10


_ACTIVE_DQ_HOLDER: ContextVar[dict[str, Any] | None] = ContextVar(
    "_whoscored_active_dq_holder", default=None
)


def _trino_query(sql: str) -> list[tuple[Any, ...]]:
    holder = _ACTIVE_DQ_HOLDER.get()
    if holder is not None:
        manager = holder.get("manager")
        if manager is None:
            from scrapers.whoscored.trino import (
                WhoScoredTrinoManager,
                shared_dq_budget,
            )

            manager = WhoScoredTrinoManager(budget=shared_dq_budget())
            manager.__enter__()
            holder["manager"] = manager
        return [tuple(row) for row in manager.execute_query(sql)]
    from scrapers.whoscored.trino import WhoScoredTrinoManager, shared_dq_budget

    with WhoScoredTrinoManager(budget=shared_dq_budget()) as trino:
        return [tuple(row) for row in trino.execute_query(sql)]


_DEFAULT_TRINO_QUERY = _trino_query


@contextmanager
def _dq_trino_session():
    if _trino_query is not _DEFAULT_TRINO_QUERY:
        yield
        return
    holder: dict[str, Any] = {"manager": None}
    token = _ACTIVE_DQ_HOLDER.set(holder)
    try:
        yield
    finally:
        _ACTIVE_DQ_HOLDER.reset(token)
        manager = holder.get("manager")
        if manager is not None:
            manager.__exit__(None, None, None)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _listed(items: list[str]) -> str:
    shown = ", ".join(items[:_LISTED])
    extra = len(items) - _LISTED
    return f"{shown} (+{extra} more)" if extra > 0 else shown


def _schedule_rule_text(older: list[str], absent: list[str], max_age: int) -> str:
    parts = []
    if older:
        parts.append(
            f"{len(older)} active denominator schedule(s) older than "
            f"{max_age} h: {_listed(older)}"
        )
    if absent:
        parts.append(
            f"{len(absent)} denominator schedule(s) absent: {_listed(absent)}"
        )
    return "; ".join(parts)


def validate_data(**context: Any) -> None:
    """Red when a rule (a)-(e) above fires; the message names the rules."""
    from dags.scripts.whoscored_criterion import (
        SCHEDULE_MAX_AGE_HOURS,
        DEADLINE_HOURS,
        denominator_partitions,
        inactive_partitions,
        render_overdue_sql,
        stale_schedule_partitions,
    )
    from scrapers.whoscored.catalog import PROBE_SCOPE_SPECS

    result_path = context["templates_dict"]["result_path"]
    report = _load_report(result_path)
    now = _utc_now()
    status = report.get("status")
    scopes = report.get("scopes") or []
    probes = set(PROBE_SCOPE_SPECS)
    denominator = [s for s in scopes if str(s.get("scope") or "") not in probes]
    outside = [s for s in scopes if str(s.get("scope") or "") in probes]
    fired: list[str] = []

    not_success = [
        f"{s.get('scope')}:{s.get('status')}"
        for s in denominator
        if s.get("status") != "success"
    ]
    if not denominator:
        fired.append("(a) the run planned no denominator scope")
    elif not_success:
        fired.append(
            f"(a) {len(not_success)}/{len(denominator)} denominator scope(s) "
            f"not success: {_listed(not_success)}"
        )
    outside_failed = [
        f"{s.get('scope')}:{s.get('status')}"
        for s in outside
        if s.get("status") != "success"
    ]
    if outside and (
        len(outside_failed) / len(outside) > WHOSCORED_DAILY_MAX_FAILED_SCOPE_SHARE
    ):
        fired.append(
            f"(b) {len(outside_failed)}/{len(outside)} probe scope(s) failed "
            f"(> {WHOSCORED_DAILY_MAX_FAILED_SCOPE_SHARE:.0%}): "
            f"{_listed(outside_failed)}"
        )
    traffic = report.get("traffic")
    route_successes = (
        traffic.get("route_successes") if isinstance(traffic, Mapping) else None
    )
    successes = 0
    if isinstance(route_successes, Mapping):
        for value in route_successes.values():
            if isinstance(value, bool):
                continue
            try:
                successes += int(value)
            except (TypeError, ValueError):
                continue
    if status == "source_unavailable":
        raw_detail = report.get("source_unavailable")
        detail = raw_detail if isinstance(raw_detail, Mapping) else {}
        fired.append(
            "(c) source unavailable (dead residential pool) at "
            f"{detail.get('scope') or 'start'}: {detail.get('message')}"
        )
    elif successes == 0:
        fired.append("(c) zero successful network answers in the run")

    partitions = denominator_partitions(report)
    with _dq_trino_session():
        try:
            overdue_sql = render_overdue_sql(now)
            if report.get("match_lane") == "current":
                cutoff = (now - timedelta(days=7) + timedelta(hours=DEADLINE_HOURS)).strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                overdue_sql = (f"SELECT * FROM ({overdue_sql}) current_overdue "
                               f"WHERE deadline >= TIMESTAMP '{cutoff}'")
            overdue = _trino_query(overdue_sql)
        except Exception as exc:
            fired.append(f"(d) overdue query failed: {type(exc).__name__}: {exc}")
        else:
            if overdue:
                games = [f"{row[0]}={row[1]}#{row[2]}" for row in overdue]
                fired.append(
                    f"(d) {len(overdue)} denominator game(s) past the 24 h deadline "
                    f"without a success: {_listed(games)}"
                )
        if partitions:
            try:
                older, absent = stale_schedule_partitions(
                    _trino_query, partitions, now, inactive_partitions(report)
                )
            except Exception as exc:
                fired.append(f"(e) schedule freshness query failed: {type(exc).__name__}: {exc}")
            else:
                if older or absent:
                    fired.append(
                        "(e) " + _schedule_rule_text(older, absent, SCHEDULE_MAX_AGE_HOURS)
                    )

    logger.info(
        "WhoScored daily: status=%s scopes=%d denominator=%d probes=%d "
        "rows=%s route_successes=%d rules_fired=%d",
        status,
        len(scopes),
        len(denominator),
        len(outside),
        report.get("rows"),
        successes,
        len(fired),
    )
    if fired:
        raise AirflowException("WhoScored daily is red: " + " | ".join(fired))


def validate_bronze_freshness(**context: Any) -> None:
    """ERROR freshness over the denominator partitions (league, season).

    Schedule: every active denominator partition refreshed within 48 h, a
    finished one (catalog ``is_active`` False) has schedule rows.  Matches and
    events: the newest write over the denominator partitions within 48 h.
    Stage xG: WARNING when an active partition has no successful weekly
    ``stages`` commit within 8 days.  Telegram summary, then red on any ERROR.
    """
    from dags.scripts.whoscored_criterion import (
        CONTENT_MAX_AGE_HOURS,
        CONTENT_TABLES,
        SCHEDULE_MAX_AGE_HOURS,
        STAGE_XG_MAX_AGE_HOURS,
        content_age_hours,
        denominator_partitions,
        inactive_partitions,
        stale_schedule_partitions,
        stale_stage_xg_partitions,
    )
    from utils.alerts import telegram_dq_summary
    from utils.data_quality import CheckResult, RunReport

    dq = RunReport()
    now = _utc_now()

    def _add(
        name: str,
        passed: bool,
        details: str = "",
        error: str = "",
        severity: str = "ERROR",
    ) -> None:
        dq.results.append(
            CheckResult(
                name=name,
                kind="freshness",
                severity=severity,
                passed=passed,
                details=details,
                error=error or None,
            )
        )

    try:
        report = _load_report(context["templates_dict"]["result_path"])
        partitions = denominator_partitions(report)
        if not partitions:
            raise AirflowException("the run report has no denominator scope")
    except AirflowException as exc:
        _add("freshness[denominator]", False, error=str(exc))
    else:
        with _dq_trino_session():
            name = f"freshness[whoscored_schedule per partition, max {SCHEDULE_MAX_AGE_HOURS}h]"
            try:
                older, absent = stale_schedule_partitions(
                    _trino_query, partitions, now, inactive_partitions(report)
                )
            except Exception as exc:
                _add(name, False, error=f"{type(exc).__name__}: {exc}")
            else:
                stale = len(older) + len(absent)
                _add(
                    name,
                    not stale,
                    details=(
                        f"{stale}/{len(partitions)} stale: "
                        + _schedule_rule_text(older, absent, SCHEDULE_MAX_AGE_HOURS)
                        if stale
                        else f"{len(partitions)} partitions fresh"
                    ),
                )
            for table in CONTENT_TABLES:
                name = f"freshness[{table} over denominator, max {CONTENT_MAX_AGE_HOURS}h]"
                try:
                    age = content_age_hours(_trino_query, table, partitions, now)
                except Exception as exc:
                    _add(name, False, error=f"{type(exc).__name__}: {exc}")
                    continue
                _add(
                    name,
                    age is not None and age <= CONTENT_MAX_AGE_HOURS,
                    details=f"age={'never' if age is None else f'{age:.0f}h'}",
                )
            # Weekly stage xG (WARNING only: a stale feed is shown, never red).
            name = (
                "freshness[whoscored stage xG per active partition, "
                f"max {STAGE_XG_MAX_AGE_HOURS // 24}d]"
            )
            try:
                older, absent, checked = stale_stage_xg_partitions(
                    _trino_query, partitions, now, inactive_partitions(report)
                )
            except Exception as exc:
                _add(name, False, error=f"{type(exc).__name__}: {exc}", severity="WARNING")
            else:
                parts = []
                if older:
                    parts.append(f"{len(older)} older: {_listed(older)}")
                if absent:
                    parts.append(f"{len(absent)} without stage xG: {_listed(absent)}")
                _add(
                    name,
                    not parts,
                    details=(
                        f"{len(older) + len(absent)}/{checked} stale: " + "; ".join(parts)
                        if parts
                        else f"{checked} active partitions fresh"
                    ),
                    severity="WARNING",
                )
    logger.info("validate_bronze_freshness: %s", dq.summary())
    telegram_dq_summary(dq, header="WhoScored Bronze freshness")
    if dq.errors:
        raise AirflowException(
            "WhoScored Bronze freshness: "
            + "; ".join(f"{r.name}: {r.details or r.error}" for r in dq.errors)
        )


def ingest_weekly_profiles(**context: Any) -> dict[str, Any]:
    """Run the weekly player profile batch via argv subprocess (no shell)."""
    result_path = Path(
        context["templates_dict"]["result_path"]
        if context.get("templates_dict")
        else f"/tmp/whoscored_profiles_result_{context.get('ts_nodash') or 'manual'}.json"
    )
    result_path.unlink(missing_ok=True)
    data_interval_end = context["data_interval_end"]
    weekly_gate = (
        data_interval_end.isoformat()
        if hasattr(data_interval_end, "isoformat")
        else str(data_interval_end)
    )
    cmd = [
        sys.executable,
        os.path.join(RUNTIME_ROOT, RUNNER),
        "daily",
        "--daily-part",
        "profiles",
        "--profiles-limit",
        str(WEEKLY_PROFILES_LIMIT),
        "--weekly-gate",
        weekly_gate,
        "--transport-policy",
        "direct_only",
        "--output",
        str(result_path),
    ]
    proc = subprocess.run(
        cmd,
        cwd=RUNTIME_ROOT,
        env={**os.environ, **_TASK_ENV},
        check=False,
    )
    if proc.returncode != 0:
        raise AirflowException(
            f"WhoScored weekly profiles exited {proc.returncode}"
        )
    if result_path.is_file() and result_path.stat().st_size > 0:
        try:
            return json.loads(result_path.read_text(encoding="utf-8"))
        except ValueError:
            pass
    return {"status": "success"}


# Current collection shares the single ingest pool slot with history (#1481):
# when the slot frees, the scheduler hands it to these tasks first.
CURRENT_FIRST = {"priority_weight": 100, "weight_rule": "absolute"}

with DAG(
    dag_id=DAG_ID,
    default_args=SCRAPER_ARGS,
    schedule=SCHEDULE,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    user_defined_macros={"whoscored_preview_first_scopes": _preview_first_scopes},
    tags=DAG_TAGS.get("whoscored"),
) as dag:
    discover_catalog = BashOperator(
        task_id="discover_catalog",
        **CURRENT_FIRST,
        bash_command=(
            "cd {root} && rm -f {discovery} && "
            "python {runner} discover "
            "--as-of-date {{{{ ds }}}} "
            "--weekly-gate {{{{ data_interval_end.isoformat() }}}} "
            "--transport-policy direct_only "
            "--output {discovery}"
        ).format(
            root=shlex.quote(RUNTIME_ROOT),
            runner=shlex.quote(RUNNER),
            discovery=DISCOVERY_PATH,
        ),
        env=_TASK_ENV,
        append_env=True,
        # SCRAPER_ARGS gives 2h; the weekly Monday full catalog on a cold
        # Trino/SeaweedFS cache needs more headroom.
        execution_timeout=timedelta(hours=4),
    )

    ingest_matches = BashOperator(
        task_id="ingest_matches",
        **CURRENT_FIRST,
        # The runner exits non-zero whenever ANY scope failed or the pool was
        # dead (exit 3, #1476). A written report means the run completed and
        # validate_data downstream is the judge; the task itself only fails
        # when the runner died without a report.
        bash_command=(
            "cd {root} && rm -f {result} && "
            "python {runner} daily "
            "--skip-profiles "
            "--split-lanes {{{{ 'true' if (var.value.get('whoscored_history_enabled', 'false') | lower) == 'true' else 'false' }}}} "
            "--transport-policy direct_only "
            "--output {result} "
            "|| [ -s {result} ]"
        ).format(
            root=shlex.quote(RUNTIME_ROOT),
            runner=shlex.quote(RUNNER),
            result=RESULT_PATH,
        ),
        env={
            **_TASK_ENV,
            "WHOSCORED_PREVIEW_FIRST_SCOPES": (
                "{{ whoscored_preview_first_scopes("
                "ti.xcom_pull(task_ids='ingest_matches', include_prior_dates=True), run_id) }}"
            ),
        },
        append_env=True,
        # SCRAPER_ARGS gives 2h; one daily over the denominator needs more.
        execution_timeout=timedelta(hours=8),
    )

    ingest_stages = BashOperator(
        task_id="ingest_stages",
        **CURRENT_FIRST,
        # Stage-statistics feeds, once a week: the runner gates on the run
        # slot (data_interval_end = 10:00 Monday), not on the start time.
        # all_done: runs after ingest_matches whatever its state.  The task
        # has no report gate, so any failed stage scope turns it red; that
        # red never reaches ingest_matches or validate_data.
        bash_command=(
            "cd {root} && rm -f {result} && "
            "python {runner} daily "
            "--daily-part stages "
            "--skip-profiles "
            "--weekly-gate {{{{ data_interval_end.isoformat() }}}} "
            "--transport-policy direct_only "
            "--output {result}"
        ).format(
            root=shlex.quote(RUNTIME_ROOT),
            runner=shlex.quote(RUNNER),
            result=STAGES_RESULT_PATH,
        ),
        env=_TASK_ENV,
        append_env=True,
        execution_timeout=timedelta(hours=8),
        trigger_rule="all_done",
    )

    validate = PythonOperator(
        task_id="validate_data",
        **CURRENT_FIRST,
        python_callable=validate_data,
        templates_dict={"result_path": RESULT_PATH},
    )

    bronze_freshness = PythonOperator(
        task_id="validate_bronze_freshness",
        **CURRENT_FIRST,
        python_callable=validate_bronze_freshness,
        templates_dict={"result_path": RESULT_PATH},
        trigger_rule="all_done",
    )

    ingest_profiles = PythonOperator(
        task_id="ingest_profiles",
        **CURRENT_FIRST,
        python_callable=ingest_weekly_profiles,
        templates_dict={"result_path": PROFILES_RESULT_PATH},
        execution_timeout=timedelta(hours=8),
        trigger_rule="all_done",
    )

    # bronze_freshness stays useful on a red run (all_done), but it must not
    # be the sole leaf that colours the run green while validate_data is
    # upstream_failed (#1053) — the gate is a leaf of its own now.
    discover_catalog >> ingest_matches >> validate
    ingest_matches >> bronze_freshness
    ingest_matches >> ingest_stages >> ingest_profiles
