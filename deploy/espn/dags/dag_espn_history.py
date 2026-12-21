"""ESPN history lane: past seasons on what the live lane leaves, every hour (#1509).

Lives in ``deploy/espn/dags/`` next to ``dag_espn_current`` (the espn-live DAG
folder, #1507), never in ``dags/``.  Paused on creation; the owner unpauses it.

prepare -> run_history (up to 3 min deep first, then history within the same 42 min).
The logic is ``scrapers.espn.history``: one run walks the queue
``iceberg.ops.espn_history_queue_v1`` until it is empty, the time budget
(42 min from the DAG run start) ends, the live lane has a debt, the gate closes
the ``history`` lane or the stop file appears; each of those is a clean end.
Never ahead of the live lane: its own pool ``espn_history`` (1 slot),
``priority_weight=1`` with ``weight_rule="absolute"`` and the ``history``
lane of the gate (only what the live share leaves, frozen first).

Stop file: ``$AIRFLOW_HOME/state/espn/history.off`` (the ``espn_live_state``
volume) — while it exists a run does nothing; it is also checked between
matches.  The scope is ``configs/espn/history_scope.json``.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

DAG_ID = "dag_espn_history"
SCHEDULE = "7 * * * *"
# Pool of the history lane; created by the espn-live delivery from pools.json.
HISTORY_POOL = "espn_history"
RUN_TASK_ID = "run_history"
# The whole DAG run ends within DAGRUN_TIMEOUT (48 min) of its :07 start: >= 12 min
# (>= 2 ticks of the */5 delivery cron) before the next hourly run at :07, else
# busy_reason starves the espn-live delivery.  The 42-min budget counts from the
# DAG run start (prepare and queueing included) and leaves room for the trailing
# write after it; the timeouts are the backstop.
BUDGET = timedelta(minutes=42)
DEEP_BUDGET = timedelta(minutes=3)
TASK_TIMEOUT = timedelta(minutes=47)
DAGRUN_TIMEOUT = timedelta(minutes=48)

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 0,
}


def _trino():
    # Zero-Trino PyIceberg store (#2730): commits directly via Lakekeeper REST + S3.
    from scrapers.espn.trino_manager import EspnIcebergWriter

    return EspnIcebergWriter()


def _client():
    from scrapers.espn.gate import TransportGate
    from scrapers.espn.transport import EspnHttpClient

    # The history lane of the one VM gate: the rest of the live share.
    return EspnHttpClient(gate=TransportGate(lane="history"))


def _close_resource(resource: Any) -> None:
    if resource is None:
        return
    closer = getattr(resource, "close", None)
    if callable(closer):
        active_exc = sys.exc_info()[0] is not None
        try:
            closer()
        except Exception:
            if not active_exc:
                raise
            logger.debug("ESPN history resource close failed", exc_info=True)


def prepare(**_: Any) -> None:
    from scrapers.espn.trino_manager import EspnIcebergWriter
    from scrapers.espn.bronze_schema import ensure_bronze_tables
    from scrapers.espn.deep_store import ensure_depth_table
    from scrapers.espn.history import ensure_queue_table
    from scrapers.espn.journal import ensure_journal_table

    writer = EspnIcebergWriter()
    trino = None
    try:
        ensure_bronze_tables(writer)
        trino = _trino()
        connection = trino.connection
        ensure_journal_table(connection)
        ensure_queue_table(connection)
        ensure_depth_table(connection)
    finally:
        try:
            _close_resource(trino)
        finally:
            _close_resource(writer)


def _run_start(context: dict[str, Any]) -> datetime:
    # The budget is for the whole DAG run, not for this task.
    start = getattr(context.get("dag_run"), "start_date", None)
    if start is None:
        return datetime.now(timezone.utc)
    if start.tzinfo is None:
        return start.replace(tzinfo=timezone.utc)
    return start.astimezone(timezone.utc)


def run_history(**context: Any) -> dict[str, Any]:
    from scrapers.espn import history, ready_replace
    from scrapers.espn.denominator import load_denominator

    stop_file = history.default_stop_file()
    if history.history_stopped(stop_file):
        logger.info("ESPN history: stop file %s present, nothing to do", stop_file)
        return {"reason": history.STOPPED}
    trino = _trino()
    client = None
    try:
        run_deadline = _run_start(context) + BUDGET
        try:
            deep_report = _run_deep(trino, context)
        except Exception as exc:
            logger.exception("ESPN deep stage failed; history continues within its original deadline")
            deep_report = {"reason": "error", "error_type": type(exc).__name__}
        client = _client()
        run = history.run_history(
            client=client,
            trino=trino,
            conn=trino.connection,
            denominator=load_denominator(),
            scope=history.load_scope(),
            run_id=str(context.get("run_id") or "manual"),
            deadline=run_deadline,
            stop_file=stop_file,
            task_id=RUN_TASK_ID,
            child_trino_factory=_trino,
            replace_frame=ready_replace.replace_ready_frame,
        )
        run_dict = run.as_dict()
        if run_dict.get("reason") == history.IDLE and datetime.now(timezone.utc) < run_deadline:
            try:
                deep_report = _run_deep(trino, context, deadline=run_deadline)
            except Exception as exc:
                logger.exception("ESPN idle-fallback deep stage failed")
                deep_report = {"reason": "error", "error_type": type(exc).__name__}
    finally:
        try:
            _close_resource(client)
        finally:
            _close_resource(trino)
    logger.info("ESPN history: %s", run_dict)
    return {**run_dict, "deep": deep_report}


def _run_deep(trino, context, *, deadline: datetime | None = None):
    """At most 3 of the shared 42 minutes at run start (or remaining time when history is idle).

    Keeping this inside the existing task also keeps delivery's active-DAG
    guard and the background pool effective. No additional DAG or workers.
    """
    from scrapers.espn import ready_replace
    from scrapers.espn.deep import run_deep
    from scrapers.espn.denominator import load_denominator
    from scrapers.espn.gate import TransportGate
    from scrapers.espn.history import default_stop_file
    from scrapers.espn.transport import EspnHttpClient

    deadline = deadline if deadline is not None else _run_start(context) + DEEP_BUDGET
    if datetime.now(timezone.utc) >= deadline:
        return {"reason": "deadline"}
    client = EspnHttpClient(gate=TransportGate(lane="history", purpose="deep"))
    try:
        return run_deep(client=client, trino=trino, conn=trino.connection,
                        denominator=load_denominator(), run_id=str(context.get("run_id") or "manual"),
                        deadline=deadline, stop_file=default_stop_file(),
                        replace_frame=ready_replace.replace_ready_frame)
    finally:
        client.close()


with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="ESPN history: past seasons on the rest of the live share",
    schedule=SCHEDULE,
    start_date=datetime(2026, 9, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    dagrun_timeout=DAGRUN_TIMEOUT,
    tags=["espn", "bronze", "scraping", "history"],
    doc_md=__doc__,
) as dag:
    prepare_task = PythonOperator(
        task_id="prepare",
        python_callable=prepare,
        retries=1,
        execution_timeout=timedelta(minutes=5),
    )
    run_task = PythonOperator(
        task_id=RUN_TASK_ID,
        python_callable=run_history,
        pool=HISTORY_POOL,
        priority_weight=1,
        weight_rule="absolute",
        retries=0,
        execution_timeout=TASK_TIMEOUT,
    )

    prepare_task >> run_task
