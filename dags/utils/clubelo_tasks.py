"""
Task callables of the ClubElo ingestion DAG (``dag_ingest_clubelo``).

They live here rather than in the DAG module — importable for unit tests
without parsing the DAG, and without a cross-DAG import (#488). Kept free of
scraper imports: this module runs in the scheduler's Python, the collection in
``/opt/legacy-scraper-venv``.
"""

from datetime import date, datetime, timezone
from typing import Any, Dict

from airflow.exceptions import AirflowException

# Same numbers as scrapers/clubelo/daily.py (EXPECTED_CLUBS, MIN_COMPLETENESS):
# eloData clubs of /Ranking on 2026-09-22 and the completeness floor (0.85
# accommodates year-end inactive-club pruning such as 2026-12-27: 1581 clubs).
EXPECTED_CLUBS = 1741
MIN_COMPLETENESS = 0.85


def gate_history(**context) -> bool:
    """ShortCircuit hook of the club-page history branch (#1462).

    TRUE only when a manual "Trigger DAG w/ config" sets ``run_history=True``.
    No calendar, no external-trigger rule: ``dag_master_pipeline`` triggers
    without conf, so the default ``False`` keeps the branch off (R-02, R-61).
    """
    params = context.get('params') or {}
    return params.get('run_history') is True


def gate_daily(**context) -> bool:
    """ShortCircuit hook in front of the daily current-ratings task (#1462).

    A manual history run (``run_history=True``) skips the daily chain. Every
    other run (scheduled, ``dag_master_pipeline`` trigger) keeps it.
    """
    params = context.get('params') or {}
    return params.get('run_history') is not True


def gate_watch(**context) -> bool:
    """Scheduled Monday 00:30 UTC (interval end), or explicit manual watch.

    Cron logical_date is the *previous* slot, so using its weekday would
    select the wrong run. master_pipeline triggers without run_watch stay off.
    """
    params = context.get('params') or {}
    if params.get('run_history') is True:
        return False
    run_type = getattr(context.get('dag_run'), 'run_type', None)
    run_type = getattr(run_type, 'value', run_type)
    if run_type == 'manual':
        return params.get('run_watch') is True
    if run_type != 'scheduled':
        return False
    slot = context.get('data_interval_end')
    if slot is None or slot.tzinfo is None:
        return False
    slot = slot.astimezone(timezone.utc)
    return slot.weekday() == 0 and (slot.hour, slot.minute) == (0, 30)


def finish_watch(results_path: str, **context) -> Dict[str, Any]:
    """Soft report leaf for the optional branch, even on Bash failure/timeout.

    validate_data remains a separate leaf: this task cannot hide daily failure.
    """
    import json
    import logging

    logger = logging.getLogger(__name__)
    try:
        task = context['dag_run'].get_task_instance('check_watch')
        if task.state == 'skipped':
            return {'status': 'skipped'}
        if task.state != 'success':
            result = {'status': 'error', 'errors': [f'check_watch state: {task.state}']}
        else:
            with open(results_path, encoding='utf-8') as stream:
                result = json.load(stream)
            if not isinstance(result, dict) or result.get('status') not in ('success', 'error'):
                raise ValueError('invalid watch report')
        logger.log(logging.WARNING if result['status'] == 'error' else logging.INFO,
                   'ClubElo watch result: %s', result)
        return result
    except Exception as exc:
        logger.warning('ClubElo watch report unavailable: %s', exc)
        return {'status': 'error', 'errors': [f'{type(exc).__name__}: {exc}']}


def validate_data(results_path: str, **context) -> Dict[str, Any]:
    """Check the result JSON of THIS run's ``scrape_daily`` (#1463).

    ``results_path`` carries the run_id, so another run's file is never read;
    ``fetched_at`` must not be older than this DAG run's start, so a stale
    file left from an earlier try is rejected too. Any violation fails the task
    (no warning-only thresholds).
    """
    import json
    import logging

    logger = logging.getLogger(__name__)

    try:
        with open(results_path, 'r', encoding='utf-8') as f:
            result = json.load(f)
    except FileNotFoundError:
        raise AirflowException(f"Results file not found: {results_path}")
    except (json.JSONDecodeError, UnicodeDecodeError, OSError) as e:
        raise AirflowException(f"Invalid JSON in {results_path}: {e}")

    if not isinstance(result, dict):
        raise AirflowException(
            f"Expected JSON object in {results_path}, got {type(result).__name__}"
        )

    problems = []
    for key in ('check', 'error', 'blocked'):
        if result.get(key):
            problems.append(f"{key}: {result[key]}")
    if not result.get('written'):
        problems.append("snapshot not written")
    raw_rating_date = result.get('rating_date')
    if not isinstance(raw_rating_date, str):
        problems.append(f"rating_date is not a date: {raw_rating_date!r}")
    else:
        try:
            date.fromisoformat(raw_rating_date)
        except ValueError:
            problems.append(f"rating_date is not a date: {raw_rating_date!r}")
    raw_fetched_at = result.get('fetched_at')
    if not isinstance(raw_fetched_at, str):
        fetched_at = None
        problems.append(f"fetched_at is not a timestamp: {raw_fetched_at!r}")
    else:
        try:
            fetched_at = datetime.fromisoformat(raw_fetched_at)
            if fetched_at.tzinfo is not None:
                fetched_at = fetched_at.astimezone(timezone.utc).replace(tzinfo=None)
        except (ValueError, OverflowError):
            fetched_at = None
            problems.append(f"fetched_at is not a timestamp: {raw_fetched_at!r}")
    dag_run = context.get('dag_run')
    started = getattr(dag_run, 'start_date', None)
    if fetched_at is not None:
        if not isinstance(started, datetime):
            problems.append("DAG run start is unknown: cannot prove the file is fresh")
        else:
            try:
                if started.tzinfo is not None:
                    started = started.astimezone(timezone.utc).replace(tzinfo=None)
            except OverflowError:
                problems.append("DAG run start is invalid: out-of-range timezone offset")
            else:
                if fetched_at < started:
                    problems.append(
                        f"stale result: fetched_at {fetched_at.isoformat()} is before "
                        f"this DAG run start {started.isoformat()}"
                    )
    raw_rows = result.get('rows')
    rows = raw_rows if raw_rows is not None else 0
    if type(rows) is not int or rows < MIN_COMPLETENESS * EXPECTED_CLUBS:
        problems.append(
            f"rows {rows!r} < {MIN_COMPLETENESS:.0%} of {EXPECTED_CLUBS} clubs"
        )

    summary = {k: result.get(k) for k in (
        'rating_date', 'rows', 'provisional', 'levels_matched_pct', 'results_rows',
        'wire_bytes', 'wire_bytes_daily', 'history_new_fetched', 'same_date')}
    logger.info(f"ClubElo daily result: {summary}")
    if problems:
        raise AirflowException(f"ClubElo daily validation failed: {problems}")
    return {'status': 'success', 'summary': summary}
