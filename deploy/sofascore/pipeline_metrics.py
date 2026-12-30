"""Read-only host adapters for #1361. No Airflow import or source requests."""
from __future__ import annotations

import fcntl
import json
import importlib.util
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

def _metric_module(name):
    # dags.utils.__init__ imports Airflow configuration. These two standalone
    # stdlib modules are designed for direct host loading instead.
    path = Path(__file__).resolve().parents[2] / "dags/utils" / (name + ".py")
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


pool_wait = _metric_module("sofascore_pool_wait")
red_share = _metric_module("sofascore_red_share")

LANES = {"history": red_share.HISTORY_DAG_ID, "refresh": red_share.REFRESH_DAG_ID}
POOLS = {"history": pool_wait.HISTORY_POOL, "refresh": pool_wait.REFRESH_POOL}
AUX_LANES = {
    "players": "dag_players_sofascore_all_mens",
    "heatmaps": "dag_heatmaps_sofascore_all_mens",
}
AUX_POOLS = {
    "players": "sofascore_players_pool",
    "heatmaps": "sofascore_players_pool",
}
_HEATMAPS_HOURS_UTC = (0, 3, 6, 8, 10, 12, 14, 16, 18, 22)
_DEPLOY_DONE_RE = re.compile(r"^\[(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)\]\s+DONE\b")
_DEPLOY_DONE_GRACE_SECONDS = 30 * 60


def psql(sql: str) -> str:
    result = subprocess.run(
        ["docker", "exec", "sofascore-airflow-metadb", "psql", "-XqAt", "-U", "airflow", "-d", "airflow",
         "-c", "BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; " + sql + "; COMMIT;"],
        capture_output=True, text=True, timeout=40, check=False,
    )
    if result.returncode:
        raise RuntimeError("read-only metabase query failed")
    return result.stdout.strip()


def latest_daily(path: Path, day: str):
    selected = None
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            if not line.strip():
                continue
            row = json.loads(line)
            if row["day"] == day:
                selected = row
    return selected


def report_metrics(runtime: Path, now: datetime, day: str, *, result_dir="results") -> dict:
    """Same matches_complete metric as the history report, once per run/scope.

    It measures closed matches in successful publications, NOT unique new
    game_ids across the whole campaign. Never use capture_status_rows (which
    includes incomplete records), or paid-ledger byte chunks as requests.
    End-of-phase timestamps are conservative upper bounds on actual activity.
    """
    d0 = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    d1 = d0 + timedelta(days=1)
    records = {}
    directory = runtime / result_dir
    if not directory.is_dir():
        raise ValueError("history results directory missing")
    for path in directory.glob("*.json"):
        observed = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
        if observed > now:
            continue
        payload = json.loads(path.read_text())
        # Reports from other lanes or unidentified legacy reports cannot
        # establish lane activity. run_id + scope_digest survive retries.
        if not payload.get("run_id") or not payload.get("scope_digest"):
            continue
        phase_path = path.with_suffix("") / "matches.json"
        matches = json.loads(phase_path.read_text()) if phase_path.exists() else {}
        traffic = matches.get("traffic", {})
        phases = payload.get("phases", [])
        if phases:
            counts = [phase.get("request_count") for phase in phases]
            requests = sum(counts) if all(isinstance(n, int) and not isinstance(n, bool) and n >= 0 for n in counts) else None
        else:
            requests = traffic.get("request_count")
        closed = matches.get("matches_complete") if payload.get("status") == "success" else 0
        for value in (closed, requests):
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ValueError("invalid report count")
        identity = (payload["run_id"], payload["scope_digest"])
        previous = records.get(identity)
        if previous is None or observed > previous[0]:
            records[identity] = (observed, closed, requests)
    result = {}
    rows = list(records.values())
    if rows and all(closed is not None for at, closed, _ in rows if d0 <= at < d1):
        result["daily_closed"] = sum(closed for at, closed, _ in rows if d0 <= at < d1)
    for index, field in ((1, "last_progress"), (2, "last_paid")):
        known = [at for row in rows if row[index] is not None for at in [row[0]]]
        times = [row[0] for row in rows if row[index] is not None and row[index] > 0]
        last = max(times) if times else None
        unknown_after = any(row[index] is None and (last is None or row[0] >= last) for row in rows)
        if known and not unknown_after:
            result[field] = last.isoformat() if last else None
    return result


def history_queue(runtime: Path) -> int:
    """Remaining legacy wave-1 queue, including parked work (not a ready plan)."""
    snapshot = json.loads((runtime / "snapshot.json").read_text())
    completed = set(json.loads((runtime / "state.json").read_text())["completed"])
    campaign = snapshot["campaign_id"]
    remaining = set()
    for tournament in snapshot["tournaments"]:
        if tournament.get("metadata_status") == "excluded":
            continue
        for season in tournament.get("seasons", []):
            if season.get("metadata_status") == "excluded" or not 0 <= int(season["start_year"]) <= 2025:
                continue
            key = f"{campaign}:{int(tournament['unique_tournament_id'])}:{int(season['source_season_id'])}"
            if key not in completed:
                remaining.add(key)
    return len(remaining)


def _detect_delivery_since(runtime: Path, now: datetime) -> str | None:
    """Detect active auto-delivery, active manual deploy.sh lock, or recent DONE."""
    marker = runtime.parent / "auto-deliver/sofascore-inflight"
    if marker.exists():
        return datetime.fromtimestamp(marker.stat().st_mtime, timezone.utc).isoformat()
    lock_path = runtime.parent / "deploy.lock"
    if lock_path.exists():
        try:
            with lock_path.open("rb") as handle:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    # deploy.lock is opened with `>>` and never written/unlinked,
                    # so its mtime reflects original file creation, not lock start.
                    return now.isoformat()
                else:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
    deploy_log = runtime / "deploy.log"
    if deploy_log.is_file():
        try:
            size = deploy_log.stat().st_size
            with deploy_log.open("rb") as handle:
                if size > 4096:
                    handle.seek(-4096, 2)
                tail = handle.read().decode("utf-8", errors="replace")
            for line in reversed(tail.splitlines()):
                match = _DEPLOY_DONE_RE.match(line.strip())
                if match:
                    done_ts = datetime.fromisoformat(
                        match.group(1).replace("Z", "+00:00")
                    )
                    if 0 <= (now - done_ts).total_seconds() <= _DEPLOY_DONE_GRACE_SECONDS:
                        return done_ts.isoformat()
                    break
        except (OSError, ValueError):
            pass
    return None


def players_queue(runtime: Path) -> int:
    history_done = set(json.loads((runtime / "state.json").read_text())["completed"])
    players_done = set(
        json.loads((runtime / "players-state.json").read_text())["completed"]
    )
    return len(history_done - players_done)


def heatmaps_checkpoint_ts(runtime: Path) -> str | None:
    payload = json.loads((runtime / "heatmaps-checkpoint.json").read_text())
    value = payload.get("updated_at")
    if isinstance(value, str) and value.strip():
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(
            timezone.utc
        ).isoformat()
    return None


def lane_sql(lane: str) -> str:
    all_lanes = {**LANES, **AUX_LANES}
    all_pools = {**POOLS, **AUX_POOLS}
    dag = all_lanes[lane]
    pool = all_pools[lane]
    closed_expr = (
        f"(SELECT is_paused FROM dag WHERE dag_id = '{dag}') OR "
        f"(SELECT slots = 0 FROM slot_pool WHERE pool = '{pool}')"
    )
    if lane == "heatmaps":
        task_filter = "t.task_id IN ('plan_heatmaps','prepare_heatmaps_run','collect_heatmaps','validate_heatmaps_run')"
    else:
        task_filter = (
            "(t.task_id LIKE 'run\\_%\\_scope' ESCAPE '\\' OR t.task_id IN "
            "('plan_historical_batch','plan_refresh_batch','plan_players_batch',"
            "'refresh_season_schedules','refill_refresh_window'))"
        )
    return (
        "SELECT json_build_object("
        "'closed', " + closed_expr + ", "
        "'demand_since', (SELECT min(coalesce(t.start_date, d.start_date, t.queued_dttm, d.execution_date)) "
        "FROM task_instance t JOIN dag_run d ON d.dag_id=t.dag_id AND d.run_id=t.run_id "
        "WHERE t.dag_id='" + dag + "' AND d.state IN ('running','queued') "
        "AND " + task_filter + " "
        "AND (t.state IS NULL OR t.state IN ('scheduled','queued','running','up_for_retry'))), "
        "'last_run_end', (SELECT max(end_date) FROM dag_run WHERE dag_id='" + dag + "'), "
        "'last_run_start', (SELECT max(start_date) FROM dag_run WHERE dag_id='" + dag + "'))"
    )


def collect(runtime: Path, coverage_daily: Path, now: datetime, query=psql) -> dict:
    """Collect independent evidence; failed adapters remain explicitly unknown."""
    day = (now.date() - timedelta(days=1)).isoformat()
    t0, t1 = day + "T00:00:00Z", now.date().isoformat() + "T00:00:00Z"
    result = {"observed_at": now.isoformat(), "day": day, "lanes": {},
              "evidence": [str(runtime), str(coverage_daily)], "collection_errors": []}

    def attempt(name, reader):
        try:
            return reader()
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.TimeoutExpired):
            result["collection_errors"].append(name)
            return None

    result["coverage"] = attempt("coverage", lambda: latest_daily(coverage_daily, day))
    result["red_share"] = attempt("red_share", lambda: red_share.parse_rows(
        query(red_share.red_share_sql(t0, t1, scope_reports=True))))
    slot_runs = attempt("history_slot_runs", lambda: set(
        query(red_share.history_slot_runs_sql(t0, t1)).splitlines()))
    if result["red_share"] is not None:
        if slot_runs is None:
            result["red_share"][red_share.HISTORY_DAG_ID] = (-1, -1)
        elif slot_runs:
            counts = attempt("history_slot_reports", lambda: red_share.history_scope_counts(
                runtime / "results", t0, t1, slot_runs))
            if counts is None:
                result["red_share"][red_share.HISTORY_DAG_ID] = (-1, -1)
            else:
                old = result["red_share"].get(red_share.HISTORY_DAG_ID, (0, 0))
                result["red_share"][red_share.HISTORY_DAG_ID] = tuple(a + b for a, b in zip(old, counts))

    wait = attempt("pool_wait", lambda: pool_wait.parse_rows(
        query(pool_wait.pool_wait_sql(t0, t1)), query(pool_wait.lane_overlap_sql(t0, t1))))
    result["pool_wait"] = wait._asdict() if wait else None
    queue = attempt("history_queue", lambda: history_queue(runtime))
    metrics = attempt("history_reports", lambda: report_metrics(runtime, now, day))
    refresh_metrics = attempt("refresh_reports", lambda: report_metrics(runtime, now, day, result_dir="refresh-results"))
    delivery_since = _detect_delivery_since(runtime, now)
    for lane in LANES:
        sample = attempt(lane + "_door", lambda: json.loads(query(lane_sql(lane))))
        if sample is None:
            continue
        if lane == "history":
            sample.update(metrics or {})
            # A nonempty queue is demand even if no DagRun is alive. Anchor to
            # the last completed run; the first observation is the fallback.
            sample["expected_work"] = queue > 0 if queue is not None else None
            if queue:
                sample["demand_since"] = sample["demand_since"] or sample["last_run_end"] or now.isoformat()
        else:
            # A paused scheduler creates no scope TIs. Detect a missed launch
            # against the actual refresh DAG's three scheduled UTC times.
            candidates = [now.replace(hour=h, minute=30, second=0, microsecond=0) for h in (0, 8, 15)]
            candidates += [at - timedelta(days=1) for at in candidates]
            due = max(at for at in candidates if at <= now - timedelta(minutes=15))
            last_start = datetime.fromisoformat(sample["last_run_start"]) if sample["last_run_start"] else None
            missed = last_start is None or last_start < due
            sample["expected_work"] = sample["demand_since"] is not None or missed
            if missed:
                sample["demand_since"] = sample["demand_since"] or due.isoformat()
            sample.update(refresh_metrics or {})
        if delivery_since is not None:
            sample["delivery_since"] = delivery_since
        result["lanes"][lane] = sample
    p_queue = attempt("players_queue", lambda: players_queue(runtime))
    p_metrics = attempt(
        "players_reports",
        lambda: report_metrics(runtime, now, day, result_dir="players-results"),
    )
    h_ts = attempt("heatmaps_checkpoint", lambda: heatmaps_checkpoint_ts(runtime))
    for lane in AUX_LANES:
        sample = attempt(lane + "_door", lambda: json.loads(query(lane_sql(lane))))
        if sample is None:
            continue
        if lane == "players":
            sample.update(p_metrics or {})
            sample["expected_work"] = p_queue > 0 if p_queue is not None else None
            if p_queue:
                sample["demand_since"] = sample["demand_since"] or sample["last_run_end"] or now.isoformat()
        else:
            candidates = [now.replace(hour=h, minute=30, second=0, microsecond=0) for h in _HEATMAPS_HOURS_UTC]
            candidates += [at - timedelta(days=1) for at in candidates]
            due = max(at for at in candidates if at <= now - timedelta(minutes=15))
            last_start = datetime.fromisoformat(sample["last_run_start"]) if sample["last_run_start"] else None
            missed = last_start is None or last_start < due
            sample["expected_work"] = sample["demand_since"] is not None or missed
            if missed:
                sample["demand_since"] = sample["demand_since"] or due.isoformat()
            if h_ts is not None:
                sample["last_progress"] = h_ts
                sample["last_paid"] = h_ts
        if delivery_since is not None:
            sample["delivery_since"] = delivery_since
        result["lanes"][lane] = sample
    return result
