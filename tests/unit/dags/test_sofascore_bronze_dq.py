"""DQ must survive DAG validation, failure XComs, and window summaries."""

import json
from collections import UserList
from types import SimpleNamespace

import pytest

from dags import dag_backfill_sofascore_all_mens as history
from dags import dag_refresh_sofascore_all_mens as refresh


def _report(status="success", *, checks=2, terminal=4, rejected=1):
    return {
        "status": status, "league": "SS-8", "season": "2526",
        "source_tournament_id": 8, "source_season_id": 825,
        "checks": checks, "violations": [] if status == "success" else ["child-season mismatch"],
        "errors": [], "planned_endpoints": 5, "terminal_endpoints": terminal,
        "rejected_endpoints": rejected, "rejected_rows": {"schema_error": 2},
    }


def _result(report, status="success"):
    result = {
        "status": status, "campaign_id": "c", "tournament_id": 8,
        "source_season_id": 825, "run_id": "scope", "errors": [],
    }
    if report is not None:
        result["bronze_dq"] = report
    return result


class FakeTI:
    def __init__(self, pulls=None):
        self.pulls = pulls or {}
        self.pushed = {}
        self.map_index = 0
        self.task_id = "validate_refresh_scope"

    def xcom_push(self, key, value, **kwargs):
        self.pushed[key] = value

    def xcom_pull(self, task_ids=None, key="return_value", **kwargs):
        if isinstance(task_ids, (list, tuple)):
            return [self.xcom_pull(task_ids=task_id, key=key, **kwargs) for task_id in task_ids]
        rows = self.pulls.get((task_ids, key), self.pulls.get(key))
        indexes = kwargs.get("map_indexes")
        if indexes is not None and isinstance(rows, list):
            if isinstance(indexes, int):
                return rows[indexes]
            return [rows[i] for i in indexes if rows[i] is not None]
        return rows


def _dag_run(*validation_states):
    tasks = [
        SimpleNamespace(task_id="run_refresh_scope", state="success", map_index=0),
        *(SimpleNamespace(task_id="validate_refresh_scope", state=state, map_index=i)
          for i, state in enumerate(validation_states or ("success",))),
        SimpleNamespace(task_id="window_summary", state="success", map_index=-1),
    ]
    return SimpleNamespace(
        run_id="unit-test", conf={}, get_task_instances=lambda **kwargs: tasks,
        get_task_instance=lambda task_id, **kwargs: next(
            (task for task in tasks if task.task_id == task_id), None
        ),
    )


def _env(tmp_path, result, action="refresh"):
    path = tmp_path / "scope-result.json"
    path.write_text(json.dumps(result), encoding="utf-8")
    return {
        "SOFASCORE_SCOPE_RESULT_PATH": str(path), "SOFASCORE_CAMPAIGN_ACTION": action,
        "SOFASCORE_SCOPE_KEY": "c:8:825", "SOFASCORE_SCOPE_RUN_ID": "scope",
        "SOFASCORE_EXPECTED_CAMPAIGN_ID": "c", "SOFASCORE_CANONICAL_SEASON": "2526",
        "SOFASCORE_HISTORY_GROUP": "main", "SOFASCORE_TOURNAMENT_ID": "8",
        "SOFASCORE_SOURCE_SEASON_ID": "825",
    }


def _partial_result(report):
    result = _result(report, "partial")
    partial = {"remaining_matches": 1, "stop_reason": "time_budget", "elapsed_s": 1.0}
    result["partial"] = partial
    result["phases"] = [{"phase": "matches", "status": "partial", "partial": partial, "errors": []}]
    return result


def test_refresh_success_returns_bronze_dq(tmp_path):
    report = _report()
    outcome = refresh._validate_refresh_scope(env=_env(tmp_path, _result(report)), ti=FakeTI())
    assert outcome["bronze_dq"] == report


@pytest.mark.parametrize("report", [_report("failed"), None], ids=["failed", "missing"])
def test_refresh_dq_failure_raises_and_preserves_available_report(tmp_path, report):
    ti = FakeTI()
    with pytest.raises(refresh.AirflowException):
        refresh._validate_refresh_scope(env=_env(tmp_path, _result(report)), ti=ti)
    if report is not None:
        assert ti.pushed["bronze_dq"] == report


@pytest.mark.parametrize("dq_status", ["success", "failed", "missing"])
def test_refresh_partial_requires_successful_dq_and_keeps_partial_fields(tmp_path, monkeypatch, dq_status):
    report = None if dq_status == "missing" else _report(dq_status, terminal=4, rejected=0)
    result = _partial_result(report)
    from dags.utils import sofascore_red_share

    def proof(*args, **kwargs):
        return dict(result["partial"])
    monkeypatch.setattr(sofascore_red_share, "season_continuation_proof", proof)
    if hasattr(refresh, "season_continuation_proof"):
        monkeypatch.setattr(refresh, "season_continuation_proof", proof)
    env, ti = _env(tmp_path, result), FakeTI()
    if dq_status != "success":
        with pytest.raises(refresh.AirflowException):
            refresh._validate_refresh_scope(env=env, ti=ti)
        if report is not None:
            assert ti.pushed["bronze_dq"] == report
        return
    outcome = refresh._validate_refresh_scope(env=env, ti=ti)
    assert outcome["status"] == "partial"
    assert outcome["bronze_dq"] == report
    assert outcome["remaining_matches"] == 1
    assert outcome["stop_reason"] == "time_budget"


def _count(value):
    return len(value) if isinstance(value, (list, tuple, dict)) else value


def _assert_totals(summary):
    assert summary["checks"] == 5
    assert _count(summary["violations"]) == 1
    assert summary["planned_endpoints"] == 10
    assert summary["terminal_endpoints"] == 8
    assert summary["rejected_endpoints"] == 2
    assert summary["rejected_rows"] == {"schema_error": 4}
    json.dumps(summary)  # XCom/result summaries must be JSON-safe.


def test_refresh_window_summary_includes_failed_validation_dq_xcom():
    successful = _report(checks=2)
    failed = _report("failed", checks=3)
    ti = FakeTI({
        ("validate_refresh_scope", "return_value"): [
            {"status": "success", "scope_key": "c:8:825", "bronze_dq": successful}, None,
        ],
        # Successful validators may also push DQ. Do not count that report twice.
        ("validate_refresh_scope", "bronze_dq"): [successful, failed],
    })
    summary = refresh._window_summary(ti=ti, dag_run=_dag_run("success", "failed"))
    _assert_totals(summary["bronze_dq"])


def test_refresh_counts_lazy_mapped_outcomes_and_refill_once():
    initial = UserList([
        {"status": "partial", "elapsed_s": 20, "bronze_dq": _report(checks=4)},
        {"status": "transient_failure", "elapsed_s": 3},
    ])
    refill = {"status": "refreshed", "elapsed_s": 7, "bronze_dq": _report(checks=5)}
    ti = FakeTI({
        ("validate_refresh_scope", "return_value"): initial,
        ("refill_refresh_window", "return_value"): {"outcomes": [refill]},
    })

    summary = refresh._propagate_status(ti=ti, dag_run=_dag_run())

    assert summary["scopes"] == 3
    assert summary["partial"] == 1
    assert summary["initial_transient_failures"] == 1
    assert summary["window_used_s"] == 30
    assert summary["bronze_dq"]["checks"] == 9
    assert summary["bronze_dq"]["scopes"] == 2


def test_sparse_mapped_xcom_keeps_failed_report_between_successes(capsys):
    reports = [_report(checks=2), _report("failed", checks=3), _report(checks=5)]
    by_key = {
        "return_value": {i: {"status": "refreshed", "bronze_dq": reports[i]} for i in (0, 2)},
        "bronze_dq": {0: reports[0], 1: reports[1]},
    }

    def pull(task_ids, key="return_value", map_indexes=None):
        if task_ids != "validate_refresh_scope":
            return None
        rows = by_key[key]
        if isinstance(map_indexes, int):
            return rows.get(map_indexes)
        return UserList([rows[i] for i in (rows if map_indexes is None else map_indexes) if i in rows])

    dag_run = _dag_run("success", "failed", "success")
    with pytest.raises(refresh.AirflowException, match="validate_refresh_scope"):
        refresh._propagate_status(ti=SimpleNamespace(xcom_pull=pull), dag_run=dag_run)

    prefix = "SofaScore refresh window: "
    line = next(line for line in capsys.readouterr().out.splitlines() if line.startswith(prefix))
    summary = json.loads(line.removeprefix(prefix))
    assert summary["scopes"] == 2
    assert summary["bronze_dq"]["scopes"] == 3
    assert summary["bronze_dq"]["checks"] == 10
    assert summary["bronze_dq"]["failed"] == 1
    assert summary["bronze_dq"]["violations"] == ["child-season mismatch"]


@pytest.mark.parametrize("include_failed_receipt", [False, True])
def test_partial_attempt_archive_preserves_retries_and_missing_validations(include_failed_receipt):
    good, bad = _report(checks=5), _report("failed", checks=3)
    first = {"scope_key": "c:1:1", "elapsed_s": 2, "bronze_dq": good}
    last = {"scope_key": "c:3:3", "elapsed_s": 3, "bronze_dq": good}
    # Two attempts for the first group, no receipt for the last.
    attempts = [dict(first, run_id="r-0") for _ in range(2)]
    if include_failed_receipt:
        attempts.append({"scope_key": "c:2:2", "run_id": "r-1", "bronze_dq": bad})
    ti = FakeTI({
        ("validate_refresh_scope", "return_value"): UserList([first, last]),
        ("validate_refresh_scope", "bronze_dq"): [None, bad],
        ("refill_refresh_window", "return_value"): {
            "initial_outcomes": attempts, "expected_scope_run_ids": ["r-0", "r-1", "r-2"],
        },
    })

    summary = refresh._window_summary(ti=ti, dag_run=_dag_run("success", "failed", "success"))

    assert summary["window_used_s"] == 7
    assert summary["bronze_dq"]["scopes"] == 4
    assert summary["bronze_dq"]["checks"] == 18
    assert summary["bronze_dq"]["status"] == "failed"
    assert summary["bronze_dq"]["violations"] == ["child-season mismatch"]


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("archived_latest", [False, True])
def test_partial_archive_counts_each_attempt_of_same_scope(tmp_path, legacy, archived_latest):
    report = _report(checks=5)
    result = dict(_partial_result(report), started_at="2026-11-26T01:00:00Z", elapsed_s=11)
    env = _env(tmp_path, result)
    validated = refresh._validate_refresh_scope(env, ti=FakeTI())
    if legacy:
        validated.pop("started_at", None)
    older = dict(result, status="failed", started_at="2026-11-26T00:00:00Z", elapsed_s=7)
    archive = [dict(older, scope_key=env["SOFASCORE_SCOPE_KEY"])]
    if archived_latest:
        archive.append(dict(result, scope_key=env["SOFASCORE_SCOPE_KEY"]))
    ti = FakeTI({
        ("validate_refresh_scope", "return_value"): [validated],
        ("refill_refresh_window", "return_value"): {"initial_outcomes": archive},
    })
    summary = refresh._window_summary(ti=ti, dag_run=_dag_run())
    assert (summary["scopes"], summary["partial"], summary["window_used_s"]) == (2, 1, 18)
    assert summary["bronze_dq"]["checks"] == 10


@pytest.mark.parametrize("failed", [False, True])
@pytest.mark.parametrize("keep_latest", [False, True])
def test_distinguishes_identical_retry_reports_by_start_time(tmp_path, failed, keep_latest):
    report = _report("failed" if failed else "success", checks=5)
    result = dict(_result(report), started_at="2026-11-26T01:00:00Z", elapsed_s=7)
    env = _env(tmp_path, result)
    ti = FakeTI()
    if failed:
        with pytest.raises(refresh.AirflowException):
            refresh._validate_refresh_scope(env, ti=ti)
    else:
        ti.pulls["return_value"] = [refresh._validate_refresh_scope(env, ti=ti)]
    ti.pulls.update(ti.pushed)
    scope = dict(result, scope_key=env["SOFASCORE_SCOPE_KEY"])
    archive = [dict(scope, started_at="2026-11-26T00:00:00Z")]
    if keep_latest:
        archive.append(scope)
    ti.pulls[("refill_refresh_window", "return_value")] = {
        "initial_outcomes": archive, "expected_scope_run_ids": ["scope"],
    }
    summary = refresh._window_summary(ti=ti, dag_run=_dag_run("failed" if failed else "success"))
    assert (summary["scopes"], summary["window_used_s"]) == (2, 14)
    assert summary["bronze_dq"]["checks"] == 10
    assert summary["bronze_dq"]["failed"] == (2 if failed else 0)


@pytest.mark.parametrize("mismatch", [None, "run_id", "source_season_id", "stale", "missing"])
def test_failed_refill_preserves_only_its_own_dq_report(tmp_path, monkeypatch, mismatch):
    from datetime import datetime, timedelta, timezone

    report = _report("failed", checks=3)
    result = _result(report, status="failed")
    env = _env(tmp_path, result)
    env.update({
        "SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH": "4000000000",
        "SOFASCORE_SCOPE_TIMEOUT_S": "60", "SOFASCORE_CAMPAIGN_SNAPSHOT": "snapshot",
        "SOFASCORE_EXPECTED_SNAPSHOT_ID": "snapshot-id", "SOFASCORE_SCOPE_OUTPUT_DIR": str(tmp_path),
        "SOFASCORE_WORKLOAD_ARTIFACT": "artifact",
    })
    path = tmp_path / "scope-result.json"

    def finish(**kwargs):
        started = datetime.now(timezone.utc)
        if mismatch == "stale":
            started -= timedelta(days=1)
        result["started_at"] = started.isoformat()
        if mismatch in ("run_id", "source_season_id"):
            result[mismatch] = "other"
        if mismatch == "missing":
            path.unlink()
        else:
            path.write_text(json.dumps(result))
        return 1

    monkeypatch.setattr(refresh.subprocess, "Popen", lambda *a, **k: SimpleNamespace(wait=finish))
    outcome = refresh._execute_refill_scope(env)
    assert outcome["status"] == "failed"
    assert outcome.get("bronze_dq") == (report if mismatch is None else None)
    if mismatch is None:
        ti = FakeTI({("refill_refresh_window", "return_value"): {"outcomes": [outcome]}})
        dq = refresh._window_summary(ti=ti)["bronze_dq"]
        assert (dq["status"], dq["checks"], dq["violations"]) == ("failed", 3, ["child-season mismatch"])


def test_refresh_propagates_validation_failure_even_if_scope_process_succeeded():
    ti = FakeTI({("window_summary", "return_value"): {"status": "failed"}})
    with pytest.raises(refresh.AirflowException):
        refresh._propagate_status(ti=ti, dag_run=_dag_run("failed"))


def test_refresh_success_exposes_existing_window_summary(capsys):
    report = _report()
    ti = FakeTI({
        ("validate_refresh_scope", "return_value"): [
            {"status": "refreshed", "scope_key": "c:8:825", "bronze_dq": report},
        ],
    })
    returned = refresh._propagate_status(ti=ti, dag_run=_dag_run())
    printed = capsys.readouterr().out
    assert returned["status"] == "success"
    assert returned["bronze_dq"]["checks"] == report["checks"]
    assert "bronze_dq" in printed


@pytest.fixture
def history_accounting(monkeypatch):
    calls = {"completed": [], "cleared": [], "failed": []}

    def record(bucket):
        def call(*args, **kwargs):
            calls[bucket].append((args, kwargs))
            return True
        return call

    monkeypatch.setattr(history.state, "mark_completed", record("completed"))
    monkeypatch.setattr(history.state, "clear_failed", record("cleared"))
    monkeypatch.setattr(history.state, "mark_failed", record("failed"))
    return calls


def _history_validation(env, ti):
    return history._validate_historical_scope(**env)


def test_history_successful_dq_permits_completion(tmp_path, history_accounting):
    env = _env(tmp_path, _result(_report()), action="capture")
    _history_validation(env, FakeTI())
    assert len(history_accounting["completed"]) == 1
    assert not history_accounting["failed"]


@pytest.mark.parametrize("report", [_report("failed"), None], ids=["failed", "missing"])
def test_history_failed_or_missing_dq_never_marks_complete(tmp_path, history_accounting, report):
    env = _env(tmp_path, _result(report), action="capture")
    try:
        outcome = _history_validation(env, FakeTI())
    except history.AirflowException:
        pass
    else:
        assert isinstance(outcome, dict) and outcome["status"] == "failed"
    assert not history_accounting["completed"]


def test_history_summary_exposes_dq_totals():
    reports = [_report(checks=2), _report("failed", checks=3)]
    # This small helper is the summary contract when no standalone finalizer
    # summary callable is exposed; it avoids constructing a real DAG run.
    summary = history._summarize_bronze_dq(reports)
    _assert_totals(summary)


def test_season_fields_admission_counts_core_and_league_table_freshness():
    from datetime import datetime, timedelta, timezone

    as_of = datetime(2026, 11, 21, 12, 0, tzinfo=timezone.utc)
    census = [
        ("SS-17", "2526", as_of - timedelta(days=3)),
        ("SS-8", "2526", as_of - timedelta(days=9)),
        # Naive timestamps arrive from Trino; they are read as UTC.
        ("SS-9", "2526", (as_of - timedelta(days=8)).replace(tzinfo=None)),
        ("SS-11", "2526", None),
        # Ingest-owned lanes stay in the denominator, whatever their age.
        ("ENG-Premier League", "2526", as_of - timedelta(days=1)),
        # Not core: invisible to both the ratio and the selection.
        ("SS-999", "2526", as_of - timedelta(days=30)),
    ]

    admission = refresh._season_fields_admission(
        census,
        as_of=as_of,
        core_keys=frozenset(
            {"SS-17", "SS-8", "SS-9", "SS-11", "ENG-Premier League"}
        ),
    )

    assert admission["core_ongoing"] == 5
    assert admission["fresh_7d"] == 2
    assert admission["ratio"] == 0.4
    missing = next(
        item for item in admission["entries"] if item["league"] == "SS-11"
    )
    assert missing["age_days"] is None
    assert missing["fresh"] is False


def test_freshness_excludes_only_the_three_knockout_seasons(monkeypatch, tmp_path):
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc)
    census = [
        ("SS-281", "2627", now),
        ("SS-737", "2627", None),
        ("SS-14710", "2026", None),
        ("SS-281", "2526", None),
        ("SS-9", "2627", now),
    ]
    monkeypatch.setattr(refresh, "RESULT_DIR", str(tmp_path))
    monkeypatch.setattr(refresh, "_season_fields_census", lambda: census)
    monkeypatch.setattr(refresh.state, "read_refresh_snapshot", lambda *a, **kw: {})
    selected = []

    def plan(snapshot, pairs, **kwargs):
        selected.extend(pairs)
        return [], []

    monkeypatch.setattr(refresh.state, "plan_season_fields_batch", plan)
    summary = refresh._refresh_season_fields(run_id="cup-season-freshness")

    for line in ("before", "after", "season_fields_freshness"):
        assert summary[line]["core_ongoing"] == 2
        assert summary[line]["standings_not_applicable"] == 3
        assert summary[line]["fresh_7d"] == 1
        assert summary[line]["ratio"] == 0.5
    # The seasonal workload still collects rounds and brackets for cups,
    # queuing standings-applicable seasons ahead of confirmed knockout cups.
    assert selected[0] == ("SS-281", "2526")
    assert set(selected) == {("SS-737", "2627"), ("SS-14710", "2026"), ("SS-281", "2526")}


def test_freshness_excludes_newly_confirmed_knockout_editions():
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc)
    confirmed_cups = [
        ("SS-76", "2627", None),
        ("SS-217", "2627", None),
        ("SS-282", "2627", None),
        ("SS-303", "2627", None),
        ("SS-328", "2627", None),
        ("SS-399", "2627", None),
        ("SS-1024", "2026", None),
        ("SS-2058", "2627", None),
        ("SS-13614", "2026", None),
        ("SS-27238", "2026", None),
        ("SS-32793", "2026", None),
        ("SS-36042", "2026", None),
    ]
    census = confirmed_cups + [
        ("SS-217", "2526", None),
        ("SS-52", "2627", now),
    ]
    admission = refresh._season_fields_admission(
        census,
        as_of=now,
        core_keys=frozenset(league for league, _, _ in census),
    )

    assert admission["standings_not_applicable"] == len(confirmed_cups)
    assert admission["core_ongoing"] == 2
    assert admission["fresh_7d"] == 1
    assert admission["ratio"] == 0.5


def test_season_fields_selection_prioritizes_leagues_before_knockout_cups():
    from datetime import datetime, timedelta, timezone

    as_of = datetime(2026, 12, 2, 6, 0, tzinfo=timezone.utc)
    census = [
        ("SS-217", "2627", None),                           # DFB Pokal (knockout)
        ("SS-328", "2627", None),                           # Coppa Italia (knockout)
        ("SS-52", "2627", as_of - timedelta(days=10)),      # stale league
        ("SS-53", "2627", as_of - timedelta(days=20)),      # older stale league
        ("SS-99", "2627", None),                            # league missing table
    ]
    admission = refresh._season_fields_admission(
        census,
        as_of=as_of,
        core_keys=frozenset(league for league, _, _ in census),
    )

    # Under a tight cap, due leagues take all slots before knockout cups.
    tight, _ = refresh._select_season_fields_work(
        admission,
        as_of=as_of,
        backoff={},
        max_scopes=3,
        renewal_days=6,
    )
    assert tight == [
        ("SS-99", "2627"),
        ("SS-53", "2627"),
        ("SS-52", "2627"),
    ]

    # When spare capacity remains, knockout cups still refresh rounds/cup trees.
    full, _ = refresh._select_season_fields_work(
        admission,
        as_of=as_of,
        backoff={},
        max_scopes=5,
        renewal_days=6,
    )
    assert full == [
        ("SS-99", "2627"),
        ("SS-53", "2627"),
        ("SS-52", "2627"),
        ("SS-217", "2627"),
        ("SS-328", "2627"),
    ]


def test_only_knockout_seasons_have_no_standings_freshness_ratio():
    from datetime import datetime, timezone

    admission = refresh._season_fields_admission(
        [("SS-14710", "2026", None)],
        as_of=datetime.now(timezone.utc),
        core_keys=frozenset({"SS-14710"}),
    )

    assert admission["core_ongoing"] == admission["fresh_7d"] == 0
    assert admission["ratio"] is None


def test_season_fields_selection_orders_and_respects_backoff():
    from datetime import datetime, timedelta, timezone

    as_of = datetime(2026, 11, 21, 12, 0, tzinfo=timezone.utc)
    admission = refresh._season_fields_admission(
        [
            ("SS-17", "2526", as_of - timedelta(days=9)),
            ("SS-8", "2526", as_of - timedelta(days=30)),
            ("SS-9", "2526", None),
            ("SS-50", "2526", as_of - timedelta(days=20)),
            ("SS-40", "2526", as_of - timedelta(days=7)),
            ("SS-11", "2526", as_of - timedelta(days=2)),
            ("ENG-Premier League", "2526", as_of - timedelta(days=30)),
        ],
        as_of=as_of,
        core_keys=frozenset(
            {"SS-17", "SS-8", "SS-9", "SS-40", "SS-50", "SS-11",
             "ENG-Premier League"}
        ),
    )

    pairs, skipped = refresh._select_season_fields_work(
        admission,
        as_of=as_of,
        backoff={"SS-8|2526": (as_of + timedelta(hours=1)).isoformat()},
        max_scopes=3,
        renewal_days=6,
    )

    # Missing table first, then the OLDEST tables (review r1: ascending age
    # would buy the youngest due table first and starve the stalest under
    # the cap); the ingest league never gets a refresh purchase, the
    # too-fresh partition waits, and a scope in backoff does not consume a
    # slot.
    assert pairs == [
        ("SS-9", "2526"),
        ("SS-50", "2526"),
        ("SS-17", "2526"),
    ]
    # The 7-day-old table is fourth in line: the stalest go first.
    assert ("SS-40", "2526") not in pairs
    assert "SS-8|2526:backoff" in skipped
    assert "SS-11|2526:not_due" in skipped


def test_window_summary_carries_the_season_fields_line():
    ti = FakeTI(pulls={
        ("refresh_season_fields", "return_value"): {
            "run_id": "unit-test",
            "season_fields_freshness": {
                "core_ongoing": 40, "fresh_7d": 39, "ratio": 0.975,
            },
            "executed": 5, "failed": 0, "stop_reason": "completed",
        },
    })

    summary = refresh._window_summary(ti=ti, dag_run=_dag_run())

    assert summary["season_fields"]["season_fields_freshness"] == {
        "core_ongoing": 40, "fresh_7d": 39, "ratio": 0.975,
    }
    assert summary["season_fields"]["stop_reason"] == "completed"
    json.dumps(summary)  # the summary must stay XCom-safe.


def test_season_fields_scope_timeout_is_a_failed_outcome(monkeypatch, tmp_path):
    """#1368 review r1: a scope timeout must not abort the renewal — it is
    one failed outcome, so backoff and the report survive it."""
    import subprocess as subprocess_module

    env = {
        "SOFASCORE_CAMPAIGN_SNAPSHOT": str(tmp_path / "snapshot.json"),
        "SOFASCORE_TOURNAMENT_ID": "17",
        "SOFASCORE_SOURCE_SEASON_ID": "76986",
        "SOFASCORE_EXPECTED_SNAPSHOT_ID": "a" * 64,
        "SOFASCORE_EXPECTED_CAMPAIGN_ID": "c" * 64,
        "SOFASCORE_SCOPE_OUTPUT_DIR": str(tmp_path / "out"),
        "SOFASCORE_SCOPE_RESULT_PATH": str(tmp_path / "result.json"),
        "SOFASCORE_WORKLOAD_ARTIFACT": str(tmp_path / "artifact.json"),
        "SOFASCORE_SCOPE_RUN_ID": "run--17-76986--fields",
        "SOFASCORE_SCOPE_KEY": "c:17:76986",
        "SOFASCORE_SCOPE_TIMEOUT_S": "60",
    }

    def expired(*args, **kwargs):
        raise subprocess_module.TimeoutExpired(cmd="scope", timeout=60)

    monkeypatch.setattr(refresh, "_run_grouped_subprocess", expired)
    outcome = refresh._execute_season_fields_scope(env)
    assert outcome["exit_code"] is None
    assert outcome["status"] == "timeout"
    assert outcome["scope_key"] == "c:17:76986"
    # The caller treats this as a failure: None != 0 -> backoff applies.
    assert outcome["exit_code"] != 0
