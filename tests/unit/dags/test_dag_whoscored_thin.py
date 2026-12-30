"""Production-shape tests for the thin WhoScored ingest and backfill DAGs."""

from __future__ import annotations

import importlib
import json
import sys
from unittest.mock import Mock

import pytest
from jinja2 import Environment


def _reload(module_name: str):
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop(module_name, None)
    sys.modules.pop(f"dags.{module_name}", None)
    return importlib.import_module(module_name)


def _bash(task_id: str):
    from airflow.operators.bash import BashOperator

    return next(item for item in BashOperator._instances if item.task_id == task_id)


def _python(task_id: str):
    from airflow.operators.python import PythonOperator

    return next(item for item in PythonOperator._instances if item.task_id == task_id)


@pytest.fixture
def ingest():
    return _reload("dag_ingest_whoscored")


@pytest.fixture
def backfill():
    return _reload("dag_backfill_whoscored")


# --------------------------- daily ingest --------------------------------

def test_ingest_dag_shape(ingest):
    from utils.default_args import SCRAPER_ARGS

    assert ingest.dag.dag_id == "dag_ingest_whoscored"
    # #1474: two runs a day, set in the DAG itself (utils/config.py is locked).
    assert ingest.dag.schedule == "0 10,22 * * *"
    assert ingest.dag._dag_kwargs["max_active_runs"] == 1
    assert ingest.dag._dag_kwargs["catchup"] is False
    assert ingest.dag._dag_kwargs["default_args"] is SCRAPER_ARGS


def test_ingest_tasks_are_direct_pool_native(ingest):
    discover = _bash("discover_catalog")
    daily = _bash("ingest_matches")
    assert "run_whoscored_scraper.py discover" in discover._init_kwargs["bash_command"]
    # #1474: the catalog is refreshed once a week; the runner short-circuits.
    assert "--weekly-gate" in discover._init_kwargs["bash_command"]
    cmd = daily._init_kwargs["bash_command"]
    assert "run_whoscored_scraper.py daily" in cmd
    assert "--skip-profiles" in cmd
    assert "--transport-policy direct_only" in cmd
    assert "--daily-part" not in cmd
    assert "--weekly-gate" not in cmd
    # No ceremony flags survive on the daily path.
    for banned in ("--proxy-approval", "direct_then_paid", "gateway", "--catalog-batch-id"):
        assert banned not in cmd
    # The residential pool reaches the scraper through the environment.
    assert "WHOSCORED_PROXY_FILE" in daily._init_kwargs["env"]
    assert daily._init_kwargs["append_env"] is True


def test_ingest_matches_has_eight_hour_timeout(ingest):
    from datetime import timedelta

    daily = _bash("ingest_matches")
    assert daily._init_kwargs["execution_timeout"] == timedelta(hours=8)


def test_discover_catalog_has_four_hour_timeout(ingest):
    from datetime import timedelta

    discover = _bash("discover_catalog")
    # SCRAPER_ARGS gives 2h; the weekly Monday full catalog on a cold cache
    # needs more headroom than the old 2h default.
    assert discover._init_kwargs["execution_timeout"] == timedelta(hours=4)


def test_daily_passes_only_prior_match_failures_to_the_runner(ingest):
    prior = {
        "schema_version": 3,
        "command": "daily",
        "airflow": {"dag_run_id": "previous"},
        "error_details": [
            {"scope": "ENG-Premier League=2526", "entity": "matches"},
            {"scope": "INT-World Cup=2026", "entity": "previews"},
            {"scope": None, "entity": "matches"},
        ],
    }
    macros = ingest.dag._dag_kwargs["user_defined_macros"]
    template = Environment().from_string(
        _bash("ingest_matches")._init_kwargs["env"]["WHOSCORED_PREVIEW_FIRST_SCOPES"]
    )
    ti = Mock()
    for value in (json.dumps(prior), prior):
        ti.xcom_pull.return_value = value
        assert template.render(**macros, ti=ti, run_id="next") == "ENG-Premier League=2526"
        ti.xcom_pull.assert_called_with(task_ids="ingest_matches", include_prior_dates=True)
        assert template.render(**macros, ti=ti, run_id="previous") == ""
    for value in (None, "bad json", [], {"error_details": 1}):
        ti.xcom_pull.return_value = value
        assert template.render(**macros, ti=ti, run_id="next") == ""
    assert "WHOSCORED_PREVIEW_FIRST_SCOPES" not in _bash("ingest_stages")._init_kwargs["env"]


@pytest.mark.unit
def test_daily_shares_turns_after_a_match_or_preview_failure(ingest, monkeypatch, tmp_path):
    from tests.unit.scrapers.test_run_whoscored_scraper import _result, _run

    england = "ENG-Premier League=2526"
    world_cup = "INT-World Cup=2026"
    args = ["daily", "--scope", england, "--skip-profiles", "--split-lanes", "true"]
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_ingest_whoscored")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "ingest_matches")
    monkeypatch.setenv("AIRFLOW_CTX_TRY_NUMBER", "1")
    previous = None

    def collect(run_id, behaviors, scopes=args):
        nonlocal previous
        monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", run_id)
        monkeypatch.setenv(
            "WHOSCORED_PREVIEW_FIRST_SCOPES", ingest._preview_first_scopes(previous, run_id)
        )
        rc, previous, service, _ = _run(monkeypatch, tmp_path, scopes, behaviors=behaviors)
        calls: dict[str, list[str]] = {}
        for item in service.instances:
            calls.setdefault(item._scope_spec(), []).extend(
                name for name, *_ in item.calls
            )
        return rc, calls

    match_error = {"matches": _result("matches", retryable=["123"])}
    assert collect("first", match_error) == (2, {england: ["schedule", "matches", "matches"]})

    preview = _result("previews", counts={"missing_players": 3})
    rc, calls = collect(
        "second", {**match_error, "previews": preview}, [*args, "--scope", world_cup]
    )
    assert rc == 2
    assert calls[england] == ["schedule", "previews", "matches", "matches"]
    assert calls[world_cup] == ["schedule", "matches", "matches"]
    assert previous["entities"]["missing_players"]["rows_written"] == 3

    preview_error = {"previews": TimeoutError("preview unavailable")}
    assert collect("third", {**match_error, **preview_error}) == (
        2, {england: ["schedule", "previews"]}
    )
    assert collect("fourth", preview_error) == (
        2, {england: ["schedule", "matches", "previews"]}
    )
    assert previous["entities"]["events"]["rows_written"] == 2


@pytest.mark.unit
def test_preview_first_scope_with_retryable_previews_still_runs_matches(
    ingest, monkeypatch, tmp_path
):
    # A preview that only reported retryable items (no hard error) must not
    # stop the scope before finished matches run: the match lane would
    # otherwise wait 12 hours for its turn (#WS-81).
    from tests.unit.scrapers.test_run_whoscored_scraper import _result, _run

    england = "ENG-Premier League=2526"
    args = ["daily", "--scope", england, "--skip-profiles", "--split-lanes", "true"]
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_ingest_whoscored")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "ingest_matches")
    monkeypatch.setenv("AIRFLOW_CTX_TRY_NUMBER", "1")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "retryable-previews")
    monkeypatch.setenv("WHOSCORED_PREVIEW_FIRST_SCOPES", england)
    behaviors = {"previews": _result("previews", retryable=["456"])}

    rc, _previous, service, _ = _run(monkeypatch, tmp_path, args, behaviors=behaviors)

    assert rc == 2
    assert [name for name, *_ in service.instances[0].calls] == [
        "schedule",
        "previews",
        "matches",
    ]


def test_ingest_stages_is_a_separate_weekly_task(ingest):
    # #1474: stage feeds live in their own task; its failure never fails
    # ingest_matches, and it runs whatever ingest_matches ended with.
    from datetime import timedelta

    stages = _bash("ingest_stages")
    matches = _bash("ingest_matches")
    cmd = stages._init_kwargs["bash_command"]
    assert "run_whoscored_scraper.py daily" in cmd
    assert "--daily-part stages" in cmd
    assert "--weekly-gate" in cmd
    assert "--skip-profiles" in cmd
    assert "--transport-policy direct_only" in cmd
    # No report gate downstream: a failed stage scope must turn the task red.
    assert "|| [ -s" not in cmd
    assert ingest.STAGES_RESULT_PATH in cmd
    assert ingest.RESULT_PATH not in cmd
    assert stages._init_kwargs["trigger_rule"] == "all_done"
    assert stages._init_kwargs["execution_timeout"] == timedelta(hours=8)
    assert "WHOSCORED_PROXY_FILE" in stages._init_kwargs["env"]
    assert stages.upstream_task_ids == {"ingest_matches"}
    assert stages.downstream_task_ids == {"ingest_profiles"}
    assert matches.downstream_task_ids == {
        "ingest_stages",
        "validate_data",
        "validate_bronze_freshness",
    }


@pytest.mark.parametrize("module_name", ["dag_ingest_whoscored", "dag_backfill_whoscored"])
def test_proxy_file_has_no_default(monkeypatch, module_name):
    # #1471: no silent default pool — an unset pool must reach the runner empty.
    monkeypatch.delenv("WHOSCORED_PROXY_FILE", raising=False)
    module = _reload(module_name)
    assert module._TASK_ENV["WHOSCORED_PROXY_FILE"] == ""

    monkeypatch.setenv("WHOSCORED_PROXY_FILE", "/opt/airflow/proxys.txt")
    module = _reload(module_name)
    assert module._TASK_ENV["WHOSCORED_PROXY_FILE"] == "/opt/airflow/proxys.txt"


@pytest.mark.parametrize(
    ("module_name", "task_ids"),
    [
        ("dag_ingest_whoscored", ("discover_catalog", "ingest_matches", "ingest_stages")),
        ("dag_backfill_whoscored", ("run_backfill_chunk", "run_replay_matches")),
    ],
)
def test_runtime_root_drives_cd_and_pythonpath(monkeypatch, module_name, task_ids):
    monkeypatch.delenv("WHOSCORED_RUNTIME_ROOT", raising=False)
    module = _reload(module_name)
    assert module._TASK_ENV["PYTHONPATH"] == "/opt/airflow:/opt/airflow/dags"
    for task_id in task_ids:
        assert _bash(task_id)._init_kwargs["bash_command"].startswith(
            "cd /opt/airflow && "
        )

    monkeypatch.setenv("WHOSCORED_RUNTIME_ROOT", "/opt/whoscored-src")
    module = _reload(module_name)
    assert (
        module._TASK_ENV["PYTHONPATH"]
        == "/opt/whoscored-src:/opt/whoscored-src/dags"
    )
    for task_id in task_ids:
        assert _bash(task_id)._init_kwargs["bash_command"].startswith(
            "cd /opt/whoscored-src && "
        )


def test_ingest_has_validation_and_freshness(ingest):
    _python("validate_data")
    freshness = _python("validate_bronze_freshness")
    assert freshness._init_kwargs["trigger_rule"] == "all_done"


# ----------------------------- backfill ----------------------------------

def test_backfill_dag_is_continuous_and_paused(backfill):
    from utils.default_args import SCRAPER_ARGS

    assert backfill.dag.dag_id == "dag_backfill_whoscored"
    assert backfill.dag.schedule == "@continuous"
    assert backfill.dag._dag_kwargs["max_active_runs"] == 1
    assert backfill.dag._dag_kwargs["is_paused_upon_creation"] is True
    assert backfill.dag._dag_kwargs["default_args"] is SCRAPER_ARGS


def test_backfill_drains_full_catalog_over_the_pool(backfill):
    chunk = _bash("run_backfill_chunk")
    cmd = chunk._init_kwargs["bash_command"]
    assert "run_whoscored_scraper.py history" in cmd
    assert "--all-catalog" not in cmd
    assert "--queue-id" not in cmd
    assert "--transport-policy direct_only" in cmd
    for banned in ("--proxy-approval", "direct_then_paid", "gateway"):
        assert banned not in cmd
    assert "WHOSCORED_PROXY_FILE" in chunk._init_kwargs["env"]


def test_backfill_has_finalize_and_cooldown(backfill):
    _python("finalize_chunk")
    cooldown = _python("wait_before_next_continuous_run")
    assert cooldown._init_kwargs["mode"] == "reschedule"


# ------------------------ error budget (#1053) ----------------------------

def _budget_context(tmp_path, report):
    import json

    path = tmp_path / "result.json"
    path.write_text(json.dumps(report), encoding="utf-8")
    return {"templates_dict": {"result_path": str(path)}}


def test_ingest_matches_tolerates_runner_rc_when_report_exists(ingest):
    # Красный rc раннера при живом отчёте — норма (#1053): судит бюджет.
    cmd = _bash("ingest_matches")._init_kwargs["bash_command"]
    assert "|| [ -s" in cmd


def test_freshness_is_not_the_sole_leaf(ingest):
    # #1053: единственный all_done-лист красил ран зелёным при упавшем сборе.
    # Теперь гейт качества — самостоятельный лист, а freshness висит на
    # ingest_matches параллельной веткой.
    validate = _python("validate_data")
    freshness = _python("validate_bronze_freshness")
    assert freshness._init_kwargs["trigger_rule"] == "all_done"
    assert validate.downstream_task_ids == set()
    assert freshness.downstream_task_ids == set()
    assert freshness.upstream_task_ids == {"ingest_matches"}
    assert validate.upstream_task_ids == {"ingest_matches"}


# ----------------------- honest colour (#1476) ------------------------------

DENOMINATOR = ("ENG-Premier League=2627", "WS-182-77=2627")
PROBE = "WS-206-63=2526"


def _scope(spec, status="success", is_active=None):
    league, season = spec.split("=")
    scope = {"scope": spec, "competition_id": league, "season_id": season,
             "status": status}
    if is_active is not None:
        scope["is_active"] = is_active
    return scope


def _report(statuses=None, *, probe_status="success", successes=5, status="success",
            **extra):
    statuses = statuses or {}
    report = {
        "schema_version": 3,
        "status": status,
        "rows": 10,
        "scopes": [_scope(spec, statuses.get(spec, "success")) for spec in DENOMINATOR]
        + [_scope(PROBE, probe_status)],
        "traffic": {"route_successes": {"direct_http": successes} if successes else {}},
        "errors": [],
    }
    report.update(extra)
    return report


@pytest.fixture
def trino(ingest, monkeypatch):
    """Fake Trino: no overdue games, every schedule refreshed an hour ago."""
    from datetime import timedelta

    state = {"overdue": [], "schedule_age_h": {}, "stage_age_h": {}, "fail": None,
             "stage_fail": None, "sql": []}

    def query(sql):
        state["sql"].append(sql)
        if state["fail"]:
            raise state["fail"]
        now = ingest._utc_now()
        if "whoscored_schedule\nWHERE (league, season) IN" in sql:
            rows = []
            for spec in DENOMINATOR:
                league, season = spec.split("=")
                age = state["schedule_age_h"].get(spec, 1)
                if age is not None:
                    rows.append((league, season, now - timedelta(hours=age)))
            return rows
        if "whoscored_scope_ingest_manifest" in sql and "'stages'" in sql:
            if state["stage_fail"]:
                raise state["stage_fail"]
            rows = []
            for spec in DENOMINATOR:
                league, season = spec.split("=")
                age = state["stage_age_h"].get(spec, 24)
                if age is not None and f"('{league}', '{season}')" in sql:
                    rows.append((league, season, now - timedelta(hours=age)))
            return rows
        if "AS table_name" in sql:
            return [("t", now - timedelta(hours=state.get("content_age_h", 1)))]
        if "WHERE collected_at IS NULL AND NOT ceiling" in sql:
            return state["overdue"]
        raise AssertionError(sql)

    monkeypatch.setattr(ingest, "_trino_query", query)
    return state


def test_validate_data_green_when_no_rule_fires(ingest, tmp_path, trino):
    ingest.validate_data(**_budget_context(tmp_path, _report()))
    # The reference SQL and the schedule gate both ran.
    assert any("NOT ceiling" in sql for sql in trino["sql"])
    assert any("MAX(_ingested_at)" in sql for sql in trino["sql"])


@pytest.mark.parametrize("status", ["failed", "retryable", "pending", "running"])
def test_validate_data_rule_a_any_denominator_scope_not_success(
    ingest, tmp_path, trino, status
):
    from airflow.exceptions import AirflowException

    report = _report({"WS-182-77=2627": status})
    with pytest.raises(AirflowException, match=rf"\(a\) 1/2 .*WS-182-77=2627:{status}"):
        ingest.validate_data(**_budget_context(tmp_path, report))


def test_validate_data_rule_b_probe_failures_beyond_budget(ingest, tmp_path, trino):
    from airflow.exceptions import AirflowException

    report = _report(probe_status="failed")
    with pytest.raises(AirflowException, match=r"\(b\) 1/1 probe") as caught:
        ingest.validate_data(**_budget_context(tmp_path, report))
    assert "(a)" not in str(caught.value)


def test_validate_data_rule_c_zero_network_successes(ingest, tmp_path, trino):
    from airflow.exceptions import AirflowException

    with pytest.raises(AirflowException, match=r"\(c\) zero successful"):
        ingest.validate_data(**_budget_context(tmp_path, _report(successes=0)))


def test_validate_data_rule_c_source_unavailable(ingest, tmp_path, trino):
    from airflow.exceptions import AirflowException

    report = _report(
        {"ENG-Premier League=2627": "source_unavailable", "WS-182-77=2627": "pending"},
        status="source_unavailable",
        source_unavailable={"scope": "ENG-Premier League=2627", "message": "407"},
    )
    with pytest.raises(AirflowException) as caught:
        ingest.validate_data(**_budget_context(tmp_path, report))
    message = str(caught.value)
    assert "(c) source unavailable" in message
    # Every rule that fired is named, not just the first.
    assert "(a) 2/2" in message


def test_validate_data_rule_d_overdue_game(ingest, tmp_path, trino):
    from airflow.exceptions import AirflowException

    trino["overdue"] = [("WS-182-77", "2627", 1990001, "A-B", "2026-09-28 16:00")]
    with pytest.raises(AirflowException, match=r"\(d\) 1 denominator game.*WS-182-77=2627#1990001"):
        ingest.validate_data(**_budget_context(tmp_path, _report()))


def test_validate_data_rule_d_query_failure_is_red(ingest, tmp_path, trino):
    from airflow.exceptions import AirflowException

    trino["fail"] = RuntimeError("trino down")
    with pytest.raises(AirflowException, match=r"\(d\) overdue query failed"):
        ingest.validate_data(**_budget_context(tmp_path, _report()))


@pytest.mark.parametrize(
    ("age", "text"),
    [
        (49, r"\(e\) 1 active denominator schedule\(s\) older than 48 h: WS-182-77=2627 \(49h\)"),
        (None, r"\(e\) 1 denominator schedule\(s\) absent: WS-182-77=2627"),
    ],
)
def test_validate_data_rule_e_stale_schedule(ingest, tmp_path, trino, age, text):
    from airflow.exceptions import AirflowException

    trino["schedule_age_h"] = {"WS-182-77=2627": age}
    with pytest.raises(AirflowException, match=text):
        ingest.validate_data(**_budget_context(tmp_path, _report()))


def _activity_report(is_active):
    report = _report()
    report["scopes"] = [
        _scope(spec, is_active=is_active) for spec in DENOMINATOR
    ] + [_scope(PROBE)]
    return report


def test_validate_data_rule_e_finished_season_old_schedule_is_green(ingest, tmp_path, trino):
    # #1601: a finished season is not re-read daily; its age is not a signal.
    trino["schedule_age_h"] = {"WS-182-77=2627": 56}
    ingest.validate_data(**_budget_context(tmp_path, _activity_report(False)))


def test_validate_data_rule_e_finished_season_without_schedule_is_red(ingest, tmp_path, trino):
    from airflow.exceptions import AirflowException

    trino["schedule_age_h"] = {"WS-182-77=2627": None}
    with pytest.raises(AirflowException, match=r"\(e\) 1 denominator schedule\(s\) absent"):
        ingest.validate_data(**_budget_context(tmp_path, _activity_report(False)))


@pytest.mark.parametrize("is_active", [True, None])
def test_validate_data_rule_e_active_or_unknown_keeps_48h(ingest, tmp_path, trino, is_active):
    # ``None`` = report without the field (older format): strict, not relaxed.
    from airflow.exceptions import AirflowException

    trino["schedule_age_h"] = {"WS-182-77=2627": 56}
    with pytest.raises(AirflowException, match=r"older than 48 h: WS-182-77=2627 \(56h\)"):
        ingest.validate_data(**_budget_context(tmp_path, _activity_report(is_active)))


def test_validate_data_ignores_old_protected_prefix_and_row_rules(ingest, tmp_path, trino):
    # Probe scopes and rows are not colour signals any more; rows=0 with all
    # denominator scopes successful and a fresh schedule is green.
    report = _report(rows=0)
    ingest.validate_data(**_budget_context(tmp_path, report))
    assert not hasattr(ingest, "WHOSCORED_PROTECTED_SCOPE_PREFIXES")


def test_freshness_is_error_per_denominator_partition(ingest, tmp_path, trino, monkeypatch):
    from airflow.exceptions import AirflowException
    import utils.alerts as alerts

    sent = []
    monkeypatch.setattr(alerts, "telegram_dq_summary", lambda report, header: sent.append(report))
    context = _budget_context(tmp_path, _report())

    ingest.validate_bronze_freshness(**context)
    assert sent[-1].errors == [] and len(sent[-1].results) == 4
    assert sent[-1].warnings == []

    trino["schedule_age_h"] = {"ENG-Premier League=2627": 50}
    with pytest.raises(AirflowException, match="ENG-Premier League=2627"):
        ingest.validate_bronze_freshness(**context)
    assert all(
        result.severity == "ERROR"
        for result in sent[-1].results
        if "stage xG" not in result.name
    )

    trino["schedule_age_h"] = {}
    trino["content_age_h"] = 49
    with pytest.raises(AirflowException, match="whoscored_events over denominator"):
        ingest.validate_bronze_freshness(**context)


def test_freshness_schedule_finished_season_needs_rows_not_age(
    ingest, tmp_path, trino, monkeypatch
):
    # #1601: same rule as (e) - finished season old rows pass, absent fails.
    from airflow.exceptions import AirflowException
    import utils.alerts as alerts

    sent = []
    monkeypatch.setattr(alerts, "telegram_dq_summary", lambda report, header: sent.append(report))
    context = _budget_context(tmp_path, _activity_report(False))

    trino["schedule_age_h"] = {"ENG-Premier League=2627": 56}
    ingest.validate_bronze_freshness(**context)
    assert sent[-1].errors == []

    trino["schedule_age_h"] = {"ENG-Premier League=2627": None}
    with pytest.raises(AirflowException, match=r"1/2 stale: 1 denominator schedule\(s\) absent"):
        ingest.validate_bronze_freshness(**context)

    context = _budget_context(tmp_path, _report())
    trino["schedule_age_h"] = {"ENG-Premier League=2627": 56}
    with pytest.raises(AirflowException, match=r"older than 48 h: ENG-Premier League=2627 \(56h\)"):
        ingest.validate_bronze_freshness(**context)


def test_freshness_stale_stage_xg_is_warning_only(ingest, tmp_path, trino, monkeypatch):
    # Weekly stage xG staleness is shown in the summary but never turns the
    # DAG red; finished seasons keep their final snapshot and are not checked.
    import utils.alerts as alerts

    sent = []
    monkeypatch.setattr(alerts, "telegram_dq_summary", lambda report, header: sent.append(report))
    report = _report()
    report["scopes"] = [
        _scope("ENG-Premier League=2627", is_active=True),
        _scope("WS-182-77=2627", is_active=False),
        _scope(PROBE),
    ]
    context = _budget_context(tmp_path, report)

    trino["stage_age_h"] = {"ENG-Premier League=2627": 9 * 24, "WS-182-77=2627": None}
    ingest.validate_bronze_freshness(**context)
    assert sent[-1].errors == []
    [warning] = sent[-1].warnings
    assert warning.severity == "WARNING"
    assert warning.details == "1/1 stale: 1 older: ENG-Premier League=2627 (9d)"

    trino["stage_age_h"] = {"ENG-Premier League=2627": None}
    ingest.validate_bronze_freshness(**context)
    assert sent[-1].warnings[0].details == (
        "1/1 stale: 1 without stage xG: ENG-Premier League=2627"
    )

    trino["stage_age_h"] = {"ENG-Premier League=2627": 7 * 24 + 6}
    ingest.validate_bronze_freshness(**context)
    assert sent[-1].warnings == []

    trino["stage_fail"] = RuntimeError("trino down")
    ingest.validate_bronze_freshness(**context)
    assert sent[-1].errors == []
    assert "trino down" in sent[-1].warnings[0].error


def test_freshness_without_report_is_error(ingest, tmp_path, trino, monkeypatch):
    from airflow.exceptions import AirflowException
    import utils.alerts as alerts

    monkeypatch.setattr(alerts, "telegram_dq_summary", lambda report, header: None)
    context = {"templates_dict": {"result_path": str(tmp_path / "missing.json")}}
    with pytest.raises(AirflowException, match="freshness\\[denominator\\]"):
        ingest.validate_bronze_freshness(**context)
    assert trino["sql"] == []


@pytest.mark.parametrize("report", [None, [], {}, {"status": "success"},
    {"schema_version": 3, "command": "history", "status": "failed", "history": {}},
    {"schema_version": 3, "command": "history", "status": "success", "history": {"attempted": 26}}])
def test_history_finalize_rejects_missing_or_invalid_report(backfill, tmp_path, report):
    from types import SimpleNamespace
    context = _budget_context(tmp_path, report)
    if report is None:
        from pathlib import Path
        Path(context["templates_dict"]["result_path"]).unlink()
    context["dag_run"] = SimpleNamespace(get_task_instance=lambda task: SimpleNamespace(state="success"))
    with pytest.raises(Exception, match="history"):
        backfill.finalize_chunk(**context)


@pytest.mark.parametrize("task_state", ["failed", "upstream_failed", "running", None])
def test_history_finalize_rejects_process_failure_even_with_valid_report(backfill, tmp_path, task_state):
    from types import SimpleNamespace
    context = _budget_context(tmp_path, {"schema_version": 3, "command": "history",
        "status": "success", "history": {"attempted": 0}, "errors": []})
    from unittest.mock import MagicMock
    context["ti"] = MagicMock()
    context["dag_run"] = SimpleNamespace(get_task_instance=lambda task: SimpleNamespace(state=task_state))
    with pytest.raises(Exception, match="process failed"):
        backfill.finalize_chunk(**context)


def test_history_valid_report_schedules_cooldown(backfill, tmp_path):
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    context = _budget_context(tmp_path, {"schema_version": 3, "command": "history",
        "status": "success", "history": {"attempted": 25}, "errors": []})
    context["dag_run"] = SimpleNamespace(get_task_instance=lambda task: SimpleNamespace(state="success"))
    context["ti"] = MagicMock()
    backfill.finalize_chunk(**context)
    context["ti"].xcom_push.assert_called_once()
    assert _python("finalize_chunk")._init_kwargs["trigger_rule"] == "all_done"
    assert _python("wait_before_next_continuous_run")._init_kwargs.get("trigger_rule", "all_success") == "all_success"


def test_history_and_current_share_activation_flag():
    from datetime import timedelta
    for module, task in (("dag_ingest_whoscored", "ingest_matches"),
                         ("dag_backfill_whoscored", "run_backfill_chunk")):
        _reload(module)
        command = _bash(task)._init_kwargs["bash_command"]
        assert "--split-lanes" in command
        assert "var.value.get('whoscored_history_enabled', 'false')" in command
    assert _bash("run_backfill_chunk")._init_kwargs["execution_timeout"] == timedelta(minutes=45)
    assert _bash("run_backfill_chunk")._init_kwargs["retries"] == 0


def test_current_validation_leaves_old_debt_to_history(ingest, tmp_path, trino):
    from datetime import timedelta
    from dags.scripts.whoscored_criterion import DEADLINE_HOURS
    ingest.validate_data(**_budget_context(tmp_path, _report(match_lane="current")))
    sql = next(sql for sql in trino["sql"] if "NOT ceiling" in sql)
    cutoff = (ingest._utc_now() - timedelta(days=7) + timedelta(hours=DEADLINE_HOURS)).strftime("%Y-%m-%d")
    assert "current_overdue WHERE deadline >= TIMESTAMP" in sql
    assert cutoff in sql


# ---------------------- parallel history workers (#1481) ------------------

def _history_context(tmp_path, history):
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    context = _budget_context(tmp_path, {"schema_version": 3, "command": "history",
        "status": "success", "history": history, "errors": []})
    context["dag_run"] = SimpleNamespace(get_task_instance=lambda task: SimpleNamespace(state="success"))
    context["ti"] = MagicMock()
    return context


def test_history_workers_come_from_a_variable_in_one_unmapped_task(backfill):
    # One task instance keeps the host auto-deliver busy query (task_id, no
    # map_index) and the single ingest pool slot unchanged.
    chunk = _bash("run_backfill_chunk")
    assert "--workers {{ var.value.get('whoscored_history_workers', '3') | int }}" in (
        chunk._init_kwargs["bash_command"])
    assert chunk.is_mapped is False


def test_history_finalize_accepts_three_full_workers(backfill, tmp_path):
    workers = [{"worker": i, "attempted": 25, "did_work": True} for i in range(3)]
    context = _history_context(tmp_path, {"workers": workers, "attempted": 75, "did_work": True})
    backfill.finalize_chunk(**context)
    context["ti"].xcom_push.assert_called_once()


@pytest.mark.parametrize("history", [
    {"workers": [{"attempted": 26}], "attempted": 26},
    {"workers": [{"attempted": 25}, {"attempted": 25}], "attempted": 25},
    {"workers": [{"attempted": 0}] * 5, "attempted": 0},
    {"workers": [], "attempted": 0},
])
def test_history_finalize_bounds_every_worker(backfill, tmp_path, history):
    with pytest.raises(Exception, match="history chunk"):
        backfill.finalize_chunk(**_history_context(tmp_path, history))


def test_current_collection_wins_the_shared_slot_within_one_history_chunk(ingest):
    # #1481: history holds the one ingest pool slot for at most 45 minutes,
    # and every current-collection task outranks it when the slot frees.
    from datetime import timedelta
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    tasks = [t for t in BashOperator._instances + PythonOperator._instances
             if t.task_id in {"discover_catalog", "ingest_matches", "ingest_stages",
                              "validate_data", "validate_bronze_freshness"}]
    assert len(tasks) == 5
    for task in tasks:
        assert task._init_kwargs["priority_weight"] == 100
        assert task._init_kwargs["weight_rule"] == "absolute"
    _reload("dag_backfill_whoscored")
    chunk = _bash("run_backfill_chunk")._init_kwargs
    assert chunk["execution_timeout"] == timedelta(minutes=45)
    assert chunk.get("priority_weight", 1) < 100


# ------------------- targeted replay recovery (2026-11-07) -----------------

REPLAY_IDS = (1951316, 1951142)
REPLAY_SCOPE = "WS-233-85=2025"


def test_branch_selects_history_without_exact_replay_conf(backfill):
    from types import SimpleNamespace
    for conf in (None, {}, {"replay": "true"}, {"replay": 1}, {"replay": False},
                 {"other": True}):
        assert backfill._select_run_path(dag_run=SimpleNamespace(conf=conf)) == [
            "run_backfill_chunk", "finalize_chunk"]


def test_branch_selects_replay_with_exact_true_conf(backfill):
    from types import SimpleNamespace
    assert backfill._select_run_path(
        dag_run=SimpleNamespace(conf={"replay": True})) == [
        "run_replay_matches", "finalize_replay"]


def test_replay_command_is_bounded_direct_and_pool_native(backfill):
    from datetime import timedelta
    from utils.default_args import INGEST_SCRAPER_POOL
    replay = _bash("run_replay_matches")
    chunk = _bash("run_backfill_chunk")
    cmd = replay._init_kwargs["bash_command"]
    assert "run_whoscored_scraper.py replay" in cmd
    assert f"--scope {REPLAY_SCOPE}" in cmd
    assert cmd.count("--game-id") == 2
    assert "--game-id 1951316" in cmd
    assert "--game-id 1951142" in cmd
    assert "--transport-policy direct_only" in cmd
    assert backfill.REPLAY_RESULT_PATH in cmd
    for banned in ("--proxy-approval", "direct_then_paid", "gateway"):
        assert banned not in cmd
    assert replay._init_kwargs["retries"] == 0
    assert replay._init_kwargs["execution_timeout"] == timedelta(minutes=45)
    assert replay._init_kwargs["execution_timeout"] == chunk._init_kwargs["execution_timeout"]
    assert replay._init_kwargs.get("pool") == chunk._init_kwargs.get("pool")
    assert backfill.dag._dag_kwargs["default_args"]["pool"] == INGEST_SCRAPER_POOL
    assert "WHOSCORED_PROXY_FILE" in replay._init_kwargs["env"]


def test_branch_topology_keeps_history_and_adds_replay(backfill):
    choose = _python("choose_backfill_or_replay")
    assert choose.downstream_task_ids == {
        "run_backfill_chunk", "finalize_chunk",
        "run_replay_matches", "finalize_replay"}
    chunk = _bash("run_backfill_chunk")
    assert chunk.downstream_task_ids == {"finalize_chunk"}
    finalize = _python("finalize_chunk")
    assert finalize._init_kwargs["retries"] == 0
    assert finalize.downstream_task_ids == {"wait_before_next_continuous_run"}
    cooldown = _python("wait_before_next_continuous_run")
    assert cooldown._init_kwargs["mode"] == "reschedule"
    assert cooldown._init_kwargs["poke_interval"] == 15
    assert backfill.ACTIVE_COOLDOWN.total_seconds() == 15
    replay = _bash("run_replay_matches")
    assert replay.upstream_task_ids == {"choose_backfill_or_replay"}
    assert replay.downstream_task_ids == {"finalize_replay"}
    finalize_replay = _python("finalize_replay")
    assert finalize_replay._init_kwargs["trigger_rule"] == "all_done"
    assert finalize_replay._init_kwargs["retries"] == 0
    assert finalize_replay.downstream_task_ids == set()


def _replay_report(**extra):
    from scrapers.whoscored.repository import entity_id_payload_sha256
    report = {
        "schema_version": 3,
        "command": "replay",
        "status": "success",
        "errors": [],
        "row_counts_complete": True,
        "scopes": [{"scope": REPLAY_SCOPE, "status": "success"}],
        "match_candidates": {"schema_version": 1, "count": 2,
                             "attempted": 2, "remaining": 0},
        "producer_attempts": {"schema_version": 1, "match": [{
            "schema_version": 1, "scope": REPLAY_SCOPE, "count": 2,
            "payload_sha256": entity_id_payload_sha256(REPLAY_IDS),
        }], "preview": [], "profile": []},
        "producer_commits": {"schema_version": 1, "scope": [],
                             "match": ["ws2-v3-" + "a" * 64, "ws2-v3-" + "b" * 64],
                             "match_not_available": [], "preview": [],
                             "preview_not_available": [], "profile": [],
                             "profile_not_available": []},
    }
    report.update(extra)
    return report


def _replay_context(tmp_path, report, task_state="success"):
    from types import SimpleNamespace
    context = _budget_context(tmp_path, report)
    context["dag_run"] = SimpleNamespace(
        get_task_instance=lambda task: SimpleNamespace(state=task_state))
    return context


def test_replay_finalize_accepts_two_recovered_matches(backfill, tmp_path):
    backfill.finalize_replay(**_replay_context(tmp_path, _replay_report()))


def test_replay_finalize_rejects_missing_or_malformed_report(backfill, tmp_path):
    from airflow.exceptions import AirflowException
    context = _replay_context(tmp_path, _replay_report())
    from pathlib import Path
    Path(context["templates_dict"]["result_path"]).unlink()
    with pytest.raises(AirflowException, match="missing or invalid"):
        backfill.finalize_replay(**context)
    with pytest.raises(AirflowException, match="failed validation"):
        backfill.finalize_replay(**_replay_context(tmp_path, {"status": "success"}))


def test_replay_finalize_rejects_failed_producer(backfill, tmp_path):
    from airflow.exceptions import AirflowException
    with pytest.raises(AirflowException, match="process failed"):
        backfill.finalize_replay(
            **_replay_context(tmp_path, _replay_report(), task_state="failed"))


def _replay_attempt(**extra):
    from scrapers.whoscored.repository import entity_id_payload_sha256
    record = {"schema_version": 1, "scope": REPLAY_SCOPE, "count": 2,
              "payload_sha256": entity_id_payload_sha256(REPLAY_IDS)}
    record.update(extra)
    return record


@pytest.mark.parametrize("attempt", [
    _replay_attempt(count=3),
    _replay_attempt(payload_sha256="0" * 64),
    _replay_attempt(scope="WS-233-85=2024"),
])
def test_replay_finalize_rejects_wrong_attempted_identity(backfill, tmp_path, attempt):
    from airflow.exceptions import AirflowException
    report = _replay_report()
    report["producer_attempts"]["match"] = [attempt]
    with pytest.raises(AirflowException, match="attempted match identity"):
        backfill.finalize_replay(**_replay_context(tmp_path, report))


def test_replay_finalize_rejects_wrong_attempted_count(backfill, tmp_path):
    from airflow.exceptions import AirflowException
    report = _replay_report()
    report["match_candidates"]["attempted"] = 1
    with pytest.raises(AirflowException, match="attempted match count"):
        backfill.finalize_replay(**_replay_context(tmp_path, report))


@pytest.mark.parametrize("field,value", [
    ("count", 3),
    ("count", 1),
    ("remaining", 1),
])
def test_replay_finalize_rejects_incomplete_candidates(backfill, tmp_path,
                                                       field, value):
    from airflow.exceptions import AirflowException
    report = _replay_report()
    report["match_candidates"][field] = value
    with pytest.raises(AirflowException, match="attempted match count"):
        backfill.finalize_replay(**_replay_context(tmp_path, report))


def test_replay_finalize_rejects_wrong_scope(backfill, tmp_path):
    from airflow.exceptions import AirflowException
    report = _replay_report(scopes=[{"scope": "WS-182-77=2627", "status": "success"}])
    with pytest.raises(AirflowException, match="unexpected scope"):
        backfill.finalize_replay(**_replay_context(tmp_path, report))


@pytest.mark.parametrize("commits", [
    {"match": []},
    {"match": ["ws2-v3-" + "a" * 64]},
    {"match": ["ws2-v3-" + "a" * 64, "ws2-v3-" + "b" * 64, "ws2-v3-" + "c" * 64]},
    {"match": ["ws2-v3-" + "a" * 64, "ws2-v3-" + "a" * 64]},
    {"match": ["ws2-v3-" + "a" * 64, "ws2-v3-" + "b" * 64],
     "scope": ["wss2-" + "d" * 64]},
])
def test_replay_finalize_rejects_missing_or_extra_commits(backfill, tmp_path, commits):
    from airflow.exceptions import AirflowException
    report = _replay_report()
    report["producer_commits"].update(commits)
    with pytest.raises(AirflowException, match="did not commit both matches"):
        backfill.finalize_replay(**_replay_context(tmp_path, report))


def test_replay_finalize_rejects_not_available_only(backfill, tmp_path):
    from airflow.exceptions import AirflowException
    report = _replay_report()
    report["producer_commits"]["match"] = []
    report["producer_commits"]["match_not_available"] = [
        "wsna2-v3-" + "e" * 64, "wsna2-v3-" + "f" * 64]
    with pytest.raises(AirflowException, match="did not commit both matches"):
        backfill.finalize_replay(**_replay_context(tmp_path, report))


def _write_backfill_report(tmp_path, monkeypatch, ts_nodash, report):
    report_path = tmp_path / f"whoscored_backfill_{ts_nodash}.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    monkeypatch.setattr(
        "dag_backfill_whoscored.Path",
        lambda raw: report_path if str(raw) == f"/tmp/whoscored_backfill_{ts_nodash}.json" else __import__("pathlib").Path(raw),
    )
    return report_path


def test_backfill_tasks_attach_noise_filtering_callbacks(backfill):
    chunk = _bash("run_backfill_chunk")
    finalize = _python("finalize_chunk")
    assert chunk.on_failure_callback is backfill._backfill_chunk_on_failure
    assert finalize.on_failure_callback is backfill._finalize_chunk_on_failure


def test_backfill_chunk_on_failure_suppresses_routine_retryable_only(
    backfill, monkeypatch, tmp_path
):
    sent = []
    monkeypatch.setattr(backfill, "telegram_on_failure", lambda ctx: sent.append(ctx))
    ts = "20261224T075301"
    _write_backfill_report(
        tmp_path,
        monkeypatch,
        ts,
        {
            "schema_version": 3,
            "command": "history",
            "status": "failed",
            "errors": [
                "matches [FRA-Ligue 1=1617]: matches retryable ids: 1076259, 1076253",
                "history: matches retryable ids: 1076259, 1076253",
            ],
            "error_details": [
                {
                    "scope": "FRA-Ligue 1=1617",
                    "entity": "matches",
                    "type": "RetryableWork",
                    "message": "matches retryable ids: 1076259, 1076253",
                    "retryable": True,
                },
                {
                    "scope": None,
                    "entity": "history",
                    "type": "RuntimeError",
                    "message": "matches retryable ids: 1076259, 1076253",
                    "retryable": False,
                },
            ],
            "history": {
                "workers": [
                    {"worker": 0, "attempted": 25, "did_work": True},
                    {"worker": 1, "reason": "failed", "attempted": 0},
                ],
                "attempted": 25,
                "did_work": True,
                "pace": {"alert": False, "closed_day": 6000, "remaining": 40000},
            },
        },
    )

    backfill._backfill_chunk_on_failure({"ts_nodash": ts})
    assert sent == []


@pytest.mark.parametrize(
    "case,report",
    [
        ("missing", None),
        (
            "non_retryable_error",
            {
                "schema_version": 3,
                "command": "history",
                "status": "failed",
                "errors": ["matches [FRA-Ligue 1=1617]: ProxyUnavailable"],
                "error_details": [
                    {
                        "scope": "FRA-Ligue 1=1617",
                        "entity": "matches",
                        "type": "ProxyUnavailable",
                        "message": "ProxyUnavailable",
                        "retryable": False,
                    }
                ],
                "history": None,
            },
        ),
        (
            "mixed_retryable_and_real_error",
            {
                "schema_version": 3,
                "command": "history",
                "status": "failed",
                "errors": [
                    "matches [FRA-Ligue 1=1617]: matches retryable ids: 1076259",
                    "matches [GER-Bundesliga=1617]: content validator failed",
                ],
                "error_details": [
                    {
                        "scope": "FRA-Ligue 1=1617",
                        "entity": "matches",
                        "type": "RetryableWork",
                        "message": "matches retryable ids: 1076259",
                        "retryable": True,
                    },
                    {
                        "scope": "GER-Bundesliga=1617",
                        "entity": "matches",
                        "type": "RuntimeError",
                        "message": "content validator failed",
                        "retryable": False,
                    },
                ],
                "history": None,
            },
        ),
        (
            "pace_alert",
            {
                "schema_version": 3,
                "command": "history",
                "status": "failed",
                "errors": ["matches [FRA-Ligue 1=1617]: matches retryable ids: 1076259"],
                "error_details": [
                    {
                        "scope": "FRA-Ligue 1=1617",
                        "entity": "matches",
                        "type": "RetryableWork",
                        "message": "matches retryable ids: 1076259",
                        "retryable": True,
                    }
                ],
                "history": {"pace": {"alert": True}},
            },
        ),
        (
            "worker_timeout",
            {
                "schema_version": 3,
                "command": "history",
                "status": "failed",
                "errors": ["matches [FRA-Ligue 1=1617]: matches retryable ids: 1076259"],
                "error_details": [
                    {
                        "scope": "FRA-Ligue 1=1617",
                        "entity": "matches",
                        "type": "RetryableWork",
                        "message": "matches retryable ids: 1076259",
                        "retryable": True,
                    }
                ],
                "history": {"workers": [{"worker": 0, "reason": "timeout", "attempted": 0}]},
            },
        ),
    ],
)
def test_backfill_chunk_on_failure_alerts_on_real_or_unknown_failures(
    backfill, monkeypatch, tmp_path, case, report
):
    sent = []
    monkeypatch.setattr(backfill, "telegram_on_failure", lambda ctx: sent.append(ctx))
    ts = f"20261224T000000_{case}"
    if report is not None:
        _write_backfill_report(tmp_path, monkeypatch, ts, report)
    ctx = {"ts_nodash": ts}
    backfill._backfill_chunk_on_failure(ctx)
    assert sent == [ctx]


def test_finalize_chunk_on_failure_suppresses_duplicate_when_producer_failed(
    backfill, monkeypatch
):
    sent = []
    monkeypatch.setattr(backfill, "telegram_on_failure", lambda ctx: sent.append(ctx))

    class _Run:
        def __init__(self, state):
            self._state = state

        def get_task_instance(self, task_id):
            assert task_id == "run_backfill_chunk"
            return Mock(state=self._state)

    ctx_failed = {"dag_run": _Run("failed")}
    backfill._finalize_chunk_on_failure(ctx_failed)
    assert sent == []

    ctx_success = {"dag_run": _Run("success")}
    backfill._finalize_chunk_on_failure(ctx_success)
    assert sent == [ctx_success]


# ------------------- retryable-only history chunks (F7) -------------------

_RETRYABLE_ONLY_FIXTURE = (
    __import__("pathlib").Path(__file__).parents[2]
    / "fixtures/whoscored/history_report_retryable_only.json"
)


def _non_retryable_variant():
    report = json.loads(_RETRYABLE_ONLY_FIXTURE.read_text(encoding="utf-8"))
    report["errors"].append("matches [WS-177-21=1617]: content validator failed")
    report["error_details"].append({
        "scope": "WS-177-21=1617", "entity": "matches", "type": "RuntimeError",
        "message": "content validator failed", "retryable": False,
    })
    return report


@pytest.mark.parametrize(
    ("runner_rc", "report", "expected_rc"),
    [
        (0, "clean", 0),
        (1, "retryable_only", 0),
        (1, "non_retryable", 1),
        (1, None, 1),
        (3, "retryable_only_source_unavailable", 1),
    ],
)
def test_backfill_chunk_exit_is_green_only_for_retryable_only_reports(
    monkeypatch, tmp_path, runner_rc, report, expected_rc
):
    # The rendered run_backfill_chunk command, run by bash against a stub
    # runner that writes the report and exits like the real one (rc=1 for a
    # production retryable-only report of 29.12).
    import os
    import shutil
    import subprocess
    from pathlib import Path

    root = tmp_path / "root"
    (root / "dags/scripts").mkdir(parents=True)
    repo = Path(__file__).parents[3]
    shutil.copy(
        repo / "dags/scripts/whoscored_history_report.py",
        root / "dags/scripts/whoscored_history_report.py",
    )
    reports = {
        "clean": {"schema_version": 3, "command": "history", "status": "success",
                  "errors": [], "history": {"attempted": 0}},
        "retryable_only": json.loads(_RETRYABLE_ONLY_FIXTURE.read_text(encoding="utf-8")),
        "non_retryable": _non_retryable_variant(),
        "retryable_only_source_unavailable": {
            **json.loads(_RETRYABLE_ONLY_FIXTURE.read_text(encoding="utf-8")),
            "source_unavailable": {"scope": "WS-177-21=1617", "message": "407"},
        },
    }
    body = "import sys\n"
    if report is not None:
        body += (
            "out = sys.argv[sys.argv.index('--output') + 1]\n"
            f"open(out, 'w').write({json.dumps(json.dumps(reports[report]))})\n"
        )
    body += f"sys.exit({runner_rc})\n"
    (root / "dags/scripts/run_whoscored_scraper.py").write_text(body, encoding="utf-8")

    monkeypatch.setenv("WHOSCORED_RUNTIME_ROOT", str(root))
    _reload("dag_backfill_whoscored")
    template = Environment().from_string(
        _bash("run_backfill_chunk")._init_kwargs["bash_command"]
    )
    ts = f"pytest{os.getpid()}{runner_rc}{report}"
    rendered = template.render(
        var={"value": {"whoscored_history_enabled": "true",
                       "whoscored_history_workers": "3"}},
        ts_nodash=ts,
    )
    python_dir = tmp_path / "bin"
    python_dir.mkdir()
    (python_dir / "python").symlink_to(sys.executable)
    try:
        done = subprocess.run(
            ["bash", "-c", rendered],
            env={"PATH": f"{python_dir}:/usr/bin:/bin"},
            capture_output=True,
            text=True,
            timeout=60,
        )
    finally:
        Path(f"/tmp/whoscored_backfill_{ts}.json").unlink(missing_ok=True)
    assert done.returncode == expected_rc, done.stderr


def test_history_finalize_accepts_production_retryable_only_report(backfill, tmp_path):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    report = json.loads(_RETRYABLE_ONLY_FIXTURE.read_text(encoding="utf-8"))
    context = _budget_context(tmp_path, report)
    context["dag_run"] = SimpleNamespace(
        get_task_instance=lambda task: SimpleNamespace(state="success")
    )
    context["ti"] = MagicMock()
    backfill.finalize_chunk(**context)
    context["ti"].xcom_push.assert_called_once()

    context = _budget_context(tmp_path, _non_retryable_variant())
    context["dag_run"] = SimpleNamespace(
        get_task_instance=lambda task: SimpleNamespace(state="success")
    )
    with pytest.raises(Exception, match="failed validation"):
        backfill.finalize_chunk(**context)
