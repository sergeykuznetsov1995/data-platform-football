"""Regression suite for Silver/Gold runner, validation gate, and A/B slot guards."""

from __future__ import annotations

import importlib
import sys
from unittest.mock import MagicMock, patch

import pytest

pytestmark = pytest.mark.unit


def _reload_dag(module_name: str):
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop(module_name, None)
    sys.modules.pop(f"dags.{module_name}", None)
    return importlib.import_module(module_name)


def _tasks_by_id():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


# ---------------------------------------------------------------------------
# SGR-P0-02: No false-green trigger_rule='all_done' on Silver validation gates
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "dag_module",
    [
        "dag_transform_capology_silver",
        "dag_transform_sofifa_silver",
        "dag_transform_transfermarkt_silver",
    ],
)
def test_silver_validation_gates_use_all_success_trigger_rule(dag_module: str):
    _reload_dag(dag_module)
    tasks = _tasks_by_id()

    for gate_id in ("validate_silver", "validate_silver_quality"):
        assert gate_id in tasks, f"{gate_id} missing from {dag_module}"
        trigger_rule = tasks[gate_id]._init_kwargs.get("trigger_rule", "all_success")
        assert trigger_rule == "all_success", (
            f"{dag_module}.{gate_id} must not use {trigger_rule!r} (false-green risk)"
        )


# ---------------------------------------------------------------------------
# SGR-P0-03: dag_transform_e4 optional sofascore_player_ratings -> fct_match_rating
# ---------------------------------------------------------------------------


def test_e4_wires_sofascore_ratings_to_fct_match_rating_and_skips_cleanly(monkeypatch):
    from airflow.exceptions import AirflowSkipException

    e4 = _reload_dag("dag_transform_e4")
    tasks = _tasks_by_id()

    assert (
        "silver_e4.sofascore_player_ratings"
        in tasks["gold_e4.fct_match_rating"].upstream_task_ids
    )
    assert (
        "silver_e4.matchhistory_match_odds"
        in tasks["gold_e4.fct_match_odds"].upstream_task_ids
    )
    assert "gold_e4.fct_match_odds" in tasks["validate_e4"].upstream_task_ids
    assert (
        tasks["gold_e4.fct_match_rating"]._init_kwargs.get("trigger_rule")
        == "all_success"
    )
    assert (
        tasks["gold_e4.fct_match_odds"]._init_kwargs.get("trigger_rule")
        == "none_failed_min_one_success"
    )
    assert (
        tasks["validate_e4"]._init_kwargs.get("trigger_rule")
        == "none_failed_min_one_success"
    )

    # Defence-in-depth callable guard: missing silver.sofascore_player_ratings
    # raises AirflowSkipException instead of executing CTAS against missing table.
    monkeypatch.setattr(
        "utils.silver_tasks.check_bronze_table_exists",
        lambda table_name, schema="bronze", **kw: False,
    )
    with pytest.raises(AirflowSkipException, match="sofascore_player_ratings"):
        e4._run_gold_e4(
            sql_file="dags/sql/gold/fct_match_rating.sql",
            table_name="fct_match_rating",
        )


def test_e4_validate_omits_ratings_checks_only_when_optional_branch_absent(monkeypatch):
    e4 = _reload_dag("dag_transform_e4")
    captured_tables: list[str] = []

    class _FakeReport:
        results = []
        errors = []
        warnings = []
        passed = []

        @staticmethod
        def summary():
            return "ok"

    def fake_run_checks(checks, **kw):
        captured_tables.extend(
            chk.params.get("table") or chk.params.get("child") or ""
            for chk in checks
        )
        return _FakeReport()

    monkeypatch.setattr(
        "utils.silver_tasks.check_bronze_table_exists",
        lambda table_name, schema="bronze", **kw: False,
    )
    monkeypatch.setattr("utils.data_quality.run_checks", fake_run_checks)
    monkeypatch.setattr("utils.alerts.telegram_dq_summary", lambda *a, **kw: None)

    e4._validate_e4()
    assert any("matchhistory_match_odds" in t for t in captured_tables)
    assert not any("sofascore_player_ratings" in t for t in captured_tables)
    assert not any("fct_match_rating" in t for t in captured_tables)


# ---------------------------------------------------------------------------
# SGR-P1-04: dag_transform_e3 fail-closed on crashed ERROR DQ checks & staged partition insert
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "crashing_fn",
    ["parity_check_event_counts", "completeness_check_events"],
)
def test_e3_validate_fails_closed_when_custom_error_check_crashes(
    monkeypatch, crashing_fn: str
):
    from airflow.exceptions import AirflowException
    from utils.data_quality import CheckResult

    e3 = _reload_dag("dag_transform_e3")

    class _FakeReport:
        def __init__(self):
            self.results = []

        @property
        def errors(self):
            return [r for r in self.results if not r.passed and r.severity == "ERROR"]

        @property
        def warnings(self):
            return [r for r in self.results if not r.passed and r.severity == "WARNING"]

        @property
        def passed(self):
            return [r for r in self.results if r.passed]

        @staticmethod
        def summary():
            return "fake"

    ok_result = CheckResult(name="ok", kind="custom", severity="ERROR", passed=True)
    monkeypatch.setattr("utils.e3_dq.build_all_e3_checks", lambda: [])
    monkeypatch.setattr("utils.e3_dq.spadl_unknown_coverage_check", lambda: ok_result)
    monkeypatch.setattr("utils.e3_dq.parity_check_event_counts", lambda: ok_result)
    monkeypatch.setattr("utils.e3_dq.completeness_check_events", lambda: ok_result)
    monkeypatch.setattr(
        f"utils.e3_dq.{crashing_fn}",
        lambda: (_ for _ in ()).throw(RuntimeError("Trino query crashed")),
    )
    monkeypatch.setattr("utils.data_quality.run_checks", lambda *a, **kw: _FakeReport())
    monkeypatch.setattr("utils.alerts.telegram_dq_summary", lambda *a, **kw: None)

    with pytest.raises(AirflowException, match="E3 DQ failed"):
        e3._validate_e3()


def test_gold_partition_insert_stages_before_delete_and_cleans_stage_on_failure(tmp_path):
    import utils.gold_tasks as gt
    import utils.silver_tasks as st

    sql_file = tmp_path / "fct_shot.sql"
    sql_file.write_text("SELECT 'ENG-Premier League' AS league, '2324' AS season")

    conn = MagicMock()
    statements: list[str] = []

    def fake_execute(_conn, sql, fetch=False):
        statements.append(sql)
        if sql.startswith("SHOW TABLES FROM iceberg.gold"):
            return [["fct_shot"]]
        if sql.startswith("CREATE TABLE iceberg.gold.fct_shot__stage_"):
            raise RuntimeError("TABLE_NOT_FOUND: silver.understat_shots")
        return []

    with (
        patch.object(st, "_get_trino_connection", return_value=conn),
        patch.object(st, "_execute", side_effect=fake_execute),
        pytest.raises(RuntimeError, match="understat_shots"),
    ):
        gt.run_gold_partition_insert_wrapped(
            sql_file=str(sql_file),
            table_name="fct_shot",
            partition_values={"league": "ENG-Premier League", "season": "2324"},
        )

    assert not any(s.startswith("DELETE FROM iceberg.gold.fct_shot") for s in statements)
    assert any(
        s.startswith("DROP TABLE IF EXISTS iceberg.gold.fct_shot__stage_")
        for s in statements
    )


def test_partition_staged_runner_generates_unique_run_scoped_stage_names(tmp_path):
    import utils.silver_tasks as st

    sql_file = tmp_path / "spadl.sql"
    sql_file.write_text("SELECT league, season FROM src")
    version_sql = "SELECT batch_id FROM manifest ORDER BY batch_id"

    seen_stages: list[str] = []

    def run_once():
        conn = MagicMock()

        def fake_execute(_conn, sql, fetch=False):
            if sql.startswith("CREATE TABLE iceberg.silver.spadl__stage_"):
                seen_stages.append(sql.splitlines()[0].split()[-1])
                return None
            if sql == version_sql:
                return [("b1",)]
            if sql.startswith("SELECT league, season, COUNT(*)"):
                return [("ENG-Premier League", "2526", 1)]
            if sql.startswith("SELECT COUNT(*)"):
                return [[1]]
            return None

        with (
            patch.object(st, "_get_trino_connection", return_value=conn),
            patch.object(st, "_execute", side_effect=fake_execute),
        ):
            st.run_silver_transform_partition_staged(
                sql_file=str(sql_file),
                table_name="spadl",
                source_table="iceberg.bronze.events",
                source_version_sql=version_sql,
            )

    run_once()
    run_once()
    assert len(seen_stages) == 2
    assert seen_stages[0] != seen_stages[1]


# ---------------------------------------------------------------------------
# SGR-P1-01 & SGR-P1-02: Transfermarkt native v2 CAS actor check, compensation & connect()
# ---------------------------------------------------------------------------


def test_tm_v2_connect_sets_timeout_and_disables_dynamic_filtering(monkeypatch):
    import trino
    from utils import transfermarkt_native_v2 as tm_v2

    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    monkeypatch.delenv("TRINO_REQUEST_TIMEOUT", raising=False)
    captured = {}
    fake_conn = MagicMock()

    monkeypatch.setattr(
        trino.dbapi,
        "connect",
        lambda **kw: captured.update(kw) or fake_conn,
    )

    conn = tm_v2.connect()
    assert conn is fake_conn
    assert captured["request_timeout"] == 300.0
    assert captured["session_properties"] == {"enable_dynamic_filtering": "false"}

    captured.clear()
    tm_v2.connect(request_timeout=120.0, session_properties={"query_max_memory": "2GB"})
    assert captured["request_timeout"] == 120.0
    assert captured["session_properties"] == {
        "enable_dynamic_filtering": "false",
        "query_max_memory": "2GB",
    }


def test_tm_v2_transition_compensates_on_reread_even_when_trino_affected_count_missing(
    monkeypatch,
):
    from utils import transfermarkt_native_v2 as tm_v2

    scope_set = "a" * 64
    before = tm_v2.ReaderState(
        exists=True,
        active_version="legacy",
        active_slot=None,
        revision=1,
        updated_by="bootstrap",
    )
    committed = tm_v2.ReaderState(
        exists=True,
        active_version="v2",
        approved_cycle_id="cycle",
        approved_league="ENG-Premier League",
        approved_season=2025,
        approved_model_revision=1,
        approved_scope_set_id=scope_set,
        active_slot="a",
        revision=2,
        updated_by="operator",
    )
    restored = tm_v2.ReaderState(
        exists=True,
        active_version="legacy",
        active_slot=None,
        revision=3,
        updated_by="operator",
    )
    states = iter((before, committed, committed, restored))
    executed_sql: list[str] = []

    monkeypatch.setattr(tm_v2, "read_reader_state", lambda *a, **kw: next(states))
    monkeypatch.setattr(tm_v2, "verify_reader_views", lambda *a, **kw: {"passed": True})
    monkeypatch.setattr(
        tm_v2,
        "readiness",
        lambda *a, **kw: {"ready": True, "scope_set_id": scope_set},
    )
    # _drain returns [] (unreliable/missing Trino UPDATE row count), yet
    # STATE_TABLE re-read proves our UPDATE committed (revision=2, updated_by='operator').
    monkeypatch.setattr(tm_v2, "_drain", lambda _cur, sql: executed_sql.append(sql) or [])

    with pytest.raises(tm_v2.RevisionConflict):
        tm_v2._apply_transition(
            object(),
            action="cutover",
            cycle_id="cycle",
            league="ENG-Premier League",
            season=2025,
            expected_revision=1,
            actor="operator",
            reason="test",
            report={"ready": True, "scope_set_id": scope_set},
            apply=True,
            quiesced=True,
        )

    assert any(
        sql.startswith(f"UPDATE {tm_v2.STATE_TABLE}") and "AND revision = 2" in sql
        for sql in executed_sql
    )
    assert any("'compensated'" in sql for sql in executed_sql)


def test_tm_v2_transition_rejects_foreign_actor_without_compensating_their_state(
    monkeypatch,
):
    from utils import transfermarkt_native_v2 as tm_v2

    scope_set = "b" * 64
    before = tm_v2.ReaderState(exists=True, revision=1, updated_by="bootstrap")
    foreign_after = tm_v2.ReaderState(
        exists=True,
        active_version="v2",
        approved_cycle_id="cycle",
        approved_league="ENG-Premier League",
        approved_season=2025,
        approved_model_revision=1,
        approved_scope_set_id=scope_set,
        active_slot="a",
        revision=2,
        updated_by="foreign-operator",
    )
    states = iter((before, foreign_after, foreign_after))
    executed_sql: list[str] = []

    monkeypatch.setattr(tm_v2, "read_reader_state", lambda *a, **kw: next(states))
    monkeypatch.setattr(tm_v2, "verify_reader_views", lambda *a, **kw: {"passed": True})
    monkeypatch.setattr(
        tm_v2,
        "readiness",
        lambda *a, **kw: {"ready": True, "scope_set_id": scope_set},
    )
    monkeypatch.setattr(
        tm_v2,
        "_drain",
        lambda _cur, sql: executed_sql.append(sql) or [(1,)],
    )

    with pytest.raises(tm_v2.RevisionConflict):
        tm_v2._apply_transition(
            object(),
            action="cutover",
            cycle_id="cycle",
            league="ENG-Premier League",
            season=2025,
            expected_revision=1,
            actor="our-operator",
            reason="test",
            report={"ready": True, "scope_set_id": scope_set},
            apply=True,
            quiesced=True,
        )

    # Foreign actor's revision=2 must NOT be rolled back by our failed CAS.
    assert not any(
        sql.startswith(f"UPDATE {tm_v2.STATE_TABLE}") and "AND revision = 2" in sql
        for sql in executed_sql
    )


# ---------------------------------------------------------------------------
# SGR-P1-05: data_quality._get_conn & maintenance_tasks staging table filter
# ---------------------------------------------------------------------------


def test_data_quality_get_conn_configures_timeout_and_disables_dynamic_filtering(
    monkeypatch,
):
    import utils.data_quality as dq

    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    monkeypatch.delenv("TRINO_REQUEST_TIMEOUT", raising=False)
    captured = {}
    fake_conn = MagicMock()

    with patch.object(
        dq.trino_lib.dbapi,
        "connect",
        side_effect=lambda **kw: captured.update(kw) or fake_conn,
    ):
        conn = dq._get_conn()

    assert conn is fake_conn
    assert captured["request_timeout"] == 300.0
    assert captured["session_properties"] == {"enable_dynamic_filtering": "false"}


def test_maintenance_skips_silver_and_tm_transient_staging_tables(monkeypatch):
    import utils.maintenance_tasks as maintenance

    class _Conn:
        def close(self):
            pass

    monkeypatch.setattr(maintenance, "_connect", lambda: _Conn())
    monkeypatch.setattr(
        maintenance,
        "_list_tables",
        lambda _conn, _schema: [
            "fbref_player_season_profile",
            "whoscored_events_spadl__stage_deadbeef",
            "whoscored_events_spadl_stage",
            "transfermarkt_players__publish_1234abcd",
            "espn_match__stg_abc123",
            "whoscored_player_stage_stats",
        ],
    )
    retained: list[str] = []
    monkeypatch.setattr(
        maintenance,
        "_maintain_one",
        lambda _conn, fq, _ret: retained.append(fq) or {},
    )

    result = maintenance.maintain_iceberg_tables(
        schemas=("silver",),
        compact_live_files=False,
    )

    assert retained == [
        'iceberg."silver"."fbref_player_season_profile"',
        'iceberg."silver"."whoscored_player_stage_stats"',
    ]
    assert result["tables_processed"] == 2
    assert result["retention_tables_succeeded"] == 2
    assert result["failures"] == []


# ---------------------------------------------------------------------------
# Cross-PR WT3 DQ gate sync: Capology historical seasons & E4 DECIMAL(10,3) odds
# ---------------------------------------------------------------------------


def test_capology_silver_dq_allows_historical_seasons_and_multi_league_transfers(
    monkeypatch,
):
    capology = _reload_dag("dag_transform_capology_silver")
    captured_checks = []

    class _FakeReport:
        results = []
        errors = []
        warnings = []
        passed = []

        @staticmethod
        def summary():
            return "ok"

    monkeypatch.setattr(
        "utils.data_quality.run_checks",
        lambda checks, **kw: captured_checks.extend(checks) or _FakeReport(),
    )
    monkeypatch.setattr("utils.alerts.telegram_dq_summary", lambda *a, **kw: None)

    capology._validate_silver_quality()

    salary_no_nulls = next(
        c
        for c in captured_checks
        if c.kind == "no_nulls"
        and c.params.get("table") == "silver.capology_player_salaries"
    )
    assert salary_no_nulls.params["cols"] == ["player_slug", "league", "season"]
    assert "weekly_gross_gbp" not in salary_no_nulls.params["cols"]

    canonical_dedup = next(
        c
        for c in captured_checks
        if c.kind == "no_duplicates"
        and c.params.get("table") == "silver.capology_player_salaries"
        and "canonical_id" in c.params.get("pk", [])
    )
    assert canonical_dedup.params["pk"] == ["canonical_id", "league", "season"]
    assert canonical_dedup.params["where"] == "canonical_id IS NOT NULL"

    coverage_chk = next(
        c
        for c in captured_checks
        if c.kind == "coverage"
        and c.name == "canonical_coverage[silver.capology_player_salaries]"
    )
    assert (
        coverage_chk.params["where"]
        == "(league, season) IN (SELECT DISTINCT league, season "
        "FROM iceberg.silver.xref_player WHERE source = 'capology')"
    )


def test_e4_fct_match_odds_value_range_supports_decimal_10_3_longshots():
    from utils.e4_dq import build_gold_e4_checks

    odds_ranges = {
        c.params["column"]: c.params
        for c in build_gold_e4_checks()
        if c.kind == "value_range"
        and c.params.get("table") == "iceberg.gold.fct_match_odds"
    }
    assert set(odds_ranges) == {"odds_home", "odds_draw", "odds_away"}
    for col, params in odds_ranges.items():
        assert params["min"] == 1.01, col
        assert params["max"] == 100000.0, col
