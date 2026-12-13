"""Unit contracts for E3 historical Bronze prechecks."""

from __future__ import annotations

import importlib
import re
import sys


def _load_module():
    sys.modules.pop("dag_e3_backfill", None)
    sys.modules.pop("dags.dag_e3_backfill", None)
    return importlib.import_module("dag_e3_backfill")


def _compact(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def test_understat_precheck_uses_latest_exact_publication_batch():
    module = _load_module()

    sql = _compact(
        module._bronze_scope_count_sql(
            module._UNDERSTAT_SHOTS_TABLE,
            season_sql="2526",
            league_sql="ENG-Premier League",
        )
    )

    assert "iceberg.ops.understat_ingest_manifest_v1" in sql
    assert "contract_version = 'understat-bronze-v2'" in sql
    assert "PARTITION BY league, season" in sql
    assert "ORDER BY completed_at DESC, attempt_id DESC" in sql
    assert "WHERE rn = 1" in sql
    assert "m.status = 'complete'" in sql
    assert "s._batch_id = m.batch_id" in sql


def test_understat_precheck_preserves_only_pre_manifest_legacy_scope():
    module = _load_module()

    sql = _compact(
        module._bronze_scope_count_sql(
            module._UNDERSTAT_SHOTS_TABLE,
            season_sql="1415",
            league_sql="ENG-Premier League",
        )
    )

    assert "LEFT JOIN understat_manifest_latest m" in sql
    assert re.search(
        r"m\.league IS NULL OR \(m\.status = 'complete' "
        r"AND s\._batch_id = m\.batch_id\)",
        sql,
    )


def test_non_understat_precheck_keeps_plain_physical_scope_count():
    module = _load_module()

    sql = module._bronze_scope_count_sql(
        "iceberg.bronze.espn_lineup",
        season_sql="2526",
        league_sql="ENG-Premier League",
    )

    assert sql == (
        "SELECT COUNT(*) FROM iceberg.bronze.espn_lineup "
        "WHERE season = '2526' AND league = 'ENG-Premier League'"
    )
    assert "understat_ingest_manifest" not in sql


def test_backfill_dag_is_paused_upon_creation():
    module = _load_module()
    assert module.dag._dag_kwargs["is_paused_upon_creation"] is True


def test_fct_shot_backfill_refuses_when_required_silver_missing(monkeypatch):
    import pytest
    import utils.gold_tasks  # pre-import before patching utils.silver_tasks to avoid binding fake symbol
    import utils.silver_tasks
    from airflow.exceptions import AirflowException

    assert utils.gold_tasks.check_bronze_table_exists is utils.silver_tasks.check_bronze_table_exists
    module = _load_module()
    called = []

    monkeypatch.setattr(
        "utils.gold_tasks.run_gold_partition_insert_wrapped",
        lambda **kw: called.append(kw),
    )
    monkeypatch.setattr(
        "utils.silver_tasks.check_bronze_table_exists",
        lambda table_name, schema="bronze", **kw: table_name != "sofascore_shots",
    )

    with pytest.raises(AirflowException, match="sofascore_shots"):
        module._run_gold_partition(
            sql_file="dags/sql/gold/fct_shot.sql",
            table_name="fct_shot",
            params={"season": "2324", "league": "ENG-Premier League"},
        )

    assert called == []


def test_gold_backfill_checks_xref_and_spine_silver_inputs(monkeypatch):
    import pytest
    import utils.gold_tasks  # pre-import before patching utils.silver_tasks to avoid binding fake symbol
    import utils.silver_tasks
    from airflow.exceptions import AirflowException

    assert utils.gold_tasks.check_bronze_table_exists is utils.silver_tasks.check_bronze_table_exists
    module = _load_module()
    assert {
        "whoscored_events_spadl",
        "xref_match",
        "xref_team",
        "xref_player",
    } <= set(module.REQUIRED_SILVER_BY_GOLD_TABLE["fct_event"])
    assert {
        "understat_shots",
        "sofascore_shots",
        "fbref_match_enriched",
        "xref_team",
    } <= set(module.REQUIRED_SILVER_BY_GOLD_TABLE["fct_shot"])
    assert {
        "espn_lineup",
        "fbref_match_lineups",
        "sofascore_player_match_aggregate",
        "whoscored_lineup",
        "xref_match",
        "xref_team",
        "xref_player",
    } <= set(module.REQUIRED_SILVER_BY_GOLD_TABLE["fct_lineup"])

    called = []
    monkeypatch.setattr(
        "utils.gold_tasks.run_gold_partition_insert_wrapped",
        lambda **kw: called.append(kw),
    )
    monkeypatch.setattr(
        "utils.silver_tasks.check_bronze_table_exists",
        lambda table_name, schema="bronze", **kw: table_name != "xref_team",
    )

    with pytest.raises(AirflowException, match="xref_team"):
        module._run_gold_partition(
            sql_file="dags/sql/gold/fct_event.sql",
            table_name="fct_event",
            params={"season": "2324", "league": "ENG-Premier League"},
        )

    assert called == []


def test_validate_backfill_fails_closed_when_custom_error_check_crashes(monkeypatch):
    import pytest
    from airflow.exceptions import AirflowException
    from utils.data_quality import CheckResult

    module = _load_module()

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

        def summary(self):
            return "fake"

    monkeypatch.setattr("utils.e3_dq.build_per_season_e3_checks", lambda **kw: [])
    monkeypatch.setattr("utils.data_quality.run_checks", lambda *a, **kw: _FakeReport())
    monkeypatch.setattr("utils.alerts.telegram_dq_summary", lambda *a, **kw: None)
    monkeypatch.setattr(
        "utils.e3_dq.parity_check_event_counts_per_season",
        lambda **kw: (_ for _ in ()).throw(RuntimeError("Trino timeout")),
    )
    monkeypatch.setattr(
        "utils.e3_dq.completeness_check_events_per_season",
        lambda **kw: CheckResult(name="comp", kind="custom", severity="ERROR", passed=True),
    )

    with pytest.raises(AirflowException, match="E3.5 backfill DQ failed"):
        module._validate_backfill(
            params={"season": "2324", "league": "ENG-Premier League"}
        )
