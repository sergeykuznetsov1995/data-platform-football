"""Unit tests for dag_transform_e3 graceful-degrade of optional Bronze (#812).

bronze.sofascore_venue is optional (#753) — when absent, the silver_e3
`sofascore_venue` build must fall back to an empty-schema SQL instead of
failing on TABLE_NOT_FOUND, which previously cascaded to the whole Gold layer
(gold_e3 here AND dag_transform_fbref_gold's dim_venue).

Airflow is stubbed by tests/unit/dags/conftest.py. `_run_silver_e3` does a
lazy `from utils.silver_tasks import ...`, so we inject a fake module to spy on
which SQL file actually reaches run_silver_transform.
"""
from __future__ import annotations

import importlib
import sys
import types

import pytest


def _reload_e3():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_transform_e3", None)
    sys.modules.pop("dags.dag_transform_e3", None)
    return importlib.import_module("dag_transform_e3")


@pytest.fixture
def e3():
    return _reload_e3()


def _fake_silver_tasks(bronze_exists: bool, calls: list):
    """Fake utils.silver_tasks capturing the sql_file run_silver_transform gets."""
    mod = types.ModuleType("utils.silver_tasks")

    def check_bronze_table_exists(table_name, schema="bronze", **kw):
        return bronze_exists

    def run_silver_transform(sql_file, table_name, schema="silver", **kw):
        calls.append(sql_file)
        return {"rows": 0, "table": f"iceberg.{schema}.{table_name}"}

    mod.check_bronze_table_exists = check_bronze_table_exists
    mod.run_silver_transform = run_silver_transform
    return mod


class TestVenueFallbackConfig:
    def test_legacy_sofascore_silver_transforms_and_fallback_removed(self, e3):
        from airflow.operators.python import PythonOperator

        assert "sofascore_venue" not in e3.SILVER_E3_FALLBACKS
        silver_tables = [t for _tid, _sql, t in e3.SILVER_E3_TRANSFORMS]
        for retired in (
            "sofascore_player_season_aggregate",
            "sofascore_player_match_aggregate",
            "sofascore_player_profile",
            "sofascore_team_match",
            "sofascore_shots",
            "sofascore_league_table",
            "sofascore_venue",
        ):
            assert retired not in silver_tables
        task_ids = {op.task_id for op in PythonOperator._instances}
        assert not any(tid.startswith("silver_e3.sofascore_") for tid in task_ids)

    def test_legacy_whoscored_silver_transforms_and_staging_removed(self, e3):
        from airflow.operators.python import PythonOperator

        assert e3.SILVER_E3_PARTITION_STAGED == {}
        assert e3.SILVER_E3_TASK_OVERRIDES == {}
        assert not hasattr(e3, "WHOSCORED_EVENTS_SOURCE_VERSION_SQL")

        silver_tables = [t for _tid, _sql, t in e3.SILVER_E3_TRANSFORMS]
        for retired in (
            "whoscored_events_spadl",
            "whoscored_lineup",
            "whoscored_player_season_aggregate",
            "whoscored_player_match_aggregate",
            "whoscored_team_match",
        ):
            assert retired not in silver_tables
        task_ids = {op.task_id for op in PythonOperator._instances}
        assert not any(tid.startswith("silver_e3.whoscored_") for tid in task_ids)

    def test_legacy_espn_silver_transforms_removed(self, e3):
        from airflow.operators.python import PythonOperator

        silver_tables = [t for _tid, _sql, t in e3.SILVER_E3_TRANSFORMS]
        assert "espn_lineup" not in silver_tables
        assert "espn_matchsheet" not in silver_tables

        task_ids = {op.task_id for op in PythonOperator._instances}
        assert "silver_e3.espn_lineup" not in task_ids
        assert "silver_e3.espn_matchsheet" not in task_ids

        next_after_us_season = next(
            op for op in PythonOperator._instances
            if op.task_id == "silver_e3.understat_player_match_aggregate"
        )
        assert (
            "silver_e3.understat_player_season_aggregate"
            in next_after_us_season.upstream_task_ids
        )


class TestRunSilverE3GracefulDegrade:
    def test_missing_bronze_uses_fallback_sql(self, e3, monkeypatch):
        calls = []
        monkeypatch.setitem(
            sys.modules, "utils.silver_tasks",
            _fake_silver_tasks(bronze_exists=False, calls=calls),
        )
        e3._run_silver_e3(
            sql_file="dags/sql/silver/sofascore_venue.sql",
            table_name="sofascore_venue",
            require_bronze=["sofascore_venue"],
            fallback_sql_file="dags/sql/silver/sofascore_venue_empty.sql",
        )
        assert calls == ["dags/sql/silver/sofascore_venue_empty.sql"]

    def test_present_bronze_uses_real_sql(self, e3, monkeypatch):
        calls = []
        monkeypatch.setitem(
            sys.modules, "utils.silver_tasks",
            _fake_silver_tasks(bronze_exists=True, calls=calls),
        )
        e3._run_silver_e3(
            sql_file="dags/sql/silver/sofascore_venue.sql",
            table_name="sofascore_venue",
            require_bronze=["sofascore_venue"],
            fallback_sql_file="dags/sql/silver/sofascore_venue_empty.sql",
        )
        assert calls == ["dags/sql/silver/sofascore_venue.sql"]

    def test_table_without_fallback_runs_its_own_sql(self, e3, monkeypatch):
        # A normal silver table (no require_bronze) must run unchanged even if
        # the bronze-exists probe would say False.
        calls = []
        monkeypatch.setitem(
            sys.modules, "utils.silver_tasks",
            _fake_silver_tasks(bronze_exists=False, calls=calls),
        )
        e3._run_silver_e3(
            sql_file="dags/sql/silver/understat_team_match.sql",
            table_name="understat_team_match",
        )
        assert calls == ["dags/sql/silver/understat_team_match.sql"]

    def test_spadl_routes_only_to_partition_staged_runner(self, e3, monkeypatch):
        regular_calls = []
        staged_calls = []
        fake = _fake_silver_tasks(bronze_exists=True, calls=regular_calls)

        def run_staged(
            sql_file,
            table_name,
            source_table,
            source_version_sql,
            schema="silver",
            **kw,
        ):
            staged_calls.append((
                sql_file,
                table_name,
                source_table,
                source_version_sql,
                schema,
            ))
            return {"rows": 28, "table": f"iceberg.{schema}.{table_name}"}

        fake.run_silver_transform_partition_staged = run_staged
        monkeypatch.setitem(sys.modules, "utils.silver_tasks", fake)

        result = e3._run_silver_e3(
            sql_file="dags/sql/silver/synthetic_large.sql",
            table_name="synthetic_large",
            partition_source_table="iceberg.bronze.synthetic_large_current",
            source_version_sql="SELECT 1",
        )

        assert regular_calls == []
        assert staged_calls == [(
            "dags/sql/silver/synthetic_large.sql",
            "synthetic_large",
            "iceberg.bronze.synthetic_large_current",
            "SELECT 1",
            "silver",
        )]
        assert result["rows"] == 28

    def test_partition_staged_route_requires_source_version(self, e3, monkeypatch):
        fake = _fake_silver_tasks(bronze_exists=True, calls=[])
        fake.run_silver_transform_partition_staged = lambda **kw: None
        monkeypatch.setitem(sys.modules, "utils.silver_tasks", fake)

        with pytest.raises(ValueError, match="requires source_version_sql"):
            e3._run_silver_e3(
                sql_file="dags/sql/silver/synthetic_large.sql",
                table_name="synthetic_large",
                partition_source_table="iceberg.bronze.synthetic_large_current",
            )
