"""Focused unit tests for ``dags/dag_ingest_whoscored.py``."""

from __future__ import annotations

import importlib
import sys
from datetime import timedelta

import pytest


def _reload_ingest_dag():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop("dag_ingest_whoscored", None)
    sys.modules.pop("dags.dag_ingest_whoscored", None)
    return importlib.import_module("dag_ingest_whoscored")


def _bash(task_id: str):
    from airflow.operators.bash import BashOperator

    return next(item for item in BashOperator._instances if item.task_id == task_id)


def _python(task_id: str):
    from airflow.operators.python import PythonOperator

    return next(item for item in PythonOperator._instances if item.task_id == task_id)


@pytest.fixture
def ingest_dag():
    return _reload_ingest_dag()


def test_discover_catalog_execution_timeout_is_four_hours(ingest_dag):
    discover = _bash("discover_catalog")
    assert discover._init_kwargs["execution_timeout"] == timedelta(hours=4)
    assert "--weekly-gate" in discover._init_kwargs["bash_command"]
    assert "run_whoscored_scraper.py discover" in discover._init_kwargs["bash_command"]


def test_ingest_matches_and_stages_timeouts_and_trigger_rules(ingest_dag):
    matches = _bash("ingest_matches")
    stages = _bash("ingest_stages")
    assert matches._init_kwargs["execution_timeout"] == timedelta(hours=8)
    assert stages._init_kwargs["execution_timeout"] == timedelta(hours=8)
    assert stages._init_kwargs["trigger_rule"] == "all_done"
    assert "--daily-part stages" in stages._init_kwargs["bash_command"]


def test_ingest_dag_schedule_and_priority_contract(ingest_dag):
    assert ingest_dag.dag.dag_id == "dag_ingest_whoscored"
    assert ingest_dag.dag.schedule == "0 10,22 * * *"
    assert ingest_dag.dag._dag_kwargs["max_active_runs"] == 1
    assert ingest_dag.dag._dag_kwargs["catchup"] is False
    for task in (
        _bash("discover_catalog"),
        _bash("ingest_matches"),
        _bash("ingest_stages"),
        _python("validate_data"),
        _python("validate_bronze_freshness"),
    ):
        assert task._init_kwargs["priority_weight"] == 100
        assert task._init_kwargs["weight_rule"] == "absolute"


def test_dq_trino_session_reuses_one_dq_budget_connection_lazily_and_closes(
    ingest_dag, monkeypatch
):
    from unittest.mock import patch

    events = []

    class FakeManager:
        def __init__(self, *, budget=None):
            events.append(("init", getattr(budget, "poll_interval", None)))
            self.queries = []

        def __enter__(self):
            events.append(("enter",))
            return self

        def execute_query(self, sql):
            self.queries.append(sql)
            events.append(("query", sql))
            if sql == "FAIL":
                raise RuntimeError("boom")
            return [(1,)]

        def __exit__(self, *_args):
            events.append(("exit",))

    with patch("scrapers.whoscored.trino.WhoScoredTrinoManager", FakeManager):
        # Unused session never opens a connection.
        with ingest_dag._dq_trino_session():
            pass
        assert events == []

        with ingest_dag._dq_trino_session():
            assert ingest_dag._trino_query("SELECT 1") == [(1,)]
            with pytest.raises(RuntimeError, match="boom"):
                ingest_dag._trino_query("FAIL")
            assert ingest_dag._trino_query("SELECT 2") == [(1,)]

    assert events == [
        ("init", 0),
        ("enter",),
        ("query", "SELECT 1"),
        ("query", "FAIL"),
        ("query", "SELECT 2"),
        ("exit",),
    ]


def test_ingest_profiles_weekly_task_contract_and_subprocess_argv(
    ingest_dag, monkeypatch, tmp_path
):
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from unittest.mock import patch

    profiles = _python("ingest_profiles")
    stages = _bash("ingest_stages")
    validate = _python("validate_data")
    freshness = _python("validate_bronze_freshness")
    assert profiles._init_kwargs["priority_weight"] == 100
    assert profiles._init_kwargs["trigger_rule"] == "all_done"
    assert profiles.upstream_task_ids == {"ingest_stages"}
    assert profiles.downstream_task_ids == set()
    assert stages.downstream_task_ids == {"ingest_profiles"}
    assert validate.downstream_task_ids == set()
    assert freshness.downstream_task_ids == set()

    out = tmp_path / "profiles.json"
    captured = {}

    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["shell"] = kwargs.get("shell", False)
        out.write_text('{"status":"success","rows":12}', encoding="utf-8")
        return SimpleNamespace(returncode=0)

    with patch.object(ingest_dag.subprocess, "run", fake_run):
        res = ingest_dag.ingest_weekly_profiles(
            data_interval_end=datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc),
            templates_dict={"result_path": str(out)},
        )
    assert res == {"status": "success", "rows": 12}
    assert captured["shell"] is False
    assert "--daily-part" in captured["cmd"] and "profiles" in captured["cmd"]
    assert "--weekly-gate" in captured["cmd"]
