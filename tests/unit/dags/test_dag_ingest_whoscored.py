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
