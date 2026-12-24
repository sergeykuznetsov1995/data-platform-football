"""Topology and schedule contract tests for ``dags/dag_transform_espn_silver.py`` (#2706)."""

from __future__ import annotations

import ast
import importlib
import sys
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = REPO_ROOT / "configs" / "medallion" / "espn_silver" / "core_schema.yaml"


def _reload():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_transform_espn_silver", None)
    sys.modules.pop("dags.dag_transform_espn_silver", None)
    return importlib.import_module("dag_transform_espn_silver")


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


def test_dag_metadata_schedule_and_paused_until_c5():
    from utils.default_args import SILVER_ARGS

    module = _reload()
    kwargs = module.dag._dag_kwargs

    assert module.dag.dag_id == "dag_transform_espn_silver"
    assert kwargs["default_args"] == SILVER_ARGS
    assert kwargs["schedule"] == "53 5 * * *"
    assert kwargs["is_paused_upon_creation"] is True
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["max_active_tasks"] == 1

    # 53 5 * * * UTC = 08:53 MSK: strictly outside 03:00–05:00 MSK (00:00–02:00 UTC)
    # compaction, 03:00–05:00 UTC Iceberg maintenance, and in the quiet :51–:07
    # window after hourly :07 dag_espn_history ticks finish.
    minute_s, hour_s, *_ = kwargs["schedule"].split()
    utc_hour = int(hour_s)
    msk_hour = (utc_hour + 3) % 24
    assert not (3 <= msk_hour < 5)
    assert not (3 <= utc_hour < 5)
    assert int(minute_s) == 53

    assert set(kwargs["params"]) == {
        "competitions",
        "season_years",
        "max_partitions_per_batch",
        "full_rebuild",
    }
    assert kwargs["params"]["competitions"].default == []
    assert kwargs["params"]["season_years"].default == []
    assert kwargs["params"]["max_partitions_per_batch"].default == 20
    assert kwargs["params"]["full_rebuild"].default is False


def test_topology_runs_seven_transforms_before_reconcile():
    from utils.espn_silver_tasks import ESPN_SILVER_TABLES

    schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
    declared_tables = list(schema["tables"].keys())

    module = _reload()
    tasks = _tasks()

    expected_transforms = {
        f"silver_transforms.{spec.task_id}" for spec in ESPN_SILVER_TABLES
    }
    assert len(expected_transforms) == 7
    assert [spec.table_name for spec in ESPN_SILVER_TABLES] == declared_tables

    assert set(tasks) == {
        *expected_transforms,
        "reconcile_espn_silver_with_bronze",
    }
    assert len(tasks) == 8

    reconcile = tasks["reconcile_espn_silver_with_bronze"]

    for spec in ESPN_SILVER_TABLES:
        task_id = f"silver_transforms.{spec.task_id}"
        task = tasks[task_id]
        assert task.python_callable is module.run_espn_silver_transform
        assert task.op_kwargs == {"table_name": spec.table_name}
        assert task.upstream_task_ids == set()
        assert task.downstream_task_ids == {"reconcile_espn_silver_with_bronze"}
        assert task._init_kwargs["execution_timeout"] == timedelta(hours=2)
        assert (REPO_ROOT / spec.sql_file).is_file(), spec.sql_file

    assert reconcile.python_callable is module.reconcile_espn_silver_with_bronze
    assert reconcile.upstream_task_ids == expected_transforms
    assert reconcile.downstream_task_ids == set()
    assert reconcile._init_kwargs["execution_timeout"] == timedelta(minutes=30)


def test_dag_isolated_from_ab_slots_and_sealed_silver_tasks():
    module = _reload()
    source = Path(module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported_modules = [
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    ]
    imported_modules.extend(
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    )
    assert "silver_slots" not in source
    assert "silver_reader_barrier" not in source
    assert "TriggerDagRunOperator" not in source
    assert not any(
        mod == "utils.silver_tasks" or mod.endswith(".silver_tasks")
        for mod in imported_modules
    )
