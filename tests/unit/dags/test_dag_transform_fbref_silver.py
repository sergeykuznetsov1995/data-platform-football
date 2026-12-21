"""Topology and schedule contract tests for ``dags/dag_transform_fbref_silver.py`` (#2716)."""

from __future__ import annotations

import importlib
import sys
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = REPO_ROOT / "configs" / "medallion" / "fbref_silver" / "core_schema.yaml"


def _reload():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_transform_fbref_silver", None)
    sys.modules.pop("dags.dag_transform_fbref_silver", None)
    return importlib.import_module("dag_transform_fbref_silver")


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


def test_dag_metadata_schedule_and_paused_until_c5():
    from utils.default_args import SILVER_ARGS

    module = _reload()
    kwargs = module.dag._dag_kwargs

    assert module.dag.dag_id == "dag_transform_fbref_silver"
    assert kwargs["default_args"] == SILVER_ARGS
    assert kwargs["schedule"] == "0 4 * * *"
    assert kwargs["is_paused_upon_creation"] is True
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["max_active_tasks"] == 1

    # Schedule must sit in the quiet window: outside 03:00-05:00 MSK (00:00-02:00 UTC)
    # compaction, after daily Iceberg maintenance (03:00-03:30 UTC), and before
    # morning dag_ingest_fbref (06:00 UTC).
    minute_s, hour_s, *_ = kwargs["schedule"].split()
    utc_hour = int(hour_s)
    msk_hour = (utc_hour + 3) % 24
    assert not (3 <= msk_hour < 5)
    assert utc_hour == 4
    assert utc_hour < 6
    assert int(minute_s) == 0

    assert set(kwargs["params"]) == {"force_rebuild", "allow_shrink", "season_slugs"}
    assert kwargs["params"]["force_rebuild"].default is False
    assert kwargs["params"]["allow_shrink"].default is False
    assert kwargs["params"]["season_slugs"].default == []


def test_topology_gates_nineteen_transforms_before_reconcile_and_revision_log():
    from airflow.operators.python import ShortCircuitOperator
    from utils.fbref_silver_tasks import FBREF_SILVER_TABLES

    schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
    declared_tables = list(schema["tables"].keys())

    module = _reload()
    tasks = _tasks()

    expected_transforms = {f"silver_transforms.{spec.task_id}" for spec in FBREF_SILVER_TABLES}
    assert len(expected_transforms) == 19
    assert [spec.table_name for spec in FBREF_SILVER_TABLES] == declared_tables

    assert set(tasks) == {
        "check_fbref_bronze_ready",
        *expected_transforms,
        "reconcile_fbref_silver_with_bronze",
        "record_fbref_revision_log",
    }
    assert len(tasks) == 22

    gate = tasks["check_fbref_bronze_ready"]
    reconcile = tasks["reconcile_fbref_silver_with_bronze"]
    revision_log = tasks["record_fbref_revision_log"]

    assert isinstance(gate, ShortCircuitOperator)
    assert gate.python_callable is module.check_fbref_bronze_ready
    assert gate.upstream_task_ids == set()
    assert gate.downstream_task_ids == expected_transforms
    assert "ignore_downstream_trigger_rules" not in gate._init_kwargs

    for spec in FBREF_SILVER_TABLES:
        task_id = f"silver_transforms.{spec.task_id}"
        task = tasks[task_id]
        assert task.python_callable is module.run_fbref_silver_transform
        assert task.op_kwargs == {"table_name": spec.table_name}
        assert task.upstream_task_ids == {"check_fbref_bronze_ready"}
        assert task.downstream_task_ids == {"reconcile_fbref_silver_with_bronze"}
        assert (REPO_ROOT / spec.sql_file).is_file(), spec.sql_file
        if spec.partitioning:
            assert task._init_kwargs["execution_timeout"] == timedelta(hours=2)
        else:
            assert "execution_timeout" not in task._init_kwargs

    assert reconcile.python_callable is module.reconcile_fbref_silver_with_bronze
    assert reconcile.upstream_task_ids == expected_transforms
    assert reconcile.downstream_task_ids == {"record_fbref_revision_log"}

    assert revision_log.python_callable is module.record_fbref_revision_log
    assert revision_log.upstream_task_ids == {"reconcile_fbref_silver_with_bronze"}
    assert revision_log.downstream_task_ids == set()


def test_dag_isolated_from_ab_slots_and_sealed_silver_tasks():
    import ast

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
