"""Topology, pool, schedule, isolation, and v2-cleanup tests for ``dags/dag_transform_transfermarkt_silver.py`` (#2851)."""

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
CORE_SCHEMA_PATH = (
    REPO_ROOT / "configs" / "medallion" / "transfermarkt_silver" / "core_schema.yaml"
)


def _reload():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_transform_transfermarkt_silver", None)
    sys.modules.pop("dags.dag_transform_transfermarkt_silver", None)
    return importlib.import_module("dag_transform_transfermarkt_silver")


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


def test_dag_metadata_schedule_pool_and_paused_upon_creation():
    from utils.default_args import SILVER_ARGS
    from utils.silver_core_runner import SILVER_COMPUTE_POOL

    module = _reload()
    kwargs = module.dag._dag_kwargs

    assert module.dag.dag_id == "dag_transform_transfermarkt_silver"
    assert kwargs["default_args"] == {**SILVER_ARGS, "pool": SILVER_COMPUTE_POOL}
    assert kwargs["schedule"] == "45 6 * * *"
    assert kwargs["is_paused_upon_creation"] is True
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["max_active_tasks"] == 1

    # 45 6 * * * UTC = 09:45 MSK: strictly outside daily blackout (02:45-05:00 UTC)
    # and after morning TM ingest (04:00 UTC) & SofaScore/ClubElo Silver (06:15 UTC).
    minute_s, hour_s, *_ = kwargs["schedule"].split()
    assert (int(hour_s), int(minute_s)) == (6, 45)

    assert set(kwargs["params"]) == {"force_rebuild", "exclude_tables"}
    assert kwargs["params"]["force_rebuild"].default is False
    assert kwargs["params"]["exclude_tables"].default == []


def test_topology_runs_sixteen_transforms_before_reconcile():
    from utils.silver_core_runner import SILVER_COMPUTE_POOL
    from utils.transfermarkt_silver_tasks import TRANSFERMARKT_SILVER_TABLES

    schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
    declared_tables = list(schema["tables"].keys())

    module = _reload()
    tasks = _tasks()

    expected_transforms = {
        f"silver_transforms.{spec.task_id}" for spec in TRANSFERMARKT_SILVER_TABLES
    }
    assert len(expected_transforms) == 16
    assert [spec.table_name for spec in TRANSFERMARKT_SILVER_TABLES] == declared_tables

    assert set(tasks) == {
        *expected_transforms,
        "reconcile_transfermarkt_silver_with_bronze",
    }
    assert len(tasks) == 17

    reconcile = tasks["reconcile_transfermarkt_silver_with_bronze"]
    for spec in TRANSFERMARKT_SILVER_TABLES:
        task_id = f"silver_transforms.{spec.task_id}"
        task = tasks[task_id]
        assert task.python_callable is module.run_transfermarkt_silver_transform
        assert task.op_kwargs == {"table_name": spec.table_name}
        assert task._init_kwargs["pool"] == SILVER_COMPUTE_POOL
        assert task._init_kwargs["execution_timeout"] == timedelta(hours=1)
        assert task.upstream_task_ids == set()
        assert task.downstream_task_ids == {"reconcile_transfermarkt_silver_with_bronze"}
        assert (REPO_ROOT / spec.sql_file).is_file(), spec.sql_file
        assert spec.partition_columns == ()

    assert reconcile.python_callable is module.reconcile_transfermarkt_silver_with_bronze
    assert reconcile._init_kwargs["pool"] == SILVER_COMPUTE_POOL
    assert reconcile._init_kwargs["execution_timeout"] == timedelta(hours=1)
    assert reconcile.upstream_task_ids == expected_transforms
    assert reconcile.downstream_task_ids == set()


def test_dag_isolated_from_legacy_v2_slots_and_sealed_silver_tasks():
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
    for forbidden in (
        "silver_slots",
        "silver_reader_barrier",
        "transfermarkt_native_v2",
        "transfermarkt_approval",
        "transfermarkt_scope_planner",
        "transfermarkt_scope_state",
        "TriggerDagRunOperator",
    ):
        assert forbidden not in source, forbidden
    assert not any(
        mod == "utils.silver_tasks" or mod.endswith(".silver_tasks")
        for mod in imported_modules
    )


def test_obsolete_v2_silver_dag_tests_removed_and_live_bronze_preserved():
    assert not (REPO_ROOT / "tests" / "unit" / "dags" / "test_transfermarkt_native_v2_dag.py").exists()
    assert not (REPO_ROOT / "tests" / "unit" / "dags" / "test_transfermarkt_bronze_dq_gate.py").exists()

    # Live Bronze modules must stay importable after C4 Silver DAG replacement.
    for mod_name in (
        "utils.transfermarkt_native_v2",
        "utils.transfermarkt_approval",
        "utils.transfermarkt_scope_planner",
        "utils.transfermarkt_scope_state",
        "utils.transfermarkt_registry_publish",
        "utils.transfermarkt_bronze_dq",
    ):
        assert importlib.import_module(mod_name) is not None
