"""Topology, pool, schedule, and isolation tests for ``dags/dag_transform_whoscored_silver.py`` (#2867)."""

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
    REPO_ROOT / "configs" / "medallion" / "whoscored_silver" / "core_schema.yaml"
)


def _reload():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_transform_whoscored_silver", None)
    sys.modules.pop("dags.dag_transform_whoscored_silver", None)
    return importlib.import_module("dag_transform_whoscored_silver")


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


def test_dag_metadata_schedule_pool_and_paused_until_c5():
    from utils.default_args import SILVER_ARGS
    from utils.silver_core_runner import SILVER_COMPUTE_POOL

    module = _reload()
    kwargs = module.dag._dag_kwargs

    assert module.dag.dag_id == "dag_transform_whoscored_silver"
    assert kwargs["default_args"] == {**SILVER_ARGS, "pool": SILVER_COMPUTE_POOL}
    assert kwargs["schedule"] == "45 7 * * *"
    assert kwargs["is_paused_upon_creation"] is True
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["max_active_tasks"] == 1

    # 45 7 * * * UTC = 10:45 MSK: outside daily blackout (02:45-05:00 UTC)
    # and outside dag_ingest_whoscored (10:00 / 22:00 UTC).
    minute_s, hour_s, *_ = kwargs["schedule"].split()
    assert (int(hour_s), int(minute_s)) == (7, 45)

    assert set(kwargs["params"]) == {
        "leagues",
        "seasons",
        "max_partitions_per_batch",
        "force_rebuild",
        "allow_shrink",
        "use_game_id_buckets",
    }
    assert kwargs["params"]["leagues"].default == []
    assert kwargs["params"]["seasons"].default == []
    assert kwargs["params"]["max_partitions_per_batch"].default == 20
    assert kwargs["params"]["force_rebuild"].default is False
    assert kwargs["params"]["allow_shrink"].default is False
    assert kwargs["params"]["use_game_id_buckets"].default is False


def test_topology_runs_slice_before_twenty_two_transforms_reconcile_and_revision_log():
    from utils.silver_core_runner import SILVER_COMPUTE_POOL
    from utils.whoscored_silver_tasks import HEAVY_SILVER_TABLES, WHOSCORED_SILVER_TABLES

    schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
    declared_tables = list(schema["tables"].keys())

    module = _reload()
    tasks = _tasks()

    expected_transforms = {
        f"silver_transforms.{spec.task_id}" for spec in WHOSCORED_SILVER_TABLES
    }
    assert len(expected_transforms) == 22
    assert [spec.table_name for spec in WHOSCORED_SILVER_TABLES] == declared_tables

    assert set(tasks) == {
        "prepare_ws2_batch_slice",
        *expected_transforms,
        "reconcile_whoscored_silver_with_bronze",
        "record_whoscored_revision_log",
    }
    assert len(tasks) == 25

    slice_task = tasks["prepare_ws2_batch_slice"]
    reconcile = tasks["reconcile_whoscored_silver_with_bronze"]
    revision_log = tasks["record_whoscored_revision_log"]

    assert slice_task.python_callable is module.prepare_ws2_batch_slice
    assert slice_task._init_kwargs["pool"] == SILVER_COMPUTE_POOL
    assert slice_task._init_kwargs["execution_timeout"] == timedelta(minutes=30)
    assert slice_task.upstream_task_ids == set()
    assert slice_task.downstream_task_ids == expected_transforms

    for spec in WHOSCORED_SILVER_TABLES:
        task_id = f"silver_transforms.{spec.task_id}"
        task = tasks[task_id]
        assert task.python_callable is module.run_whoscored_silver_transform
        assert task.op_kwargs == {"table_name": spec.table_name}
        assert task._init_kwargs["pool"] == SILVER_COMPUTE_POOL
        assert task.upstream_task_ids == {"prepare_ws2_batch_slice"}
        assert task.downstream_task_ids == {"reconcile_whoscored_silver_with_bronze"}
        assert (REPO_ROOT / spec.sql_file).is_file(), spec.sql_file
        if not spec.partition_columns:
            expected_timeout = timedelta(hours=1)
        elif spec.table_name in HEAVY_SILVER_TABLES:
            expected_timeout = timedelta(hours=4)
        else:
            expected_timeout = timedelta(hours=3)
        assert task._init_kwargs["execution_timeout"] == expected_timeout

    assert reconcile.python_callable is module.reconcile_whoscored_silver_with_bronze
    assert reconcile._init_kwargs["pool"] == SILVER_COMPUTE_POOL
    assert reconcile._init_kwargs["execution_timeout"] == timedelta(hours=2)
    assert reconcile.upstream_task_ids == expected_transforms
    assert reconcile.downstream_task_ids == {"record_whoscored_revision_log"}

    assert revision_log.python_callable is module.record_whoscored_revision_log
    assert revision_log._init_kwargs["pool"] == SILVER_COMPUTE_POOL
    assert revision_log._init_kwargs["execution_timeout"] == timedelta(minutes=30)
    assert revision_log.upstream_task_ids == {"reconcile_whoscored_silver_with_bronze"}
    assert revision_log.downstream_task_ids == set()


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
