"""Topology and schedule contract tests for ``dags/dag_transform_clubelo_silver.py`` (#2044)."""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]


def _reload():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_transform_clubelo_silver", None)
    sys.modules.pop("dags.dag_transform_clubelo_silver", None)
    return importlib.import_module("dag_transform_clubelo_silver")


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


def test_dag_metadata_schedule_and_paused_until_c5():
    from utils.default_args import SILVER_ARGS

    module = _reload()
    kwargs = module.dag._dag_kwargs

    assert module.dag.dag_id == "dag_transform_clubelo_silver"
    assert kwargs["default_args"] == SILVER_ARGS
    assert kwargs["schedule"] == "15 6 * * *"
    assert kwargs["is_paused_upon_creation"] is True
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["max_active_tasks"] == 1

    # Verify schedule is strictly outside the 03:00–05:00 MSK (00:00–02:00 UTC)
    # compaction window and 03:00–05:00 UTC daily Iceberg maintenance window.
    minute_s, hour_s, *_ = kwargs["schedule"].split()
    utc_hour = int(hour_s)
    msk_hour = (utc_hour + 3) % 24
    assert not (3 <= msk_hour < 5)
    assert not (3 <= utc_hour < 5)
    assert int(minute_s) == 15

    assert set(kwargs["params"]) == {"force_rebuild", "max_rating_age_days"}
    assert kwargs["params"]["force_rebuild"].default is False
    assert kwargs["params"]["max_rating_age_days"].default == 1


def test_topology_gates_six_transforms_before_reconciliation():
    from airflow.operators.python import ShortCircuitOperator

    module = _reload()
    tasks = _tasks()

    expected_transforms = {
        "silver_transforms.club_rating_daily",
        "silver_transforms.club",
        "silver_transforms.club_elo_history",
        "silver_transforms.club_match",
        "silver_transforms.result",
        "silver_transforms.fixture",
    }

    assert set(tasks) == {"check_bronze_ready", *expected_transforms, "reconcile_silver_with_bronze"}

    gate = tasks["check_bronze_ready"]
    reconcile = tasks["reconcile_silver_with_bronze"]

    assert isinstance(gate, ShortCircuitOperator)
    assert gate.python_callable is module.check_bronze_ready
    assert gate.upstream_task_ids == set()
    assert gate.downstream_task_ids == expected_transforms
    # Default ignore_downstream_trigger_rules=True skips transforms + reconciliation.
    assert "ignore_downstream_trigger_rules" not in gate._init_kwargs

    for task_id in expected_transforms:
        task = tasks[task_id]
        assert task.python_callable is module.run_clubelo_silver_transform
        assert task.upstream_task_ids == {"check_bronze_ready"}
        assert task.downstream_task_ids == {"reconcile_silver_with_bronze"}
        sql_file = task.op_kwargs["sql_file"]
        assert (REPO_ROOT / sql_file).is_file(), sql_file

    assert reconcile.python_callable is module.reconcile_silver_with_bronze
    assert reconcile.upstream_task_ids == expected_transforms
    assert reconcile.downstream_task_ids == set()


def test_no_ab_slot_mechanism_imported():
    module = _reload()
    source = Path(module.__file__).read_text(encoding="utf-8")
    assert "silver_slots" not in source
    assert "silver_reader_barrier" not in source
