"""Fail-closed FotMob consumer admission for surviving E3/E4 Silver DAGs."""

from __future__ import annotations

import importlib
import sys

import pytest


pytestmark = pytest.mark.unit


def _reload_child(module_name: str):
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop(module_name, None)
    sys.modules.pop(f"dags.{module_name}", None)
    return importlib.import_module(module_name)


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


@pytest.mark.parametrize(
    ("module_name", "first_writer"),
    [
        ("dag_transform_e3", "silver_e3.understat_player_season_aggregate"),
        ("dag_transform_e4", "silver_e4.matchhistory_match_odds"),
    ],
)
def test_e3_e4_consumer_preflight_is_before_first_writer(
    module_name, first_writer
):
    module = _reload_child(module_name)
    tasks = _tasks()
    start = tasks["start_marker"]
    fence = tasks["validate_fotmob_publication_consumer"]
    writer = tasks[first_writer]

    assert fence.python_callable is module.validate_fotmob_consumer_fence
    assert fence.upstream_task_ids == {start.task_id}
    assert fence.task_id in writer.upstream_task_ids
    assert fence._init_kwargs["retries"] == 0
    normalized_doc = " ".join(module.__doc__.split())
    assert "Direct/manual runs" in normalized_doc
    assert "fail before" in normalized_doc
