"""Unit tests for the Transfermarkt opt-in daily_refresh DAG mode."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

ENTRY = Path(__file__).resolve().parents[3] / "dags" / "dag_ingest_transfermarkt.py"


def _load_entry(monkeypatch, engine: str):
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    monkeypatch.setattr(PythonOperator, "_instances", [])
    monkeypatch.setattr(BashOperator, "_instances", [])
    monkeypatch.setenv("TM_INGEST_ENGINE", engine)
    spec = importlib.util.spec_from_file_location("_tm_ingest_daily_refresh_test", ENTRY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag, PythonOperator._instances, BashOperator._instances


def test_daily_refresh_engine_builds_expected_dag_graph(monkeypatch):
    dag, py_tasks, bash_tasks = _load_entry(monkeypatch, "daily_refresh")
    assert dag.dag_id == "dag_ingest_transfermarkt"
    assert dag._dag_kwargs["is_paused_upon_creation"] is True
    assert dag._dag_kwargs["catchup"] is False
    assert dag._dag_kwargs["max_active_runs"] == 1
    assert bash_tasks == []
    assert [t.task_id for t in py_tasks] == [
        "scan_player_signals",
        "refresh_changed_players",
    ]
    scan, refresh = py_tasks
    assert scan.downstream_task_ids == {"refresh_changed_players"}
    assert refresh.upstream_task_ids == {"scan_player_signals"}
    assert scan._init_kwargs["pool"] == "transfermarkt_proxy"
    assert refresh._init_kwargs["pool"] == "transfermarkt_proxy"


def test_daily_refresh_tasks_enforce_standing_policy(monkeypatch):
    from dags.utils import transfermarkt_daily_refresh_dag as mod

    monkeypatch.delenv("TM_STANDING_POLICY_ENABLED", raising=False)
    ctx = {"run_id": "scheduled__2026-12-21", "dag_run": SimpleNamespace(run_id="r1")}
    with pytest.raises(ValueError, match="Disabled|disabled"):
        mod.run_scan_task(**ctx)
    with pytest.raises(ValueError, match="Disabled|disabled"):
        mod.run_refresh_task(**ctx)
