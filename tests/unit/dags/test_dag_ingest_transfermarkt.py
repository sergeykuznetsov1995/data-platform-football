"""Unit tests for the simplified daily_refresh ``dag_ingest_transfermarkt``."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ENTRY = Path(__file__).resolve().parents[3] / "dags" / "dag_ingest_transfermarkt.py"


def _load(monkeypatch, engine: str | None = None):
    from airflow.operators.python import PythonOperator

    monkeypatch.setattr(PythonOperator, "_instances", [])
    if engine is None:
        monkeypatch.delenv("TM_INGEST_ENGINE", raising=False)
    else:
        monkeypatch.setenv("TM_INGEST_ENGINE", engine)
    spec = importlib.util.spec_from_file_location("_tm_ingest_dag_test", ENTRY)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, PythonOperator._instances


def test_default_engine_builds_parallel_daily_refresh_dag(monkeypatch):
    module, tasks = _load(monkeypatch)
    assert module.dag.dag_id == "dag_ingest_transfermarkt"
    assert [t.task_id for t in tasks] == [
        "scan_player_signals",
        "refresh_changed_players",
    ]
    assert tasks[0].downstream_task_ids == set()
    assert tasks[1].upstream_task_ids == set()


@pytest.mark.parametrize("engine", ["native_v2", "core", "legacy", "unknown"])
def test_retired_or_unknown_engine_fails_closed(monkeypatch, engine):
    with pytest.raises(ValueError, match="Unknown Transfermarkt ingest engine"):
        _load(monkeypatch, engine)
