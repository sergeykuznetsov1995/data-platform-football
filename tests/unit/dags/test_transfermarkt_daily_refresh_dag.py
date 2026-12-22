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


def test_run_scan_task_rotates_leases_across_chunks(monkeypatch, tmp_path):
    from dags.utils import transfermarkt_daily_refresh_dag as mod
    from scrapers.transfermarkt.daily_refresh import PlayerUniverseEntry, ScanSummary

    monkeypatch.setenv("TM_STANDING_POLICY_ENABLED", "true")
    monkeypatch.setenv("TM_DAILY_REFRESH_MAX_PACKETS", "3")
    monkeypatch.setenv("TM_DAILY_REFRESH_PACKETS_PER_LEASE", "1")
    monkeypatch.setattr(mod, "STATE_DIR", tmp_path)

    universe = [
        PlayerUniverseEntry("10", "GB1", "2627", "2026", "1"),
        PlayerUniverseEntry("20", "GB1", "2627", "2026", "1"),
    ]
    monkeypatch.setattr("scrapers.base.pyiceberg_writer.PyIcebergBronzeWriter", lambda: object())
    monkeypatch.setattr("scrapers.transfermarkt.raw_store.RawResponseStore.from_env", classmethod(lambda cls: object()))
    monkeypatch.setattr("scrapers.transfermarkt.daily_refresh.load_player_universe", lambda _w: universe)

    clients = []

    class _FakeClient:
        def __init__(self, cycle_id: str):
            self.cycle_id = cycle_id
            self.closed = False

        def close(self):
            self.closed = True

    def _fake_build_live_client(*, cycle_id: str, task_id: str):
        c = _FakeClient(cycle_id)
        clients.append(c)
        return c

    monkeypatch.setattr("scrapers.transfermarkt.daily_refresh.build_live_client", _fake_build_live_client)

    calls = []

    def _fake_scan(**kwargs):
        calls.append(kwargs)
        idx = len(calls)
        if idx == 1:
            return ScanSummary(2, 2, 1, 1, 1, 0, 1, 0, 0, None, 1, 100, players_missing=0)
        if idx == 2:
            return ScanSummary(2, 1, 1, 1, 1, 1, 0, 0, 0, None, 1, 150, players_missing=0)
        return ScanSummary(2, 0, 0, 0, 0, 0, 0, 0, 0, None, 0, 0, players_missing=0)

    monkeypatch.setattr("scrapers.transfermarkt.daily_refresh.scan_player_signals", _fake_scan)

    res = mod.run_scan_task(run_id="manual__1")
    assert [c.cycle_id for c in clients] == ["manual__1-c1", "manual__1-c2", "manual__1-c3"]
    assert all(c.closed for c in clients)
    assert [c["max_packets"] for c in calls] == [1, 1, 1]
    assert res["chunks_executed"] == 3
    assert res["universe_total"] == 2
    assert res["due_players"] == 2
    assert res["packets_planned"] == 2
    assert res["packets_fetched"] == 2
    assert res["players_scanned"] == 2
    assert res["players_changed"] == 1
    assert res["players_unchanged"] == 1
    assert res["requests"] == 2
    assert res["provider_metered_bytes"] == 250


def test_compose_defaults_transfermarkt_ingest_engine_to_daily_refresh(monkeypatch):
    import yaml

    compose_path = Path(__file__).resolve().parents[3] / "deploy" / "transfermarkt" / "airflow.compose.yaml"
    cfg = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    val = cfg["services"]["airflow-scheduler"]["environment"]["TM_INGEST_ENGINE"]
    assert "daily_refresh" in str(val)

    monkeypatch.delenv("TM_INGEST_ENGINE", raising=False)
    dag, py_tasks, _ = _load_entry(monkeypatch, "daily_refresh")
    assert dag.dag_id == "dag_ingest_transfermarkt"
    assert [t.task_id for t in py_tasks] == ["scan_player_signals", "refresh_changed_players"]
