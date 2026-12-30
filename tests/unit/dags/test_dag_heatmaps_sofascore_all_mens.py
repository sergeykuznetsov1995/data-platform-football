"""Topology, safety params, ignore rules, and validation of the SofaScore heatmaps DAG (#1373)."""

from __future__ import annotations

import importlib
import json
import re
import sys
from datetime import timedelta
from pathlib import Path

import pytest


MODULE = "dags.dag_heatmaps_sofascore_all_mens"
ROOT = Path(__file__).resolve().parents[3]
SHARED_AIRFLOWIGNORE = ROOT / "dags" / ".airflowignore"
CONTOUR_AIRFLOWIGNORE = ROOT / "deploy" / "sofascore" / ".airflowignore"
FOTMOB_AIRFLOWIGNORE = ROOT / "deploy" / "fotmob" / "isolated.airflowignore"
TM_AIRFLOWIGNORE = ROOT / "deploy" / "transfermarkt" / ".airflowignore"


def _load_dag_module():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop(MODULE, None)
    return importlib.import_module(MODULE)


def _operators():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    return {item.task_id: item for item in (*BashOperator._instances, *PythonOperator._instances)}


@pytest.mark.unit
def test_heatmaps_dag_topology_schedule_and_isolation(monkeypatch):
    for key in (
        "SOFASCORE_HEATMAPS_SCHEDULE",
        "SOFASCORE_HEATMAPS_POOL",
        "SOFASCORE_HEATMAPS_CHECKPOINT",
        "SOFASCORE_HEATMAPS_RUN_DIR",
        "SOFASCORE_HEATMAPS_RUNTIME_SECONDS",
        "SOFASCORE_HEATMAPS_PROXY_CONTROL_URL",
        "SOFASCORE_PLAYERS_POOL",
    ):
        monkeypatch.delenv(key, raising=False)

    module = _load_dag_module()
    dag = module.dag
    operators = _operators()

    assert dag.dag_id == "dag_heatmaps_sofascore_all_mens"
    assert dag.schedule == "30 0,3,6,8,10,12,14,16,18,22 * * *"
    assert dag._dag_kwargs["max_active_runs"] == 1
    assert dag._dag_kwargs["max_active_tasks"] == 1
    assert dag._dag_kwargs["catchup"] is False
    assert dag._dag_kwargs["is_paused_upon_creation"] is True
    assert dag._dag_kwargs["dagrun_timeout"] == timedelta(hours=2, minutes=30)
    assert set(operators) == {
        "prepare_heatmaps_run",
        "plan_heatmaps",
        "collect_heatmaps",
        "validate_heatmaps_run",
    }

    # Lightweight DAG parse: must never pull heavy scraper/network libs at import time.
    dag_src = (ROOT / "dags" / "dag_heatmaps_sofascore_all_mens.py").read_text(encoding="utf-8")
    assert "curl_cffi" not in dag_src
    assert "from scrapers" not in dag_src

    collect = operators["collect_heatmaps"]
    assert collect.is_mapped
    assert collect._expand_kwargs["env"].operator.task_id == "prepare_heatmaps_run"
    assert collect._init_kwargs["pool"] == "sofascore_players_pool"
    assert collect._init_kwargs["pool_slots"] == 1
    assert collect._init_kwargs["retries"] == 0
    assert collect._init_kwargs["do_xcom_push"] is False
    assert collect._init_kwargs["execution_timeout"] == timedelta(minutes=110)
    assert "--lease-mode shared" in collect.bash_command
    assert "--use-bronze-writer-lock" in collect.bash_command

    plan = operators["plan_heatmaps"]
    assert plan.is_mapped
    assert "pool" not in plan._init_kwargs
    assert "${MAX_MATCHES_ARGS[@]+\"${MAX_MATCHES_ARGS[@]}\"}" in plan.bash_command

    # Schedule stays clear of Trino plan at 01:20-03:15, Sun 05:00-06:00, and 20:10-21:30 UTC
    # backup/restore windows, with >= 2h gap between runs and daily budget cap <= 550 MB
    # inside the rebalanced 1100 MB players gateway limit.
    minute_part, hour_part = dag.schedule.split()[:2]
    assert int(minute_part) == 30
    hours = sorted(int(h) for h in hour_part.split(","))
    assert set(hours).isdisjoint({1, 2, 5, 20, 21})
    gaps = [((hours[(i + 1) % len(hours)] - hours[i]) % 24) for i in range(len(hours))]
    assert min(gaps) >= 2
    assert len(hours) * module.DEFAULT_BUDGET_CAP_MB <= 550


@pytest.mark.unit
def test_heatmaps_dag_airflowignore_routing():
    filename = "dag_heatmaps_sofascore_all_mens.py"
    for path, should_match in (
        (SHARED_AIRFLOWIGNORE, True),
        (CONTOUR_AIRFLOWIGNORE, False),
        (FOTMOB_AIRFLOWIGNORE, True),
        (TM_AIRFLOWIGNORE, True),
    ):
        patterns = [
            line for line in path.read_text(encoding="utf-8").splitlines()
            if line and not line.startswith("#")
        ]
        matched = any(re.match(pattern, filename) for pattern in patterns)
        assert matched is should_match, f"{path}: expected match={should_match}"


@pytest.mark.unit
def test_prepare_and_validate_heatmaps_run(tmp_path: Path, monkeypatch):
    module = _load_dag_module()
    monkeypatch.setenv("SOFASCORE_HEATMAPS_RUN_DIR", str(tmp_path / "runs"))
    monkeypatch.setenv("SOFASCORE_HEATMAPS_CHECKPOINT", str(tmp_path / "ckpt" / "heatmaps.json"))
    monkeypatch.setenv("SOFASCORE_PLAYERS_PROXY_CONTROL_URL", "http://sofascore_gw_players:8899")

    default_envs = module.prepare_heatmaps_run(
        run_id="scheduled__2026-12-24T00:30:00+00:00",
        params={},
    )
    assert default_envs[0]["HEATMAP_SCOPE"] == "all"
    assert default_envs[0]["HEATMAP_MAX_MATCHES"] == "3000"
    assert default_envs[0]["HEATMAP_WORKERS"] == "4"
    assert default_envs[0]["HEATMAP_RATE_LIMIT_PER_MINUTE"] == "240"
    assert default_envs[0]["HEATMAP_BUDGET_CAP_MB"] == "50"
    assert default_envs[0]["HEATMAP_FLUSH_MATCHES"] == "100"

    envs = module.prepare_heatmaps_run(
        run_id="scheduled__2026-12-22T18:30:00+00:00",
        params={"scope": "fresh", "workers": 2, "rate_limit_per_minute": 360, "budget_cap_mb": 55},
    )
    assert len(envs) == 1
    env = envs[0]
    assert all(isinstance(v, str) for v in env.values())
    assert env["HEATMAP_SCOPE"] == "fresh"
    assert env["HEATMAP_WORKERS"] == "2"
    assert env["HEATMAP_BUDGET_CAP_MB"] == "55"
    assert env["SOFASCORE_PLAYERS_PROXY_CONTROL_URL"] == "http://sofascore_gw_players:8899"

    # Reject unsafe/out-of-range params.
    with pytest.raises(Exception, match="budget_cap_mb"):
        module.prepare_heatmaps_run(run_id="bad-1", params={"budget_cap_mb": 61})
    with pytest.raises(Exception, match="workers"):
        module.prepare_heatmaps_run(run_id="bad-2", params={"workers": True})
    with pytest.raises(Exception, match="scope"):
        module.prepare_heatmaps_run(run_id="bad-3", params={"scope": "invalid"})

    # Validate passes for normal completion and clean graceful stop, fails on halted/failed matches.
    summary_file = Path(env["HEATMAP_COLLECT_SUMMARY_FILE"])
    summary_file.write_text(
        json.dumps(
            {
                "matches_planned": 100,
                "matches_completed": 80,
                "matches_skipped_done": 0,
                "matches_failed": 0,
                "rows_written": 2400,
                "provider_bytes": 1_300_000,
                "halted_reason": None,
                "stopped_reason": "max_runtime_reached",
            }
        ),
        encoding="utf-8",
    )
    ok_res = module.validate_heatmaps_run(run_id="scheduled__2026-12-22T18:30:00+00:00")
    assert ok_res["status"] == "success"
    assert ok_res["stopped_reason"] == "max_runtime_reached"

    summary_file.write_text(
        json.dumps({"matches_failed": 1, "halted_reason": None}),
        encoding="utf-8",
    )
    with pytest.raises(Exception, match="failed match"):
        module.validate_heatmaps_run(run_id="scheduled__2026-12-22T18:30:00+00:00")

    summary_file.write_text(
        json.dumps({"matches_failed": 0, "halted_reason": "HeatmapCircuitOpenError: 403"}),
        encoding="utf-8",
    )
    with pytest.raises(Exception, match="halted"):
        module.validate_heatmaps_run(run_id="scheduled__2026-12-22T18:30:00+00:00")
