"""Unit tests for dags/dag_ingest_sofifa_v2.py (paused, zero-Trino, safe_dag_env)."""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path

import pytest
from airflow.exceptions import AirflowException


def _load_dag_module():
    sys.modules.pop("dag_ingest_sofifa_v2", None)
    sys.modules.pop("dags.dag_ingest_sofifa_v2", None)
    return importlib.import_module("dags.dag_ingest_sofifa_v2")


@pytest.mark.unit
def test_dag_structure_paused_and_safe_env():
    mod = _load_dag_module()
    dag = mod.dag

    assert dag.dag_id == "dag_ingest_sofifa_v2"
    assert dag._dag_kwargs.get("is_paused_upon_creation") is True
    assert dag._dag_kwargs.get("catchup") is False
    assert dag._dag_kwargs.get("max_active_runs") == 1
    assert dag._dag_kwargs["default_args"]["retries"] == 0

    run_task = mod.run_sofifa_v2_task
    validate_task = mod.validate_receipt_task
    assert run_task.task_id == "run_sofifa_v2"
    assert validate_task.task_id == "validate_sofifa_v2_receipt"
    assert "{{" not in run_task.bash_command
    assert "run_sofifa_v2_scraper.py" in run_task.bash_command
    assert "SOFIFA_V2_ACTION" in run_task.env
    assert "SOFIFA_V2_CADENCE" in run_task.env
    assert "SOFIFA_V2_ROSTER_MODE" in run_task.env
    assert "SOFIFA_V2_ROSTER_ID" in run_task.env
    assert "SOFIFA_V2_LEAGUE_IDS" in run_task.env
    assert "SOFIFA_V2_VERIFY_PARITY" in run_task.env
    assert "SOFIFA_V2_OUTPUT" in run_task.env
    assert run_task.append_env is True


@pytest.mark.unit
def test_validate_sofifa_v2_receipt_valid_and_noop(tmp_path: Path):
    mod = _load_dag_module()

    ok_path = tmp_path / "ok.json"
    ok_path.write_text(
        json.dumps(
            {
                "action": "collect",
                "status": "success",
                "cadence": "list",
                "raw_saved": 3,
                "failed": 0,
                "errors": [],
                "tables_rows": {
                    "sofifa_roster": 32,
                    "sofifa_league": 50,
                    "sofifa_player": 546,
                },
                "committed_snapshots": 3,
                "skipped_idempotent_commits": 0,
                "verify_parity_requested": True,
                "replay_parity_verified": True,
            }
        ),
        encoding="utf-8",
    )
    res = mod.validate_sofifa_v2_receipt(str(ok_path))
    assert res["status"] == "success"

    dry_path = tmp_path / "dry.json"
    dry_path.write_text(json.dumps({"status": "dry_run", "failed": 0, "errors": []}), encoding="utf-8")
    assert mod.validate_sofifa_v2_receipt(str(dry_path))["status"] == "dry_run"


@pytest.mark.unit
@pytest.mark.parametrize(
    "payload",
    [
        {"status": "failed", "failed": 1, "errors": ["boom"]},
        {
            "action": "collect",
            "status": "success",
            "cadence": "list",
            "raw_saved": 0,
            "failed": 0,
            "errors": [],
            "tables_rows": {"sofifa_roster": 32, "sofifa_league": 50, "sofifa_player": 546},
            "committed_snapshots": 0,
            "skipped_idempotent_commits": 0,
            "verify_parity_requested": True,
            "replay_parity_verified": True,
        },
        {
            "action": "collect",
            "status": "success",
            "cadence": "list",
            "raw_saved": 2,
            "failed": 0,
            "errors": [],
            "tables_rows": {"sofifa_roster": 32, "sofifa_league": 50},
            "committed_snapshots": 2,
            "verify_parity_requested": True,
            "replay_parity_verified": True,
        },
        {
            "action": "collect",
            "status": "success",
            "cadence": "list",
            "raw_saved": 2,
            "failed": 0,
            "errors": [],
            "tables_rows": {"sofifa_roster": 32, "sofifa_league": 50, "sofifa_player": 546},
            "committed_snapshots": 2,
            "verify_parity_requested": True,
            "replay_parity_verified": False,
        },
    ],
)
def test_validate_sofifa_v2_receipt_fails_closed(tmp_path: Path, payload: dict):
    mod = _load_dag_module()
    bad_path = tmp_path / "bad.json"
    bad_path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(AirflowException):
        mod.validate_sofifa_v2_receipt(str(bad_path))

    with pytest.raises(AirflowException, match="not found"):
        mod.validate_sofifa_v2_receipt(str(tmp_path / "missing.json"))
