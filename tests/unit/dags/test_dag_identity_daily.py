"""Topology, schedule, pool, isolation, and CLI dispatch tests for dags/dag_identity_daily.py (#2888)."""

from __future__ import annotations

import ast
import importlib
import logging
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest

pytestmark = pytest.mark.unit

HEAVY_MODULES = ("duckdb", "pyiceberg", "scipy", "splink", "ulid", "trino")


def _reload():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_identity_daily", None)
    sys.modules.pop("dags.dag_identity_daily", None)
    return importlib.import_module("dag_identity_daily")


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


def test_dag_metadata_schedule_outside_blackouts_and_paused():
    from utils.default_args import SILVER_ARGS

    module = _reload()
    kwargs = module.dag._dag_kwargs

    assert module.dag.dag_id == "dag_identity_daily"
    assert kwargs["default_args"] == {**SILVER_ARGS, "pool": "identity_writer"}
    assert kwargs["schedule"] == "30 7 * * *"
    assert kwargs["is_paused_upon_creation"] is True
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["max_active_tasks"] == 1

    # 07:30 UTC (10:30 MSK) strictly outside daily 02:45-05:00 UTC and Sun 19:15-22:30 UTC blackouts
    minute_s, hour_s, *_ = kwargs["schedule"].split()
    minutes_of_day = int(hour_s) * 60 + int(minute_s)
    assert not (2 * 60 + 45 <= minutes_of_day < 5 * 60)
    assert not (19 * 60 + 15 <= minutes_of_day < 22 * 60 + 30)

    assert set(kwargs["params"]) == {
        "dry_run",
        "enforce_window",
        "skip_views",
        "input_manifest_path",
        "slice_dir",
    }
    assert kwargs["params"]["dry_run"].default is False
    assert kwargs["params"]["enforce_window"].default is True
    assert kwargs["params"]["skip_views"].default is False


def test_dag_topology_and_timeouts():
    module = _reload()
    tasks = _tasks()

    assert set(tasks) == {
        "preflight_identity_window",
        "run_identity_incremental_publish",
        "sync_and_verify_identity_trino_views",
    }
    t_pre = tasks["preflight_identity_window"]
    t_pub = tasks["run_identity_incremental_publish"]
    t_views = tasks["sync_and_verify_identity_trino_views"]

    assert t_pre.python_callable is module.preflight_identity_window
    assert t_pub.python_callable is module.run_identity_incremental_publish
    assert t_views.python_callable is module.sync_and_verify_identity_trino_views

    assert t_pre.upstream_task_ids == set()
    assert t_pre.downstream_task_ids == {"run_identity_incremental_publish"}
    assert t_pub.upstream_task_ids == {"preflight_identity_window"}
    assert t_pub.downstream_task_ids == {"sync_and_verify_identity_trino_views"}
    assert t_views.upstream_task_ids == {"run_identity_incremental_publish"}
    assert t_views.downstream_task_ids == set()

    assert t_pre._init_kwargs["pool"] == "identity_writer"
    assert t_pub._init_kwargs["pool"] == "identity_writer"
    assert t_views._init_kwargs["pool"] == "identity_writer"

    assert t_pre._init_kwargs["execution_timeout"] == timedelta(minutes=15)
    assert t_pub._init_kwargs["execution_timeout"] == timedelta(hours=3)
    assert t_views._init_kwargs["execution_timeout"] == timedelta(minutes=30)


def test_dag_has_no_heavy_top_level_imports():
    module = _reload()
    tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
    assert imported.isdisjoint(HEAVY_MODULES), imported & set(HEAVY_MODULES)


def test_dag_tasks_dispatch_runner_venv_commands(monkeypatch):
    module = _reload()
    monkeypatch.setenv("IDENTITY_RUNNER_PYTHON", "/custom/venv/bin/python")
    calls: list[list[str]] = []

    def fake_run(cmd, env=None, capture_output=False, text=False):
        assert capture_output is True
        assert text is True
        assert env and "PYTHONPATH" in env
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    with patch.object(module.subprocess, "run", side_effect=fake_run):
        module.preflight_identity_window(params={"enforce_window": False})
        module.preflight_identity_window(params={"enforce_window": False, "dry_run": True})
        module.run_identity_incremental_publish(
            run_id="manual__123",
            params={
                "dry_run": True,
                "enforce_window": True,
                "input_manifest_path": "/opt/m.json",
                "slice_dir": "/opt/s",
            },
        )
        module.sync_and_verify_identity_trino_views(params={"dry_run": True, "skip_views": False})
        module.sync_and_verify_identity_trino_views(params={"skip_views": True})

    assert calls == [
        ["/custom/venv/bin/python", "-m", "identity.daily_runner", "preflight", "--skip-window-check"],
        ["/custom/venv/bin/python", "-m", "identity.daily_runner", "preflight", "--skip-window-check", "--dry-run"],
        [
            "/custom/venv/bin/python",
            "-m",
            "identity.daily_runner",
            "run",
            "--run-id",
            "manual__123",
            "--dry-run",
            "--enforce-window",
            "--input-manifest",
            "/opt/m.json",
            "--slice-dir",
            "/opt/s",
        ],
        ["/custom/venv/bin/python", "-m", "identity.daily_runner", "sync-views", "--dry-run"],
    ]


def test_run_cli_logs_stderr_and_raises_on_failure(caplog):
    module = _reload()
    long_stderr = ("x" * 20_000) + "\nArrowTypeError: Expected bytes, got a 'int' object\n"
    failed_proc = subprocess.CompletedProcess(
        ["python", "-m", "identity.daily_runner", "run"],
        1,
        stdout="progress line\n",
        stderr=long_stderr,
    )
    with patch.object(module.subprocess, "run", return_value=failed_proc), caplog.at_level(logging.INFO):
        with pytest.raises(subprocess.CalledProcessError) as exc_info:
            module._run_cli(["run"])

    assert exc_info.value.returncode == 1
    error_messages = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(error_messages) == 1
    assert "...[truncated]..." in error_messages[0]
    assert "ArrowTypeError: Expected bytes, got a 'int' object" in error_messages[0]
    info_messages = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert any("progress line" in m for m in info_messages)
