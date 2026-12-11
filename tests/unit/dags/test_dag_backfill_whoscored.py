"""Unit tests for WhoScored DAG shell/Jinja safety and validate_data guards."""

from __future__ import annotations

import importlib
import json
import sys
from types import SimpleNamespace

import pytest
from jinja2 import Environment


def _reload(module_name: str):
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop(module_name, None)
    sys.modules.pop(f"dags.{module_name}", None)
    return importlib.import_module(module_name)


def _bash(task_id: str):
    from airflow.operators.bash import BashOperator

    return next(item for item in BashOperator._instances if item.task_id == task_id)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ("", "false"),
        ("false", "false"),
        ("true", "true"),
        ("TRUE", "true"),
        ("true; echo pwned", "false"),
        ("$(id)", "false"),
    ],
)
def test_split_lanes_jinja_renders_strict_boolean_for_ingest_and_backfill(
    raw_value: str, expected: str
) -> None:
    var_ctx = SimpleNamespace(
        value={
            "whoscored_history_enabled": raw_value,
            "whoscored_history_workers": "3",
        }
    )
    for module_name, task_id in (
        ("dag_ingest_whoscored", "ingest_matches"),
        ("dag_backfill_whoscored", "run_backfill_chunk"),
    ):
        _reload(module_name)
        task = _bash(task_id)
        cmd = task._init_kwargs["bash_command"]
        assert "{{" not in cmd and "{%" not in cmd
        assert '--split-lanes "$WHOSCORED_SPLIT_LANES"' in cmd
        template = Environment().from_string(
            task._init_kwargs["env"]["WHOSCORED_SPLIT_LANES"]
        )
        rendered = template.render(var=var_ctx, ts_nodash="20261206T000000")
        assert rendered == expected


@pytest.mark.unit
def test_runtime_root_with_spaces_is_shell_quoted(monkeypatch) -> None:
    monkeypatch.setenv("WHOSCORED_RUNTIME_ROOT", "/opt/whoscored runtime/src")
    for module_name, task_id in (
        ("dag_ingest_whoscored", "discover_catalog"),
        ("dag_backfill_whoscored", "run_replay_matches"),
    ):
        _reload(module_name)
        cmd = _bash(task_id)._init_kwargs["bash_command"]
        assert cmd.startswith("cd '/opt/whoscored runtime/src' && ")


@pytest.mark.unit
def test_validate_data_handles_malformed_traffic_and_source_unavailable_shapes(
    tmp_path, monkeypatch
) -> None:
    from airflow.exceptions import AirflowException

    ingest = _reload("dag_ingest_whoscored")
    monkeypatch.setattr(ingest, "_trino_query", lambda _sql: [])

    report = {
        "schema_version": 3,
        "status": "source_unavailable",
        "rows": 0,
        "scopes": [
            {
                "scope": "ENG-Premier League=2627",
                "competition_id": "ENG-Premier League",
                "season_id": "2627",
                "status": "source_unavailable",
                "is_active": False,
            }
        ],
        "traffic": ["not-a-dict"],
        "source_unavailable": "dead-pool-string",
        "errors": [],
    }
    report_path = tmp_path / "report.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")

    with pytest.raises(AirflowException) as caught:
        ingest.validate_data(templates_dict={"result_path": str(report_path)})
    assert "(c) source unavailable" in str(caught.value)
    assert "(e)" in str(caught.value)

    report["status"] = "success"
    report["scopes"][0]["status"] = "success"
    report["traffic"] = {"route_successes": {"direct_http": True, "bad": "nan-val"}}
    monkeypatch.setattr(
        ingest,
        "_trino_query",
        lambda sql: [("ENG-Premier League", "2627", ingest._utc_now())]
        if "whoscored_schedule" in sql
        else [],
    )
    report_path.write_text(json.dumps(report), encoding="utf-8")
    with pytest.raises(AirflowException, match=r"\(c\) zero successful"):
        ingest.validate_data(templates_dict={"result_path": str(report_path)})
