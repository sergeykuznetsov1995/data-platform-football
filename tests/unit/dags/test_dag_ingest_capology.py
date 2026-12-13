"""Unit tests for ``dags/dag_ingest_capology.py`` hardening."""

from __future__ import annotations

import importlib
import json
import sys
from types import SimpleNamespace

import pytest


def _reload_capology_dag():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    TriggerDagRunOperator._instances.clear()
    sys.modules.pop("dag_ingest_capology", None)
    sys.modules.pop("dags.dag_ingest_capology", None)
    return importlib.import_module("dag_ingest_capology")


@pytest.mark.unit
def test_capology_dag_excludes_world_cup_and_enforces_all_success():
    from airflow.operators.bash import BashOperator

    mod = _reload_capology_dag()
    assert mod.dag._dag_kwargs["is_paused_upon_creation"] is True
    assert "INT-World Cup" not in mod.CAPOLOGY_LEAGUES
    task_ids = {t.task_id for t in BashOperator._instances}
    assert not any("world_cup" in tid for tid in task_ids)
    assert "scrape_player_salaries_eng_premier_league" in task_ids
    for t in BashOperator._instances:
        assert '"$CAPOLOGY_SEASON"' in t.bash_command
        assert "{{" not in t.bash_command
    assert mod.validate_task._init_kwargs["trigger_rule"] == "all_success"
    assert (
        mod.validate_bronze_quality_task._init_kwargs["trigger_rule"]
        == "all_success"
    )
    assert mod.trigger_silver_task._init_kwargs["trigger_rule"] == "all_success"


@pytest.mark.unit
def test_capology_validate_data_checks_all_four_entities(tmp_path, monkeypatch):
    from airflow.exceptions import AirflowException

    mod = _reload_capology_dag()
    monkeypatch.setattr(
        mod,
        "SALARIES_RESULT_TMPL",
        str(tmp_path / "sal_{slug}.json"),
    )
    monkeypatch.setattr(
        mod,
        "PRODUCT_RESULT_TMPL",
        str(tmp_path / "{entity}_{slug}.json"),
    )
    slug = "eng_premier_league"
    (tmp_path / f"sal_{slug}.json").write_text(
        json.dumps({"rows": 480, "players_with_rows": 450, "errors": []})
    )
    # Missing product result files MUST fail closed
    with pytest.raises(AirflowException, match="missing"):
        mod.validate_data(params={"leagues": ["ENG-Premier League"]})

    for entity in mod.PRODUCT_ENTITIES:
        (tmp_path / f"{entity}_{slug}.json").write_text(
            json.dumps({"rows": 20, "errors": []})
        )
    res = mod.validate_data(params={"leagues": ["ENG-Premier League"]})
    assert res["status"] == "success"
    assert set(res["summary"]["leagues"]["ENG-Premier League"]["products"]) == set(
        mod.PRODUCT_ENTITIES
    )


@pytest.mark.unit
def test_capology_bronze_quality_uses_runtime_season_and_excludes_world_cup(
    tmp_path, monkeypatch
):
    import utils.data_quality as dq

    mod = _reload_capology_dag()
    monkeypatch.setattr(mod, "SALARIES_RESULT_TMPL", str(tmp_path / "sal_{slug}.json"))
    monkeypatch.setattr(
        mod, "PRODUCT_RESULT_TMPL", str(tmp_path / "{entity}_{slug}.json")
    )
    slug = "eng_premier_league"
    (tmp_path / f"sal_{slug}.json").write_text(json.dumps({"rows": 480}))
    for entity in mod.PRODUCT_ENTITIES:
        (tmp_path / f"{entity}_{slug}.json").write_text(json.dumps({"rows": 20}))

    captured = []
    monkeypatch.setattr(
        dq,
        "run_checks",
        lambda checks, raise_on_error=True: captured.extend(checks)
        or SimpleNamespace(summary=lambda: "ok"),
    )
    mod._validate_bronze_quality(
        params={"season": 2023, "leagues": ["ENG-Premier League", "INT-World Cup"]}
    )
    assert captured
    tables_checked = {c.params["table"] for c in captured}
    assert tables_checked == {
        "bronze.capology_player_salaries",
        "bronze.capology_team_payrolls",
        "bronze.capology_contract_extensions",
        "bronze.capology_transfer_window",
    }
    assert all("INT-World Cup" not in (c.params.get("where") or "") for c in captured)
    assert all("season = '2324'" in (c.params.get("where") or "") for c in captured)
