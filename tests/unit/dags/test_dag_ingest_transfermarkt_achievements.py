from __future__ import annotations

import importlib
import sys


def test_dag_ingest_transfermarkt_achievements_never_injects_unrendered_run_id_template():
    sys.modules.pop("dag_ingest_transfermarkt_achievements", None)
    module = importlib.import_module("dag_ingest_transfermarkt_achievements")
    task = module.run_achievement_portion
    assert "env" not in task.template_fields
    assert "TM_RUN_ID" not in task.env
    assert all("{{" not in str(v) for v in task.env.values())
