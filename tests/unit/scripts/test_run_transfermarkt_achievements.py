from __future__ import annotations

from datetime import datetime, timezone

from dags.scripts import run_transfermarkt_achievements as runner


def test_run_transfermarkt_achievements_resolves_airflow_ctx_run_id():
    now = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    assert runner._resolve_run_id({"TM_RUN_ID": "explicit-1"}, now) == "explicit-1"
    assert runner._resolve_run_id(
        {"TM_RUN_ID": "{{ run_id }}", "AIRFLOW_CTX_DAG_RUN_ID": "scheduled__2026-12-05T00:00:00+00:00"},
        now,
    ) == "scheduled__2026-12-05T00:00:00+00:00"
    assert runner._resolve_run_id({"TM_RUN_ID": "{{ run_id }}"}, now) == f"tm-achievements-{now.isoformat()}"
