"""Unit tests for late post-match recheck wiring in scope cycle, CLI and refresh DAG (#2768)."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from scrapers.sofascore.late_postmatch_recheck import LateRecheckScopeCandidate


@pytest.mark.unit
def test_recheck_match_ids_env_validation(monkeypatch):
    from dags.scripts.run_sofascore_scope_cycle import _recheck_match_ids

    assert _recheck_match_ids({}) is None
    assert _recheck_match_ids({"SOFASCORE_RECHECK_MATCH_IDS_JSON": '["16717149", "16717100"]'}) == (
        "16717100",
        "16717149",
    )
    with pytest.raises(ValueError, match="JSON array"):
        _recheck_match_ids({"SOFASCORE_RECHECK_MATCH_IDS_JSON": "not-json"})
    with pytest.raises(ValueError, match="JSON array"):
        _recheck_match_ids({"SOFASCORE_RECHECK_MATCH_IDS_JSON": "{}"})
    with pytest.raises(ValueError, match="non-empty"):
        _recheck_match_ids({"SOFASCORE_RECHECK_MATCH_IDS_JSON": "[]"})


@pytest.mark.unit
def test_prepare_workload_plan_recheck_match_ids_fail_closed(tmp_path):
    from dags.scripts.prepare_sofascore_workload import CompetitionSeason, prepare_workload_plan

    base_kwargs = dict(
        dag_id="dag_refresh_sofascore_all_mens",
        base_run_id="recheck-1",
        phase="targets",
        competition_seasons=[CompetitionSeason("SS-709", "2627")],
        artifact_path=tmp_path / "artifact.json",
        season_evidence="bronze",
    )
    with pytest.raises(ValueError, match="mutually exclusive"):
        prepare_workload_plan(
            **base_kwargs,
            force_replace=True,
            explicit_match_ids=["16717149"],
            recheck_match_ids=["16717149"],
        )
    with pytest.raises(ValueError, match="with force_replace"):
        prepare_workload_plan(
            **base_kwargs,
            force_replace=False,
            recheck_match_ids=["16717149"],
        )
    with pytest.raises(ValueError, match="targets with bronze evidence"):
        prepare_workload_plan(
            dag_id="dag_refresh_sofascore_all_mens",
            base_run_id="recheck-1",
            phase="targets",
            competition_seasons=[CompetitionSeason("SS-709", "2627")],
            artifact_path=tmp_path / "artifact.json",
            season_evidence="pages",
            force_replace=True,
            recheck_match_ids=["16717149"],
        )


@pytest.mark.unit
def test_signed_recheck_match_ids_requires_repair_signed_plan(monkeypatch):
    from dags.scripts.run_sofascore_scraper import _signed_recheck_match_ids

    monkeypatch.delenv("SOFASCORE_RECHECK_MATCH_IDS_JSON", raising=False)
    assert _signed_recheck_match_ids(None, (), force_replace=True) is None

    monkeypatch.setenv("SOFASCORE_RECHECK_MATCH_IDS_JSON", '["16717149"]')
    with pytest.raises(RuntimeError, match="signed plan with force_replace"):
        _signed_recheck_match_ids(None, (), force_replace=True)

    alloc = SimpleNamespace(scope="match", target_ids=("16717149",))
    bad_freshness_plan = SimpleNamespace(
        allocations=(alloc,),
        verify=lambda: None,
        freshness_key=lambda scope: "final",
    )
    monkeypatch.setattr("scrapers.sofascore.workload_runtime.target_ids", lambda a: a.target_ids)
    with pytest.raises(RuntimeError, match="signed repair workload plan"):
        _signed_recheck_match_ids(bad_freshness_plan, (alloc,), force_replace=True)

    good_plan = SimpleNamespace(
        allocations=(alloc,),
        verify=lambda: None,
        freshness_key=lambda scope: "repair-run1",
    )
    assert _signed_recheck_match_ids(good_plan, (alloc,), force_replace=True) == ("16717149",)


@pytest.mark.unit
def test_recheck_cli_dry_run_and_execute(tmp_path, monkeypatch, capsys):
    from scripts import recheck_sofascore_late_postmatch as cli

    cands = [
        LateRecheckScopeCandidate(
            league="SS-709",
            season="2627",
            source_tournament_id=709,
            source_season_id=98718,
            match_ids=("16717149", "16717148", "16717147"),
            has_endpoint_success=True,
            newest_start_ts=1765717200.0,
            trigger_endpoints={"statistics": 3, "shotmap": 3},
        ),
        LateRecheckScopeCandidate(
            league="SS-402",
            season="2627",
            source_tournament_id=402,
            source_season_id=99001,
            match_ids=("16720001", "16720002"),
            has_endpoint_success=True,
            newest_start_ts=1765710000.0,
            trigger_endpoints={"statistics": 2},
        ),
    ]
    monkeypatch.setattr(cli, "read_late_postmatch_candidates", lambda **kwargs: cands)

    out_path = tmp_path / "dry.json"
    code = cli.main(["--league", "SS-709", "--max-matches", "2", "--output", str(out_path)])
    assert code == 0
    report = json.loads(out_path.read_text(encoding="utf-8"))
    assert report["mode"] == "dry_run"
    assert report["selected_scopes"] == 1
    assert report["selected_matches"] == 2
    assert report["scopes"][0]["sample_match_ids"] == ["16717149", "16717148"]

    # Execute path slices matches across scopes and runs _run_scope.
    monkeypatch.setattr(cli.state, "read_refresh_snapshot", lambda *a, **kw: {"snapshot_id": "s"})
    monkeypatch.setattr(
        cli.state,
        "plan_late_recheck_batch",
        lambda snap, sel, **kw: (
            [
                {
                    "SOFASCORE_SCOPE_KEY": f"camp:{c.source_tournament_id}:{c.source_season_id}",
                    "SOFASCORE_SCOPE_RUN_ID": f"run:{c.source_season_id}",
                    "SOFASCORE_RECHECK_MATCH_IDS_JSON": json.dumps(list(c.match_ids)),
                }
                for c in sel
            ],
            [],
        ),
    )
    executed = []

    def fake_run(env, *, timeout_s):
        executed.append((env["SOFASCORE_SCOPE_KEY"], json.loads(env["SOFASCORE_RECHECK_MATCH_IDS_JSON"])))
        return {"scope_key": env["SOFASCORE_SCOPE_KEY"], "exit_code": 0, "status": "success"}

    monkeypatch.setattr(cli, "_is_refresh_dag_active", lambda *a, **kw: False)
    monkeypatch.setattr(cli, "_run_scope", fake_run)
    exec_out = tmp_path / "exec.json"
    code = cli.main(["--execute", "--max-scopes", "2", "--max-matches", "4", "--output", str(exec_out)])
    assert code == 0
    assert executed == [
        ("camp:709:98718", ["16717149", "16717148", "16717147"]),
        ("camp:402:99001", ["16720001"]),
    ]
    exec_report = json.loads(exec_out.read_text(encoding="utf-8"))
    assert exec_report["failed_scopes"] == 0
    assert exec_report["stopped_reason"] == "completed"


@pytest.mark.unit
def test_recheck_cli_yields_when_refresh_dag_is_active(tmp_path, monkeypatch):
    from scripts import recheck_sofascore_late_postmatch as cli

    cands = [
        LateRecheckScopeCandidate(
            league="SS-709",
            season="2627",
            source_tournament_id=709,
            source_season_id=98718,
            match_ids=("16717149",),
            has_endpoint_success=True,
            newest_start_ts=1765717200.0,
            trigger_endpoints={"statistics": 1},
        ),
        LateRecheckScopeCandidate(
            league="SS-402",
            season="2627",
            source_tournament_id=402,
            source_season_id=99001,
            match_ids=("16720001",),
            has_endpoint_success=True,
            newest_start_ts=1765710000.0,
            trigger_endpoints={"statistics": 1},
        ),
    ]
    monkeypatch.setattr(cli, "read_late_postmatch_candidates", lambda **kwargs: cands)
    monkeypatch.setattr(cli.state, "read_refresh_snapshot", lambda *a, **kw: {"snapshot_id": "s"})
    monkeypatch.setattr(
        cli.state,
        "plan_late_recheck_batch",
        lambda snap, sel, **kw: (
            [
                {
                    "SOFASCORE_SCOPE_KEY": f"camp:{c.source_tournament_id}:{c.source_season_id}",
                    "SOFASCORE_SCOPE_RUN_ID": f"run:{c.source_season_id}",
                    "SOFASCORE_RECHECK_MATCH_IDS_JSON": json.dumps(list(c.match_ids)),
                }
                for c in sel
            ],
            [],
        ),
    )

    executed = []
    states = iter([False, True])
    monkeypatch.setattr(cli, "_is_refresh_dag_active", lambda *a, **kw: next(states))
    monkeypatch.setattr(
        cli,
        "_run_scope",
        lambda env, *, timeout_s: (
            executed.append(env["SOFASCORE_SCOPE_KEY"])
            or {"scope_key": env["SOFASCORE_SCOPE_KEY"], "exit_code": 0, "status": "success"}
        ),
    )

    out_path = tmp_path / "yield.json"
    code = cli.main(["--execute", "--max-scopes", "2", "--output", str(out_path)])
    assert code == 0
    assert executed == ["camp:709:98718"]
    report = json.loads(out_path.read_text(encoding="utf-8"))
    assert report["stopped_reason"] == "refresh_dag_active"
    assert len(report["outcomes"]) == 1

    # Explicit --allow-during-refresh overrides the probe.
    executed.clear()
    monkeypatch.setattr(cli, "_is_refresh_dag_active", lambda *a, **kw: True)
    override_out = tmp_path / "override.json"
    code2 = cli.main(
        ["--execute", "--allow-during-refresh", "--max-scopes", "2", "--output", str(override_out)]
    )
    assert code2 == 0
    assert executed == ["camp:709:98718", "camp:402:99001"]
