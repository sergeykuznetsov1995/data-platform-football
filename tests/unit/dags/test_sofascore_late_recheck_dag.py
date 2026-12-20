"""Unit tests for late post-match Opta recheck integration inside dag_refresh_sofascore_all_mens (#2768)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from scrapers.sofascore.late_postmatch_recheck import LateRecheckScopeCandidate
from tests.unit.dags.test_sofascore_refill_integration import _module


@pytest.mark.unit
def test_dag_late_postmatch_rechecks_backoff_and_budget(tmp_path, monkeypatch):
    module = _module()
    monkeypatch.setattr(module, "RESULT_DIR", str(tmp_path))
    monkeypatch.setattr(module, "LATE_RECHECK_MAX_SCOPES", 2)
    monkeypatch.setattr(module, "LATE_RECHECK_MAX_MATCHES", 2)
    monkeypatch.setattr(module, "LATE_RECHECK_SCOPE_TIMEOUT_S", 1200)
    monkeypatch.setattr("scrapers.sofascore.iceberg_writer.use_pyiceberg_bronze_writer", lambda: True)

    # Insufficient budget skips cleanly.
    skipped = module._run_late_postmatch_rechecks(
        run_id="r1",
        deadline_epoch=module.time.time() + 100,
        remaining_budget_s=100,
    )
    assert skipped["status"] == "skipped"
    assert skipped["reason"] == "insufficient_budget"

    # Candidate failure writes backoff; subsequent call skips backed-off scope.
    cand = LateRecheckScopeCandidate(
        league="SS-709",
        season="2627",
        source_tournament_id=709,
        source_season_id=98718,
        match_ids=("16717149", "16717148", "16717147"),
        has_endpoint_success=True,
        newest_start_ts=1765717200.0,
        trigger_endpoints={"statistics": 3},
    )
    monkeypatch.setattr(module, "_late_postmatch_candidates", lambda **kw: [cand])
    monkeypatch.setattr(module.state, "read_refresh_snapshot", lambda *a, **kw: {"snapshot_id": "s"})
    monkeypatch.setattr(
        module.state,
        "plan_late_recheck_batch",
        lambda snap, sel, **kw: (
            [
                {
                    "SOFASCORE_CAPTURE_KEY": sel[0].league,
                    "SOFASCORE_SOURCE_SEASON_ID": str(sel[0].source_season_id),
                    "SOFASCORE_SCOPE_KEY": "camp:709:98718",
                    "SOFASCORE_SCOPE_RUN_ID": "r1:recheck",
                    "SOFASCORE_RECHECK_MATCH_IDS_JSON": json.dumps(list(sel[0].match_ids)),
                }
            ],
            [],
        ),
    )
    seen_ids = []
    monkeypatch.setattr(
        module,
        "_execute_late_recheck_scope",
        lambda env, deadline: (
            seen_ids.append(json.loads(env["SOFASCORE_RECHECK_MATCH_IDS_JSON"])),
            {"scope_key": "camp:709:98718", "exit_code": 1, "status": "failed"},
        )[1],
    )

    now_dt = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)
    res1 = module._run_late_postmatch_rechecks(
        run_id="r1",
        deadline_epoch=module.time.time() + 1800,
        remaining_budget_s=1800,
        as_of=now_dt,
    )
    assert res1["status"] == "success"
    assert res1["failed_scopes"] == 1
    assert seen_ids == [["16717149", "16717148"]]

    res2 = module._run_late_postmatch_rechecks(
        run_id="r2",
        deadline_epoch=module.time.time() + 1800,
        remaining_budget_s=1800,
        as_of=now_dt + timedelta(hours=1),
    )
    assert res2["reason"] == "all_backed_off"
    assert res2["skipped_backoff"] == 1


@pytest.mark.unit
def test_late_recheck_timeout_headroom_and_isolation(tmp_path, monkeypatch):
    from dags.utils import sofascore_all_mens_state as state
    from scripts import recheck_sofascore_late_postmatch as cli

    module = _module()
    # Default scope timeout must comfortably fit a full 25-match allocation.
    assert module.LATE_RECHECK_SCOPE_TIMEOUT_S >= state.late_recheck_min_timeout_s(25)
    assert module.LATE_RECHECK_BACKOFF_HOURS == 24
    for count in (1, 10, 25, 45):
        first_batch = min(count, 25)
        assert state.late_recheck_min_timeout_s(count) > 300 + 2 * first_batch * 15

    # CLI must fail closed when --scope-timeout-s is below minimum headroom.
    cand = LateRecheckScopeCandidate(
        league="SS-709",
        season="2627",
        source_tournament_id=709,
        source_season_id=98718,
        match_ids=tuple(str(16717000 + i) for i in range(15)),
        has_endpoint_success=True,
        newest_start_ts=1765717200.0,
        trigger_endpoints={"statistics": 15},
    )
    monkeypatch.setattr(cli, "read_late_postmatch_candidates", lambda **kwargs: [cand])
    with pytest.raises(ValueError, match="below minimum runner headroom"):
        cli.main(["--execute", "--scope-timeout-s", "600"])

    # Naive ISO timestamp in backoff file and subprocess OSError are isolated.
    monkeypatch.setattr(module, "RESULT_DIR", str(tmp_path))
    monkeypatch.setattr("scrapers.sofascore.iceberg_writer.use_pyiceberg_bronze_writer", lambda: True)
    (tmp_path / "late-recheck-backoff.json").write_text(
        json.dumps({"SS-709|98718": "2026-12-20T09:00:00"}), encoding="utf-8"
    )
    small_cand = LateRecheckScopeCandidate(
        league="SS-709",
        season="2627",
        source_tournament_id=709,
        source_season_id=98718,
        match_ids=("16717149",),
        has_endpoint_success=True,
        newest_start_ts=1765717200.0,
        trigger_endpoints={"statistics": 1},
    )
    monkeypatch.setattr(module, "_late_postmatch_candidates", lambda **kw: [small_cand])
    monkeypatch.setattr(module.state, "read_refresh_snapshot", lambda *a, **kw: {"snapshot_id": "s"})
    monkeypatch.setattr(
        module.state,
        "plan_late_recheck_batch",
        lambda snap, sel, **kw: (
            [
                {
                    "SOFASCORE_CAPTURE_KEY": "SS-709",
                    "SOFASCORE_SOURCE_SEASON_ID": "98718",
                    "SOFASCORE_SCOPE_KEY": "camp:709:98718",
                    "SOFASCORE_SCOPE_RUN_ID": "r-iso:recheck",
                    "SOFASCORE_RECHECK_MATCH_IDS_JSON": '["16717149"]',
                }
            ],
            [],
        ),
    )

    def boom(env, deadline):
        raise OSError("subprocess spawn failed")

    monkeypatch.setattr(module, "_execute_late_recheck_scope", boom)
    res = module._run_late_postmatch_rechecks(
        run_id="r-iso",
        deadline_epoch=module.time.time() + 1800,
        remaining_budget_s=1800,
        as_of=datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
    )
    assert res["status"] == "success"
    assert res["failed_scopes"] == 1
    assert res["outcomes"][0]["status"] == "error"

    # Zero-progress partial (exit_code=0, status="partial", bytes=0) also triggers backoff.
    (tmp_path / "late-recheck-backoff.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        module,
        "_execute_late_recheck_scope",
        lambda env, deadline: {"scope_key": "camp:709:98718", "exit_code": 0, "status": "partial", "bytes": 0},
    )
    res_partial = module._run_late_postmatch_rechecks(
        run_id="r-part",
        deadline_epoch=module.time.time() + 1800,
        remaining_budget_s=1800,
        as_of=datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
    )
    assert res_partial["failed_scopes"] == 1
    assert "SS-709|98718" in json.loads((tmp_path / "late-recheck-backoff.json").read_text())
