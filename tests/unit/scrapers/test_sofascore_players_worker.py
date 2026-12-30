"""Unit tests for continuous slot-refill player worker (Stage 2)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from dags.utils import sofascore_all_mens_state as state
from scrapers.sofascore import players_worker

pytestmark = pytest.mark.unit


def _env(tmp_path: Path, run_id: str, tid: int, sid: int, idx: int) -> dict[str, str]:
    out = tmp_path / "results" / run_id / str(idx)
    out.mkdir(parents=True, exist_ok=True)
    return {
        "SOFASCORE_CAMPAIGN_ACTION": "players",
        "SOFASCORE_EXPECTED_CAMPAIGN_ID": "c-1",
        "SOFASCORE_EXPECTED_SNAPSHOT_ID": "a" * 64,
        "SOFASCORE_CAMPAIGN_SNAPSHOT": str(tmp_path / "snapshot.json"),
        "SOFASCORE_TOURNAMENT_ID": str(tid),
        "SOFASCORE_SOURCE_SEASON_ID": str(sid),
        "SOFASCORE_SCOPE_KEY": f"c-1:{tid}:{sid}",
        "SOFASCORE_SCOPE_RUN_ID": f"{run_id}--{tid}-{sid}",
        "SOFASCORE_SCOPE_RESULT_PATH": str(out / "result.json"),
        "SOFASCORE_SCOPE_OUTPUT_DIR": str(out),
        "SOFASCORE_WORKLOAD_ARTIFACT": str(tmp_path / "budget.json"),
        "SOFASCORE_SCOPE_TIMEOUT_S": "2400",
    }


def _write_result(
    env: dict[str, str],
    *,
    status: str = "success",
    universe: int = 10,
    fallback_reason: str | None = None,
    dq: dict | None = None,
    errors: list[str] | None = None,
    deferral_reason: str = "",
    source_requests: int = 0,
) -> None:
    payload: dict = {
        "campaign_id": "c-1",
        "tournament_id": int(env["SOFASCORE_TOURNAMENT_ID"]),
        "source_season_id": int(env["SOFASCORE_SOURCE_SEASON_ID"]),
        "run_id": env["SOFASCORE_SCOPE_RUN_ID"],
        "status": status,
        "errors": list(errors or []),
    }
    if status == "deferred":
        payload["deferral_reason"] = deferral_reason or "PlayerEvidenceNotReady: wait"
        payload["source_request_count"] = 0
    elif status == "success":
        payload["bronze_dq"] = (
            {"status": "success", "checks": 20, "violations": [], "errors": []}
            if dq is None
            else dq
        )
    else:
        payload["phases"] = [{"phase": "players", "source_request_count": source_requests}]
    Path(env["SOFASCORE_SCOPE_RESULT_PATH"]).write_text(
        json.dumps(payload), encoding="utf-8"
    )
    if status == "success":
        players_payload: dict = {"universe_players": universe}
        if fallback_reason is not None:
            players_payload["fallback_reason"] = fallback_reason
        (Path(env["SOFASCORE_SCOPE_OUTPUT_DIR"]) / "players.json").write_text(
            json.dumps(players_payload), encoding="utf-8"
        )


def test_claim_scope_spreads_tournaments_and_falls_back_to_fifo(tmp_path):
    cp = tmp_path / "players-controller.json"
    plan = [
        _env(tmp_path, "r1", 10, 101, 0),
        _env(tmp_path, "r1", 10, 102, 1),
        _env(tmp_path, "r1", 20, 201, 2),
        _env(tmp_path, "r1", 10, 103, 3),
    ]
    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    workers = players_worker.write_reservation(
        cp,
        campaign_id="c-1",
        snapshot_id="s-1",
        run_id="r1",
        plan=plan,
        slot_count=3,
        deadline=(now + timedelta(hours=4)).isoformat(),
    )
    assert len(workers) == 3
    idx0, env0 = players_worker.claim_scope(cp, campaign_id="c-1", run_id="r1", slot=0, now=now)
    idx1, env1 = players_worker.claim_scope(cp, campaign_id="c-1", run_id="r1", slot=1, now=now)
    idx2, env2 = players_worker.claim_scope(cp, campaign_id="c-1", run_id="r1", slot=2, now=now)
    assert (idx0, env0["SOFASCORE_TOURNAMENT_ID"], env0["SOFASCORE_SOURCE_SEASON_ID"]) == (0, "10", "101")
    # Slot 1 skips tid=10 (102) while slot 0 holds tid=10 and takes tid=20 (201).
    assert (idx1, env1["SOFASCORE_TOURNAMENT_ID"], env1["SOFASCORE_SOURCE_SEASON_ID"]) == (1, "20", "201")
    # Slot 2 falls back to tid=10 (102) because no unbusy tournament remains.
    assert (idx2, env2["SOFASCORE_TOURNAMENT_ID"], env2["SOFASCORE_SOURCE_SEASON_ID"]) == (2, "10", "102")
    # Restart of slot 0 returns its exact active scope.
    assert players_worker.claim_scope(cp, campaign_id="c-1", run_id="r1", slot=0, now=now) == (0, env0)


def test_run_slot_processes_fifo_queue_with_mixed_outcomes(tmp_path):
    cp = tmp_path / "players-controller.json"
    st = tmp_path / "players-state.json"
    fl = tmp_path / "players-failures.json"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    plan = [_env(tmp_path, "r2", 100 + i, 1000 + i, i) for i in range(6)]
    players_worker.write_reservation(
        cp,
        campaign_id="c-1",
        snapshot_id="s-1",
        run_id="r2",
        plan=plan,
        slot_count=1,
        deadline=(now + timedelta(hours=4)).isoformat(),
    )
    calls: list[str] = []

    def fake_exec(env, timeout):
        sid = int(env["SOFASCORE_SOURCE_SEASON_ID"])
        calls.append(f"{sid}")
        if sid == 1000:
            _write_result(env, status="success", universe=25)
            return 0
        if sid == 1001:
            _write_result(env, status="deferred", deferral_reason="PlayerEvidenceNotReady: pending")
            return 0
        if sid == 1002:
            # Control-plane 503 with 0 source requests must NOT park the scope.
            _write_result(
                env,
                status="failed",
                errors=["players: proxy lease API rejected POST /v1/leases (HTTP 503)"],
                source_requests=0,
            )
            return 1
        if sid == 1003:
            _write_result(env, status="failed", errors=["players: schema boom"], source_requests=2)
            return 1
        if sid == 1004:
            # Empty universe without fallback must fail closed.
            _write_result(env, status="success", universe=0)
            return 0
        # 1005: failed Bronze DQ must fail closed.
        _write_result(
            env,
            status="success",
            universe=12,
            dq={"status": "failed", "checks": 20, "violations": ["dup"], "errors": []},
        )
        return 0

    rc = players_worker.run_slot(
        checkpoint=cp,
        campaign_id="c-1",
        run_id="r2",
        slot=0,
        state_path=st,
        failures_path=fl,
        admitted=lambda: True,
        execute=fake_exec,
        clock=lambda: now,
        sleep=lambda s: None,
        release="rel-stage2",
    )
    assert rc == 0
    # 1000 success (1x), 1001 deferred (1x), 1002-1005 failed (2x each = 8x).
    assert calls == [
        "1000",
        "1001",
        "1002", "1002",
        "1003", "1003",
        "1004", "1004",
        "1005", "1005",
    ]
    assert state.read_completed(st, campaign_id="c-1") == {"c-1:100:1000"}
    failures = state.read_failures(fl, campaign_id="c-1")
    assert "c-1:100:1000" not in failures
    assert failures["c-1:101:1001"]["streak_no_traffic"] == 0
    assert "c-1:102:1002" not in failures
    assert set(failures) == {"c-1:101:1001", "c-1:103:1003", "c-1:104:1004", "c-1:105:1005"}
    players_worker.finalize(cp, campaign_id="c-1", run_id="r2")


def test_run_slot_stops_when_door_closed_or_near_deadline(tmp_path):
    cp = tmp_path / "players-controller.json"
    st = tmp_path / "players-state.json"
    fl = tmp_path / "players-failures.json"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    plan = [_env(tmp_path, "r3", 10 + i, 100 + i, i) for i in range(5)]
    players_worker.write_reservation(
        cp,
        campaign_id="c-1",
        snapshot_id="s-1",
        run_id="r3",
        plan=plan,
        slot_count=1,
        deadline=(now + timedelta(hours=1)).isoformat(),
    )
    # run_slot checks admitted() before claiming and before executing each attempt.
    door_checks = iter([True, True, False])
    executed = []

    def fake_exec(env, timeout):
        executed.append(env["SOFASCORE_SCOPE_KEY"])
        _write_result(env, status="success", universe=5)
        return 0

    rc = players_worker.run_slot(
        checkpoint=cp,
        campaign_id="c-1",
        run_id="r3",
        slot=0,
        state_path=st,
        failures_path=fl,
        admitted=lambda: next(door_checks, False),
        execute=fake_exec,
        clock=lambda: now,
        sleep=lambda s: None,
        release="rel-stage2",
    )
    assert rc == 0
    assert executed == ["c-1:10:100"]

    # Near deadline (54 min left < 55 min headroom = 20m reserve + 35m min run):
    # refuses to claim another scope.
    near = now + timedelta(minutes=6)
    rc2 = players_worker.run_slot(
        checkpoint=cp,
        campaign_id="c-1",
        run_id="r3",
        slot=0,
        state_path=st,
        failures_path=fl,
        admitted=lambda: True,
        execute=fake_exec,
        clock=lambda: near,
        sleep=lambda s: None,
        release="rel-stage2",
    )
    assert rc2 == 0
    assert executed == ["c-1:10:100"]


def test_finalize_players_slots_reconciles_interrupted_scope(tmp_path, monkeypatch):
    from dags import dag_players_sofascore_all_mens as mod

    cp = tmp_path / "players-controller.json"
    st = tmp_path / "players-state.json"
    fl = tmp_path / "players-failures.json"
    res_dir = tmp_path / "results"
    monkeypatch.setattr(mod, "CONTROLLER_PATH", str(cp))
    monkeypatch.setattr(mod, "STATE_PATH", str(st))
    monkeypatch.setattr(mod, "FAILURES_PATH", str(fl))
    monkeypatch.setattr(mod, "RESULT_DIR", str(res_dir))
    monkeypatch.setattr(mod.state, "read_snapshot", lambda *a, **k: {"campaign_id": "c-1"})
    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    plan = [_env(tmp_path, "r4", 10, 100, 0)]
    players_worker.write_reservation(
        cp,
        campaign_id="c-1",
        snapshot_id="s-1",
        run_id="r4",
        plan=plan,
        slot_count=1,
        deadline=(now + timedelta(hours=4)).isoformat(),
    )
    idx, env = players_worker.claim_scope(cp, campaign_id="c-1", run_id="r4", slot=0, now=now)
    players_worker.record_scope(
        cp, campaign_id="c-1", run_id="r4", slot=0, index=idx, started_attempt=True
    )
    _write_result(env, status="success", universe=33)

    dag_run = SimpleNamespace(
        get_task_instance=lambda task_id, map_index: SimpleNamespace(state="failed")
    )
    ti = SimpleNamespace(xcom_pull=lambda task_ids: plan)
    summary = mod._finalize_players_run(ti=ti, dag_run=dag_run, run_id="r4")
    assert summary["claimed"] == 1
    assert summary["failed"] == 0
    assert state.read_completed(st, campaign_id="c-1") == {"c-1:10:100"}
    assert Path(summary["receipt"]).is_file()
    assert players_worker.read_summary(cp, "c-1")["run"]["finalized"] is True
