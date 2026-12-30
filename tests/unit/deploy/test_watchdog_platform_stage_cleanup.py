"""Behavioral unit tests for deploy/watchdog/platform_stage_cleanup.py."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WATCHDOG_DIR = ROOT / "deploy" / "watchdog"
if str(WATCHDOG_DIR) not in sys.path:
    sys.path.insert(0, str(WATCHDOG_DIR))

import platform_stage_cleanup as psc  # noqa: E402


def test_is_eligible_stale_stage_guards() -> None:
    assert psc.is_eligible_stale_stage("bronze", "espn_match_events__stg_abc123") is True
    assert psc.is_eligible_stale_stage("ops", "sofascore_capture_manifest__stg_def456") is True

    # Permanent tables containing _stage_ (single underscore) must NEVER match
    assert psc.is_eligible_stale_stage("bronze", "whoscored_player_stage_stats") is False
    assert psc.is_eligible_stale_stage("bronze", "whoscored_season_stages") is False

    # FBref stages must NEVER be touched by generic cleanup
    assert psc.is_eligible_stale_stage("bronze", "fbref_table_cells__stg_batch_123") is False
    assert psc.is_eligible_stale_stage("bronze", "fbref_match_managers__stg_xyz") is False

    # Non-allowed namespaces must be rejected
    assert psc.is_eligible_stale_stage("silver", "anything__stg_1") is False


def test_dry_run_makes_no_delete_calls(tmp_path) -> None:
    deleted_calls = []
    candidates = [
        {"namespace": "bronze", "name": "espn_match_events__stg_1", "created_at": "2026-11-01T00:00:00Z"},
        {"namespace": "bronze", "name": "fbref_table_cells__stg_2", "created_at": "2026-11-01T00:00:00Z"},
    ]
    status_file = tmp_path / "status.json"
    res = psc.run_cleanup(
        apply=False,
        status_file=str(status_file),
        fetch_candidates=lambda _days: candidates,
        delete_fn=lambda *a: deleted_calls.append(a) or 204,
    )
    assert res["candidates_total"] == 1
    assert res["deleted"] == 0
    assert deleted_calls == []
    assert not status_file.exists()


def test_apply_deletes_respects_max_drops_and_handles_404(tmp_path) -> None:
    candidates = [
        {"namespace": "bronze", "name": "espn_match_events__stg_1", "created_at": "2026-11-01T00:00:00Z"},
        {"namespace": "ops", "name": "sofascore_capture_manifest__stg_2", "created_at": "2026-11-02T00:00:00Z"},
        {"namespace": "bronze", "name": "espn_match__stg_3", "created_at": "2026-11-03T00:00:00Z"},
    ]
    calls = []

    def fake_delete(lk_url, wid, ns, tbl):
        calls.append((lk_url, wid, ns, tbl))
        return 404 if tbl.endswith("_2") else 204

    status_file = tmp_path / "stage_cleanup_last.json"
    res = psc.run_cleanup(
        apply=True,
        max_drops=2,
        status_file=str(status_file),
        fetch_candidates=lambda _days: candidates,
        discover_lk=lambda: "http://lk:8181",
        discover_wid=lambda _u: "wid-1",
        delete_fn=fake_delete,
    )
    assert len(calls) == 2
    assert res["candidates_total"] == 3
    assert res["deleted"] == 1
    assert res["already_gone"] == 1
    assert res["errors"] == []
    assert status_file.exists()
    assert json.loads(status_file.read_text(encoding="utf-8"))["deleted"] == 1
