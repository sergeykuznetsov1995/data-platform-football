from datetime import datetime, timezone
from types import SimpleNamespace

from dags.utils.transfermarkt_achievement_dq import (
    build_achievement_dq,
    count_achievement_reconciliation_violations,
    run_achievement_dq,
)
from scrapers.transfermarkt.achievement_state import AchievementState
from scrapers.transfermarkt.achievements import (
    AchievementRecipient,
    AchievementUniverse,
)
from tests.unit.scrapers._tm_pyiceberg_test_harness import make_pyiceberg_writer

NOW = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)


def roster():
    return AchievementUniverse("v1", (
        AchievementRecipient("player", 1),
        AchievementRecipient("club", 2),
        AchievementRecipient("coach", 3, "coach-three"),
    ))


def mark_all(state, manifest, recipients):
    for recipient in recipients:
        extraction = SimpleNamespace(
            raw_capture_id="a" * 64,
            rows=({"observation_status": "observed_present"},),
        )
        state.mark_success(manifest, recipient, extraction, {
            "verified": True, "receipt_readback": True,
            "source_capture_id": extraction.raw_capture_id, "receipt_id": "receipt",
        }, NOW)


def test_dq_green_requires_coverage_and_zero_physical_violations(tmp_path):
    universe = roster()
    with AchievementState(tmp_path / "state.sqlite3") as state:
        state.start_assessment(universe, created_at=NOW)
        mark_all(state, universe.assessment_manifest_id, universe.recipients)
        report = build_achievement_dq(
            universe, state, reconciliation_violations=0, evaluated_at=NOW,
        )
        assert report["status"] == "GREEN" and report["completed"] is True
        assert report["verified_recipients"] == 3
        assert [report["per_type"][kind]["conclusive_rate"] for kind in ("player", "club", "coach")] == [1.0] * 3
        red = build_achievement_dq(
            universe, state, reconciliation_violations=1, evaluated_at=NOW,
        )
        assert red["status"] == "RED"


def test_dq_supports_club_and_coach_only_periodic_sweep(tmp_path):
    universe = AchievementUniverse("v-club-coach", (
        AchievementRecipient("club", 2),
        AchievementRecipient("coach", 3, "coach-three"),
    ))
    with AchievementState(tmp_path / "state.sqlite3") as state:
        state.start_assessment(universe, created_at=NOW)
        mark_all(state, universe.assessment_manifest_id, universe.recipients)
        report = build_achievement_dq(
            universe, state, reconciliation_violations=0, evaluated_at=NOW,
        )
        assert report["status"] == "GREEN"
        assert report["per_type"]["player"]["expected"] == 0
        assert report["per_type"]["club"]["conclusive_rate"] == 1.0
        assert report["per_type"]["coach"]["conclusive_rate"] == 1.0


def test_dq_incomplete_and_per_type_unresolved_remain_visible(tmp_path):
    universe = roster()
    with AchievementState(tmp_path / "state.sqlite3") as state:
        state.start_assessment(universe, created_at=NOW)
        mark_all(
            state, universe.assessment_manifest_id,
            (next(item for item in universe.recipients if item.recipient_type == "player"),),
        )
        report = build_achievement_dq(
            universe, state, reconciliation_violations=0, evaluated_at=NOW,
        )
        assert report["status"] == "RED" and report["completed"] is False
        assert report["per_type"]["player"]["conclusive"] == 1
        assert report["per_type"]["club"]["unresolved"] == 1
        assert report["per_type"]["coach"]["unresolved_rate"] == 1.0


def test_pyiceberg_reconciliation_detects_missing_receipt_and_clean_empty(tmp_path):
    py_writer = make_pyiceberg_writer(tmp_path, "ach_dq")
    universe = AchievementUniverse("v-empty", (AchievementRecipient("club", 2),))
    with AchievementState(tmp_path / "state.sqlite3") as state:
        state.start_assessment(universe, created_at=NOW)
        state.mark_success(
            universe.assessment_manifest_id,
            universe.recipients[0],
            {"source_capture_id": "a" * 64, "status": "observed_empty"},
            {
                "verified": True,
                "receipt_readback": True,
                "source_capture_id": "a" * 64,
                "receipt_id": "r-missing",
                "status": "observed_empty",
            },
            NOW,
        )
        assert count_achievement_reconciliation_violations(py_writer, universe, state) == 1
        report = run_achievement_dq(py_writer, universe, state, evaluated_at=NOW)
        assert report["status"] == "RED"
