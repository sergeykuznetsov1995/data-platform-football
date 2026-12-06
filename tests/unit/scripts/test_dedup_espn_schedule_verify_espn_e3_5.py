"""Regression pin confirming obsolete ESPN one-shot scripts stay retired."""

from __future__ import annotations

from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]


@pytest.mark.unit
def test_obsolete_espn_oneshot_scripts_and_unused_fixture_are_retired() -> None:
    assert not (REPO_ROOT / "scripts" / "dedup_espn_schedule.py").exists()
    assert not (REPO_ROOT / "scripts" / "verify_espn_e3_5.py").exists()
    assert not (
        REPO_ROOT / "tests" / "fixtures" / "espn" / "native_competition_detail.json"
    ).exists()
