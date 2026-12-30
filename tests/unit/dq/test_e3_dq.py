"""Unit tests for ``dags.utils.e3_dq`` (Silver-only after #2903 Gold retirement)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
DAGS_DIR = REPO_ROOT / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from utils import e3_dq  # noqa: E402


pytestmark = pytest.mark.unit


class TestCheckCounts:
    def test_silver_e3_total_check_count(self):
        checks = e3_dq.build_silver_e3_checks()
        assert len(checks) == 5, [c.name for c in checks]

    def test_all_e3_checks_matches_silver_only(self):
        assert len(e3_dq.build_all_e3_checks()) == 5
        assert not hasattr(e3_dq, "build_gold_e3_checks")
        assert not hasattr(e3_dq, "build_per_season_e3_checks")

    def test_legacy_tables_removed_from_e3_dq(self):
        checks = e3_dq.build_all_e3_checks()
        tables = {str(c.params.get("table", "")) for c in checks}
        assert not any(t.startswith("iceberg.gold.") for t in tables)
        assert not any(t.startswith("iceberg.silver.sofascore_") for t in tables)
        assert not any(t.startswith("iceberg.silver.whoscored_") for t in tables)
        assert "iceberg.silver.espn_lineup" not in tables

    def test_check_names_are_unique(self):
        names = [c.name for c in e3_dq.build_all_e3_checks()]
        assert len(names) == len(set(names))


class TestCompletenessFloor:
    def test_known_missing_game_ids_floor_is_49(self):
        assert len(e3_dq.WHOSCORED_KNOWN_MISSING_GAME_IDS) == 49

    def test_safe_predicate_value_rejects_injection(self):
        assert e3_dq._safe_predicate_value("ENG-Premier League") == "ENG-Premier League"
        assert e3_dq._safe_predicate_value("O'Hara") == "O''Hara"
        for bad in ("", "a;b", "a--b", "a/*b", "a\nb"):
            with pytest.raises(ValueError):
                e3_dq._safe_predicate_value(bad)
