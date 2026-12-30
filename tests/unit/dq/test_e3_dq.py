"""Unit tests for ``dags.utils.e3_dq`` (Silver-only after #2903 Gold retirement)."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
DAGS_DIR = REPO_ROOT / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from utils import e3_dq  # noqa: E402


pytestmark = pytest.mark.unit


def _conn_returning_missing(missing_ids):
    cursor = MagicMock()
    cursor.fetchall.return_value = [(int(g),) for g in missing_ids]
    conn = MagicMock()
    conn.cursor.return_value = cursor
    conn.close.return_value = None
    return conn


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
        assert isinstance(e3_dq.WHOSCORED_KNOWN_MISSING_GAME_IDS, frozenset)
        assert all(isinstance(g, int) for g in e3_dq.WHOSCORED_KNOWN_MISSING_GAME_IDS)

    def test_safe_predicate_value_rejects_injection(self):
        assert e3_dq._safe_predicate_value("ENG-Premier League") == "ENG-Premier League"
        assert e3_dq._safe_predicate_value("O'Hara") == "O''Hara"
        for bad in ("", "a;b", "a--b", "a/*b", "a\nb"):
            with pytest.raises(ValueError):
                e3_dq._safe_predicate_value(bad)


class TestCompletenessCheck:
    def test_sanctioned_only_missing_ids_pass(self, monkeypatch):
        sample = sorted(e3_dq.WHOSCORED_KNOWN_MISSING_GAME_IDS)[:2]
        monkeypatch.setattr(e3_dq, "_get_conn", lambda: _conn_returning_missing(sample))

        res = e3_dq.completeness_check_events()
        assert res.passed is True
        assert res.severity == "ERROR"
        assert res.value["sanctioned"] == 2
        assert res.value["unsanctioned"] == 0

    def test_unsanctioned_missing_id_fails(self, monkeypatch):
        sanctioned = next(iter(e3_dq.WHOSCORED_KNOWN_MISSING_GAME_IDS))
        monkeypatch.setattr(
            e3_dq, "_get_conn", lambda: _conn_returning_missing([sanctioned, 999999999])
        )

        res = e3_dq.completeness_check_events()
        assert res.passed is False
        assert res.severity == "ERROR"
        assert res.value["sanctioned"] == 1
        assert res.value["unsanctioned"] == 1
        assert res.value["unsanctioned_ids"] == [999999999]

    def test_per_season_check_scopes_sql_and_fails_on_unsanctioned(self, monkeypatch):
        conn = _conn_returning_missing([888888888])
        monkeypatch.setattr(e3_dq, "_get_conn", lambda: conn)

        res = e3_dq.completeness_check_events_per_season("2526", "ENG-Premier League")
        executed_sql = conn.cursor.return_value.execute.call_args[0][0]
        assert "s.season = '2526'" in executed_sql
        assert "s.league = 'ENG-Premier League'" in executed_sql
        assert res.passed is False
        assert res.value["unsanctioned_ids"] == [888888888]

    def test_append_completeness_check_to_report_appends_result(self, monkeypatch):
        monkeypatch.setattr(e3_dq, "_get_conn", lambda: _conn_returning_missing([]))
        report = MagicMock(results=[])

        e3_dq.append_completeness_check_to_report(report)
        assert len(report.results) == 1
        assert report.results[0].passed is True
