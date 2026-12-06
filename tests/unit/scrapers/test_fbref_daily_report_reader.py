"""Regression tests for FBref daily_report_reader edge cases."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from scrapers.fbref.daily_report_reader import collect_snapshot


pytestmark = pytest.mark.unit


def test_collect_snapshot_rejects_missing_or_naive_as_of():
    with pytest.raises(ValueError, match="as_of"):
        collect_snapshot(
            lambda _q: {},
            lambda _q: [],
            day=date(2026, 11, 25),
            as_of=None,  # type: ignore[arg-type]
            mapping={},
        )
    with pytest.raises(ValueError, match="timezone"):
        collect_snapshot(
            lambda _q: {},
            lambda _q: [],
            day=date(2026, 11, 25),
            as_of=datetime(2026, 11, 26, 6, 0, 0),
            mapping={},
        )


def test_collect_snapshot_supports_alphanumeric_adult_competition_ids():
    trino_queries: list[str] = []

    def fake_pg(query: str):
        if "competition_registry" in query:
            return {
                "competitions": [
                    {
                        "competition_id": "M8",
                        "name": "Continental League",
                        "gender": "male",
                        "classification": "club",
                        "crawl_state": "active",
                        "present": True,
                        "lifecycle_state": "present",
                        "metadata": {"source_section": "Club Competitions"},
                    },
                    {
                        "competition_id": "09",
                        "name": "Premier League",
                        "gender": "male",
                        "classification": "club",
                        "crawl_state": "active",
                        "present": True,
                        "lifecycle_state": "present",
                        "metadata": {"source_section": "Club Competitions"},
                    },
                ],
                "seasons": [],
                "schedule_health": [],
            }
        if "page_age_exclusions" in query or "historical_once" in query:
            return {}
        return []

    def fake_trino(query: str):
        trino_queries.append(query)
        return []

    snapshot = collect_snapshot(
        fake_pg,
        fake_trino,
        day=date(2026, 11, 25),
        as_of=datetime(2026, 11, 26, 6, 0, 0, tzinfo=timezone.utc),
        mapping={},
    )

    assert snapshot["errors"] == []
    schedule_queries = [q for q in trino_queries if "fbref_schedule" in q]
    assert len(schedule_queries) == 1
    assert "'9','M8'" in schedule_queries[0]
