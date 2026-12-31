"""History ordering keeps the full adult registry and visible unknown debt."""

import pytest

from scrapers.fbref.history import campaign_rows, progress_by_year


def adult(cid):
    return {
        "competition_id": str(cid),
        "name": "National League",
        "gender": "male",
        "classification": "league",
    }


def season(cid, sid, **kwargs):
    return {
        "competition_id": str(cid),
        "season_id": sid,
        "present": True,
        "lifecycle_state": "present",
        "is_current": False,
        "canonical_url": f"https://fbref.com/en/{cid}/{sid}",
        **kwargs,
    }


def test_complete_112_registry_by_year_including_missing_editions_and_current_owned():
    adults = [adult(cid) for cid in range(1000, 1112)]
    excluded = [
        dict(adult(2001), gender="female"),
        dict(adult(2002), name="Under-21 Cup"),
    ]
    seasons = [
        season(1000, "2026-2027", is_current=True),
        season(1001, "2026"),
        season(1001, "2017-2018"),
        season(1000, "2016-2017"),
        season(2002, "2026"),
    ]
    rows = campaign_rows(adults + excluded, seasons)
    summary = progress_by_year(rows)
    assert set(summary) == {str(year) for year in range(2016, 2027)}
    assert all(sum(summary[str(year)].values()) == 112 for year in range(2017, 2027))
    assert summary["2026"] == {"current_owned": 1, "pending": 1, "missing": 110}
    assert [r["year"] for r in rows] == sorted([r["year"] for r in rows], reverse=True)
    assert rows[-1]["season_id"] == "2016-2017"


def test_superseded_and_missing_registry_bytes_never_become_fetch_candidates():
    rows = campaign_rows(
        [adult(1000)],
        [
            season(1000, "2024-2025", canonical_url="https://fbref.com/#superseded:x"),
            season(1000, "2025-2026", present=False),
        ],
    )
    assert all(
        row["state"] == "missing"
        for row in rows
        if not row["season_id"].startswith("missing:")
    )


def test_source_catalog_range_proves_unavailable_but_absence_alone_stays_missing():
    discontinued = dict(
        adult(1000),
        metadata={
            "first_season": "1930",
            "last_season": "2010-2011",
            "current_scope_lifecycle": "discontinued",
        },
    )
    rows = campaign_rows([discontinued, adult(1001)], [])
    assert all(
        row["state"]
        == ("unavailable" if row["competition_id"] == "1000" else "missing")
        for row in rows
    )


def test_periodic_catalog_proves_gap_years_without_inventing_annual_editions():
    competition = dict(
        adult(1000), metadata={"first_season": "1930", "last_season": "2026"}
    )
    editions = [
        season(1000, "2026", is_current=True),
        season(1000, "2022"),
        season(1000, "2018"),
    ]
    catalog = {
        "1000": {"snapshot_id": "catalog-proof", "editions": ["2026", "2022", "2018"]}
    }
    rows = campaign_rows([competition], editions, catalog)
    assert {r["year"] for r in rows if r["state"] in {"pending", "current_owned"}} == {
        2026,
        2022,
        2018,
    }
    assert all(
        r["state"] == "unavailable" for r in rows if r["year"] not in {2026, 2022, 2018}
    )


def test_available_catalog_edition_missing_from_registry_remains_a_barrier():
    competition = adult(1000)
    rows = campaign_rows(
        [competition],
        [season(1000, "2026"), season(1000, "2022")],
        {"1000": {"editions": ["2026", "2025", "2022"], "snapshot_id": "proof"}},
    )
    assert next(r for r in rows if r["year"] == 2025)["state"] == "missing"


@pytest.mark.parametrize("current", [False, True])
def test_proven_superseded_alias_does_not_create_duplicate_campaign_debt(current):
    editions = [
        season(1000, "2026", canonical_url="https://fbref.com/#superseded:2026"),
        season(1000, "2026-2027", is_current=current),
        season(1000, "2025-2026"),
    ]
    proof = {
        "1000": {
            "snapshot_id": "proof",
            "editions": ["2026-2027", "2025-2026"],
            "aliases": {"2026": "2026-2027"},
        }
    }
    rows = campaign_rows([adult(1000)], editions, proof)
    assert not any(row["season_id"] == "2026" for row in rows)
    assert next(row for row in rows if row["season_id"] == "2026-2027")["state"] == (
        "current_owned" if current else "pending"
    )
    unknown = campaign_rows([adult(1000)], editions)
    assert (
        next(row for row in unknown if row["season_id"] == "2026")["state"] == "missing"
    )


def test_history_campaign_select_prioritizes_tier1_then_tier2_within_window_barrier(
    monkeypatch,
):
    from contextlib import contextmanager
    import sys
    import types
    from types import SimpleNamespace
    from scrapers.fbref.history import (
        CAMPAIGN_ID,
        HISTORY_PRIORITY_TIER_1_COMPETITIONS,
        HISTORY_PRIORITY_TIER_2_COMPETITIONS,
        LAST_PRIORITY_YEAR,
        HistoryCampaign,
    )

    psycopg2_stub = types.ModuleType("psycopg2")
    psycopg2_stub.__path__ = []
    extras_stub = types.ModuleType("psycopg2.extras")
    extras_stub.Json = lambda value: value
    psycopg2_stub.extras = extras_stub
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2_stub)
    monkeypatch.setitem(sys.modules, "psycopg2.extras", extras_stub)

    executed = []

    class Cursor:
        def execute(self, sql, params=()):
            executed.append((" ".join(sql.split()), params))
            self.sql = sql

        def fetchone(self):
            if "SELECT metadata FROM fbref_control.crawl_run" in self.sql:
                return {"metadata": {}}
            return None

        def fetchall(self):
            return [
                {
                    "competition_id": "9",
                    "season_id": "2025-2026",
                    "canonical_url": "https://fbref.com/en/comps/9/2025-2026",
                    "direct_match_only": False,
                }
            ]

    @contextmanager
    def transaction():
        yield Cursor()

    selected = HistoryCampaign(SimpleNamespace(_transaction=transaction)).select("run-1")
    assert selected[0]["competition_id"] == "9"
    select_sql, select_params = next(
        (sql, params) for sql, params in executed if "WITH ranked AS (" in sql
    )
    assert "active_bucket AS (" in select_sql
    assert "barrier AS (" in select_sql
    assert "ORDER BY window_rank, tier_rank" in select_sql
    assert select_params == (
        LAST_PRIORITY_YEAR,
        list(HISTORY_PRIORITY_TIER_1_COMPETITIONS),
        list(HISTORY_PRIORITY_TIER_2_COMPETITIONS),
        CAMPAIGN_ID,
    )


def test_history_campaign_reconcile_only_in_progress_commits_before_summary():
    from contextlib import contextmanager
    from types import SimpleNamespace
    from scrapers.fbref.history import HistoryCampaign

    events = []

    class Cursor:
        def execute(self, sql, params=None):
            if "UPDATE fbref_control.history_campaign_season" in sql:
                events.append("update")

        def fetchall(self):
            return []

    @contextmanager
    def transaction():
        events.append("begin")
        yield Cursor()
        events.append("commit")

    control = SimpleNamespace(
        _transaction=transaction,
        _lock_publication_writer_fence=lambda _cur, _src: None,
    )
    campaign = HistoryCampaign(control)
    campaign.summary = lambda: events.append("summary") or {"ok": True}

    assert campaign.reconcile(only_in_progress=True) == {"ok": True}
    assert events == ["begin", "update", "commit", "summary"]


def test_seed_historical_seasons_skips_parse_contract_quarantined_root():
    from types import SimpleNamespace
    from scrapers.fbref.pipeline import FBrefPipeline, PipelineSettings

    upserted = []
    cohorts = []
    reconciled = []

    control = SimpleNamespace(
        get_run=lambda _run_id: {
            "request_limit": 4096,
            "byte_limit": 2048 * 1024 * 1024,
            "requests_used": 0,
            "requests_reserved": 0,
            "bytes_used": 0,
            "bytes_reserved": 0,
        },
        get_frontier_target=lambda target_id: {
            "target_id": target_id,
            "state": "quarantined",
            "last_error_class": "ParseContractQuarantined",
        },
        upsert_frontier_target=lambda target: upserted.append(target),
        reconcile_frontier_scope=lambda **kwargs: reconciled.append(kwargs),
        create_run_cohort=lambda run_id, cohort: cohorts.append((run_id, list(cohort))),
    )
    pipeline = FBrefPipeline(
        control,
        raw_store=SimpleNamespace(),
        generic_writer=SimpleNamespace(),
        typed_adapter=SimpleNamespace(),
    )
    result = pipeline.seed_historical_seasons(
        run_id="00000000-0000-0000-0000-000000000001",
        settings=PipelineSettings(run_type="backfill", shard_size=1),
        seasons=[
            {
                "competition_id": "20",
                "season_id": "2025-2026",
                "canonical_url": "https://fbref.com/en/comps/20/2025-2026/2025-2026-Bundesliga-Stats",
            }
        ],
    )
    assert result == {"seeded": 1, "auto_resume": True}
    assert upserted == []
    assert reconciled == []
    assert cohorts == [("00000000-0000-0000-0000-000000000001", [])]
