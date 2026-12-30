"""Behavioral tests for FotMob Stage 1 tail fixes and internal speedups."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from unittest.mock import Mock

import pytest

from scrapers.fotmob.domain import ScopeRef
from scrapers.fotmob.parsers import parse_season_bundle
from scrapers.fotmob.planner import RunMode
from scrapers.fotmob.raw_store import FotMobRawStore, RawTargetNotFound
from scrapers.fotmob.repository import (
    ManifestStatus,
    PARSER_VERSION,
    deterministic_target_batch_id,
)
from scrapers.fotmob.service import (
    FotMobIngestService,
    _is_calendar_unavailable_stub,
)
from scrapers.fotmob.transport import FetchOutcome, canonicalize_target
from tests.unit.scrapers.test_fotmob_service import _service


def _table_only_season_273() -> dict:
    """Minimal sanitized shape of 273=2013 - Apertura from live S3 raw."""
    table_block = [
        {
            "data": {
                "composite": True,
                "ccode": "CHI",
                "leagueId": 273,
                "leagueName": "Liga de Primera",
                "tables": [
                    {
                        "ccode": "CHI",
                        "leagueId": 830418,
                        "table": {
                            "all": [
                                {
                                    "id": 1001,
                                    "name": "Club A",
                                    "idx": 1,
                                    "played": 17,
                                    "wins": 11,
                                    "draws": 3,
                                    "losses": 3,
                                    "scoresStr": "30-15",
                                    "goalConDiff": 15,
                                    "pts": 36,
                                }
                            ]
                        },
                    }
                ],
            }
        }
    ]
    return {
        "QAData": [],
        "allAvailableSeasons": ["2026", "2013 - Apertura"],
        "details": {
            "id": 273,
            "type": "league",
            "name": "Liga de Primera",
            "selectedSeason": "2013 - Apertura",
            "latestSeason": "2026",
            "country": "CHI",
            "gender": "male",
        },
        "fixtures": {"hasNationalTeams": False, "hasOngoingMatch": False},
        "matches": None,
        "overview": {
            "hasOngoingMatch": False,
            "hasTotw": False,
            "leagueOverviewMatches": None,
            "matches": {"hasNationalTeams": False, "hasOngoingMatch": False},
            "season": "2026",
            "selectedSeason": "2013 - Apertura",
            "shotMap": None,
            "table": table_block,
            "topPlayers": {
                "byRating": {"seeAllLink": "/leagues/273/stats/rating"},
                "byGoals": {"seeAllLink": "/leagues/273/stats/goals"},
                "byAssists": {"seeAllLink": "/leagues/273/stats/assists"},
            },
        },
        "playoff": None,
        "seasons": [],
        "seostr": "liga-de-primera",
        "stats": {},
        "table": table_block,
        "tabs": ["overview", "table", "seasons"],
        "transfers": None,
    }


def test_table_only_season_273_is_recognized_as_calendar_unavailable():
    payload = _table_only_season_273()
    assert _is_calendar_unavailable_stub(payload) is True

    url = canonicalize_target(
        "leagues", {"id": 273, "season": "2013 - Apertura"}
    ).canonical_url
    svc, _, repo = _service({url: payload}, mode=RunMode.BACKFILL)
    op, bundle = svc.sync_season(273, "2013 - Apertura")
    assert bundle is None
    assert op.status == "retryable"
    assert not op.errors
    assert (
        op.metadata["calendar_unavailability"]["reason"]
        == "source_calendar_unavailable"
    )
    assert repo.commits[-1].status == ManifestStatus.RETRYABLE_FAILURE
    assert repo.commits[-1].error_code == "source_calendar_unavailable"


@pytest.mark.parametrize("variant", ["inline_players", "has_matches_list", "known_matches"])
def test_table_only_calendar_stub_fails_closed_on_real_data(variant):
    payload = _table_only_season_273()
    if variant == "inline_players":
        payload["overview"]["topPlayers"]["byRating"]["players"] = [{"id": 1}]
        assert _is_calendar_unavailable_stub(payload) is False
    elif variant == "has_matches_list":
        payload["matches"] = {"allMatches": []}
        assert _is_calendar_unavailable_stub(payload) is False
    url = canonicalize_target(
        "leagues", {"id": 273, "season": "2013 - Apertura"}
    ).canonical_url
    svc, _, repo = _service({url: payload}, mode=RunMode.BACKFILL)
    if variant == "known_matches":
        repo.has_committed_matches = Mock(return_value=True)
    op, bundle = svc.sync_season(273, "2013 - Apertura")
    assert bundle is None
    assert op.errors
    assert repo.commits[-1].status == ManifestStatus.SCHEMA_DRIFT


def test_parse_season_bundle_can_skip_json_path_inventory():
    payload = {
        "details": {"id": 47, "selectedSeason": "2025/2026"},
        "fixtures": {"allMatches": []},
    }
    bundle = parse_season_bundle(
        payload, ScopeRef(47, "2025/2026"), include_json_paths=False
    )
    assert bundle.json_paths == ()
    full_bundle = parse_season_bundle(
        payload, ScopeRef(47, "2025/2026"), include_json_paths=True
    )
    assert "$.details.selectedSeason" in full_bundle.json_paths


def test_raw_store_load_target_key_missing_and_valid(tmp_path):
    store = FotMobRawStore.from_uri(f"file://{tmp_path}")
    target = canonicalize_target("leagues", {"id": 47})
    with pytest.raises(RawTargetNotFound, match="No raw FotMob manifest"):
        store.load_target_key(target.target_key)
    raw_body = json.dumps({"details": {"id": 47}}).encode("utf-8")
    store.store(target, raw_body)
    loaded, record = store.load_target_key(target.target_key)
    assert loaded == raw_body
    assert record.target_key == target.target_key


def test_field_inventory_sampling_and_non_strict_unknown_paths():
    url = "https://www.fotmob.com/_next/data/build1/players/7.json"
    payload = {"pageProps": {"data": {"id": 7, "brandNewAdditiveField": 123}}}

    svc_zero, _, repo_zero = _service({url: payload})
    svc_zero.field_inventory_sample_rate = 0.0
    op_zero = svc_zero.sync_player_snapshots([7], build_id="build1")
    assert op_zero.ok
    assert not repo_zero.tables.get("fotmob_field_inventory")
    assert len(repo_zero.tables["fotmob_player_snapshots"]) == 1

    svc_warn, _, repo_warn = _service({url: payload})
    svc_warn.field_inventory_sample_rate = 1.0
    svc_warn.strict_unknown_paths = False
    op_warn = svc_warn.sync_player_snapshots([7], build_id="build1")
    assert op_warn.ok
    assert not op_warn.errors
    assert len(repo_warn.tables["fotmob_player_snapshots"]) == 1
    assert any(
        row["json_path"].endswith("brandNewAdditiveField")
        for row in repo_warn.tables["fotmob_field_inventory"]
    )


def test_304_fast_path_skips_reparse_for_player():
    url = "https://www.fotmob.com/_next/data/build1/players/9.json"
    payload = {"pageProps": {"data": {"id": 9, "name": "Test Player"}}}
    svc, transport, repo = _service({url: payload})
    first = svc.sync_player_snapshots([9], build_id="build1")
    assert first.ok and first.succeeded == 1
    assert len(repo.tables["fotmob_player_snapshots"]) == 1

    # Simulate HTTP 304 for the same content_hash: parser must not be re-run.
    base_fetch = transport.fetch_json(url)
    not_modified = replace(
        base_fetch,
        outcome=FetchOutcome.NOT_MODIFIED,
        http_status=304,
        json_data={"pageProps": {"data": {"broken": True}}},
    )
    transport.responses[url] = [not_modified]
    svc._player_snapshot_row = Mock(side_effect=AssertionError("must skip reparse on 304"))
    second = svc.sync_player_snapshots(
        [9], build_id="build1", force_refresh=True, capture_terminal_outcomes=True
    )
    assert second.ok and second.succeeded == 1
    assert second.metadata["terminal_outcomes"] == [
        {"player_id": 9, "status": ManifestStatus.NOT_MODIFIED.value}
    ]
    assert len(repo.tables["fotmob_player_snapshots"]) == 1
    assert repo.commits[-1].batch_id == deterministic_target_batch_id(
        base_fetch.target_key, base_fetch.content_hash, PARSER_VERSION
    )


def test_table_only_273_enters_calendar_recheck_and_returns_partial_success(monkeypatch):
    from scrapers.fotmob.planner import ScopeAttemptState
    from tests.unit.scrapers.test_run_fotmob_scraper import (
        TestFotmobNativeRunner,
        _run_native_admitted,
    )
    from tests.unit.scrapers.test_fotmob_service import _league_payload

    mod = TestFotmobNativeRunner._module()
    monkeypatch.setenv(mod.WRITER_LOCK_ENV, "0")
    svc, transport, repo = _service({}, mode=RunMode.BACKFILL)
    profile = _league_payload("2025")
    profile["details"].update(id=273, latestSeason="2025")
    profile["allAvailableSeasons"] = ["2025", "2013 - Apertura"]
    stub_273 = _table_only_season_273()
    transport.responses.update(
        {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 273, "name": "Liga de Primera"}]}]
            },
            canonicalize_target("leagues", {"id": 273}).canonical_url: profile,
            canonicalize_target(
                "leagues", {"id": 273, "season": "2013 - Apertura"}
            ).canonical_url: stub_273,
        }
    )
    # Run 1: first observation of 273=2013 - Apertura alone in wave records
    # retryable source_calendar_unavailable (NOT terminal) with rc=1 per #2700.
    args = mod._argument_parser().parse_args(
        [
            "--mode",
            "backfill",
            "--catalog-contract",
            "fotmob-catalog-v1",
            "--entities",
            "season,matches",
        ]
    )
    first_rc, first_report = _run_native_admitted(mod, args, service=svc)
    assert first_rc == 1
    assert first_report["status"] == "incomplete"
    assert first_report["selection"]["completed_scopes"] == []
    first_attempt = next(
        a
        for a in first_report["selection"]["scope_attempts"]
        if a["source_season_key"] == "2013 - Apertura"
    )
    assert first_attempt["outcome"] == "retryable"
    assert first_attempt["reason"] == "source_calendar_unavailable"

    # Run 2: only 273=2013 - Apertura is due for recheck; #2700 handles it
    # natively as calendar_recheck_scopes -> partial_success (rc=0).
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    previous = ScopeAttemptState(
        competition_id=273,
        source_season_key="2013 - Apertura",
        plan_signature=first_attempt["plan_signature"],
        attempt_count=1,
        last_attempt_at=now - timedelta(days=2),
        next_retry_at=now - timedelta(hours=1),
        outcome="retryable",
        reason="source_calendar_unavailable",
        attempt_identities=tuple(first_attempt["attempt_identities"]),
    )
    repo.scope_attempt_states = lambda *a, **kw: {(273, "2013 - Apertura"): previous}
    second_rc, second_report = _run_native_admitted(mod, args, service=svc)
    assert second_rc == 0, second_report["errors"]
    assert second_report["status"] == "partial_success"
    assert second_report["selection"]["completed_scopes"] == []
    assert second_report["selection"]["calendar_recheck_scopes"] == [
        "273=2013 - Apertura"
    ]
