from __future__ import annotations

import hashlib
import json

import pytest
import yaml

from scrapers.sofascore.all_mens_campaign import (
    CampaignScopeError,
    _digest,
    campaign_policy_id,
    candidate_ids_digest,
    load_exact_scope,
    render_scope_overlays,
    validate_campaign_snapshot,
    with_registry_refresh,
)
from scrapers.sofascore.catalog import SofaScoreCatalog
from scrapers.sofascore.workload_plan import WorkloadPlanError, team_count_band
from utils.medallion_config import _validate_competitions_schema


def _snapshot(
    *,
    team_count=20,
    gender="male",
    metadata_status="ready",
    season_metadata_status=None,
    kind="league",
):
    document = {
        "schema_version": 1,
        "candidate_count": 1,
        "policy_id": "unit-policy",
        "campaign_id": "unit-campaign",
        "tournaments": [{
            "unique_tournament_id": 17,
            "capture_key": "SS-17",
            "name": "Premier League",
            "slug": "premier-league",
            "page_path": "football/england/premier-league",
            "category": {"id": 1, "name": "England", "slug": "england"},
            "kind": kind,
            "metadata_status": metadata_status,
            "classification": {
                "sport": "football",
                "gender": gender,
                "age_group": "unknown",
                "team_level": "unknown",
                "status": "review_required",
                "exclusion_reasons": [],
                "evidence": [{
                    "type": "source_field",
                    "endpoint": "/unique-tournament/17",
                    "field": "gender",
                    "value": "M",
                }],
            },
            "eligibility_review": {
                "status": "approved",
                "confirmed": {
                    "age_group": "adult",
                    "team_level": "first_team",
                    "professional": True,
                },
                "reviewed_by": "unit-owner",
                "reviewed_at": "2026-08-21",
            },
            "seasons": [{
                "source_season_id": 76986,
                "source_name": "Premier League 25/26",
                "canonical_season": "2526",
                "season_format": "split_year",
                "start_year": 2025,
                "team_count": team_count,
                "metadata_status": season_metadata_status or metadata_status,
                "team_count_evidence": {
                    "type": "source_team_ids",
                    "endpoint": "/unique-tournament/17/season/76986/teams",
                    "count": team_count,
                    "team_ids_sha256": "a" * 64,
                } if team_count is not None else None,
            }],
        }],
    }
    raw = json.dumps(
        document, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()
    document["snapshot_id"] = hashlib.sha256(raw).hexdigest()
    return document


@pytest.mark.unit
def test_exact_scope_is_bound_to_one_pinned_ready_tournament_season(tmp_path):
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(_snapshot()), encoding="utf-8")

    scope = load_exact_scope(snapshot, tournament_id=17, source_season_id=76986)

    assert scope["capture_key"] == "SS-17"
    assert scope["campaign_id"] == "unit-campaign"
    assert scope["canonical_season"] == "2526"
    assert scope["team_count"] == 20
    assert len(scope["scope_digest"]) == 64


@pytest.mark.unit
def test_exact_scope_lists_the_other_native_seasons_of_its_canonical_season(tmp_path):
    """#2468: Copa Paraguay (13614) carries 98037 and 95576 under canonical
    2026.  The exact scope names the other native seasons of ITS canonical
    season: its committed-state DQ accepts their rows in the shared partition
    and fails closed on any other season.  A season that owns its canonical
    season alone lists none."""
    document = _snapshot()
    seasons = document["tournaments"][0]["seasons"]
    seasons.append({
        **seasons[0], "source_season_id": 95576, "source_name": "League 25/26 B",
    })
    seasons.append({
        **seasons[0], "source_season_id": 90001, "canonical_season": "2425",
        "start_year": 2024,
    })
    unsigned = dict(document)
    unsigned.pop("snapshot_id")
    document["snapshot_id"] = hashlib.sha256(json.dumps(
        unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()).hexdigest()
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(document), encoding="utf-8")

    first = load_exact_scope(snapshot, tournament_id=17, source_season_id=76986)
    second = load_exact_scope(snapshot, tournament_id=17, source_season_id=95576)
    alone = load_exact_scope(snapshot, tournament_id=17, source_season_id=90001)

    assert first["shared_source_season_ids"] == (95576,)
    assert second["shared_source_season_ids"] == (76986,)
    assert alone["shared_source_season_ids"] == ()
    # The knowledge is advisory, not an identity input: it stays out of the
    # scope digest, so run ids, evidence records and signed plans keep theirs.
    for scope in (first, second, alone):
        identity = {
            key: value for key, value in scope.items()
            if key not in ("scope_digest", "shared_source_season_ids")
        }
        assert scope["scope_digest"] == _digest(identity)
    paths = render_scope_overlays(first, tmp_path / "scope")
    assert paths.registry_path.is_file()


@pytest.mark.unit
def test_exact_scope_keeps_excluded_sibling_and_skips_malformed_sibling_ids(tmp_path):
    """#2468: a sibling season mapped to the same canonical season stays in
    ``shared_source_season_ids`` even if its metadata is ``excluded`` (e.g.,
    ``SS-799/2526`` with 95403 ready and 76139 excluded), while malformed
    sibling ids are ignored instead of failing the scope."""
    document = _snapshot()
    seasons = document["tournaments"][0]["seasons"]
    seasons.extend([
        {
            **seasons[0],
            "source_season_id": 76139,
            "metadata_status": "excluded",
            "team_count": None,
            "team_count_evidence": {
                "type": "source_team_ids_unavailable",
                "endpoint": "/unique-tournament/17/season/76139/teams",
                "reason": "schema_error",
            },
        },
        {**seasons[0], "source_season_id": 95576, "source_name": "League 25/26 B"},
        {**seasons[0], "source_season_id": "bad"},
        {**seasons[0], "source_season_id": True},
        {**seasons[0], "source_season_id": 0},
    ])
    unsigned = dict(document)
    unsigned.pop("snapshot_id")
    document["snapshot_id"] = hashlib.sha256(json.dumps(
        unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()).hexdigest()
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(document), encoding="utf-8")

    scope = load_exact_scope(snapshot, tournament_id=17, source_season_id=76986)

    assert scope["shared_source_season_ids"] == (95576, 76139)


@pytest.mark.unit
@pytest.mark.parametrize(
    "change, expected",
    [
        ({"snapshot_id": "0" * 64}, "snapshot digest"),
        ({"gender": "female"}, "confirmed male"),
        ({"team_count": None}, "team_count"),
        ({"metadata_status": "pending"}, "metadata_status"),
    ],
)
def test_exact_scope_fails_closed_before_paid_capture(tmp_path, change, expected):
    document = _snapshot()
    if "snapshot_id" in change:
        document["snapshot_id"] = change["snapshot_id"]
    else:
        tournament = document["tournaments"][0]
        if "gender" in change:
            tournament["classification"]["gender"] = change["gender"]
        if "team_count" in change:
            tournament["seasons"][0]["team_count"] = change["team_count"]
        if "metadata_status" in change:
            tournament["metadata_status"] = change["metadata_status"]
        unsigned = dict(document)
        unsigned.pop("snapshot_id")
        document["snapshot_id"] = hashlib.sha256(json.dumps(
            unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()).hexdigest()
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(CampaignScopeError, match=expected):
        load_exact_scope(snapshot, tournament_id=17, source_season_id=76986)


@pytest.mark.unit
def test_snapshot_revised_after_planning_still_loads_the_same_campaign_scope(
    tmp_path, caplog
):
    # #1354: metadata enrichment advances the snapshot between plan and run.
    snapshot = tmp_path / "snapshot.json"
    document = _snapshot()
    snapshot.write_text(json.dumps(document), encoding="utf-8")

    with caplog.at_level("WARNING"):
        scope = load_exact_scope(
            snapshot, tournament_id=17, source_season_id=76986,
            expected_snapshot_id="f" * 64,
            expected_campaign_id=document["campaign_id"],
        )

    assert scope["snapshot_id"] == document["snapshot_id"]
    assert "snapshot revised after planning (ffffffff->" in caplog.text


@pytest.mark.unit
def test_other_campaign_identity_is_still_refused(tmp_path):
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(_snapshot()), encoding="utf-8")

    with pytest.raises(CampaignScopeError, match="campaign identity changed"):
        load_exact_scope(
            snapshot, tournament_id=17, source_season_id=76986,
            expected_snapshot_id="f" * 64,
            expected_campaign_id="other-campaign",
        )


@pytest.mark.unit
def test_scope_overlays_are_single_tournament_and_catalog_valid(tmp_path):
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(_snapshot()), encoding="utf-8")
    scope = load_exact_scope(snapshot, tournament_id=17, source_season_id=76986)

    paths = render_scope_overlays(scope, tmp_path / "scope")

    catalog = SofaScoreCatalog.load(paths.registry_path)
    assert [item.canonical_id for item in catalog.tournaments] == ["SS-17"]
    assert catalog.tournaments[0].capture_allowed is True
    competitions = yaml.safe_load(paths.competitions_path.read_text())
    assert [item["id"] for item in competitions["competitions"]] == ["SS-17"]
    season = competitions["competitions"][0]["seasons"][0]
    assert season["id"] == 2526
    assert season["team_count"] == 20


def _pending_snapshot(tmp_path, **kwargs):
    document = _snapshot(
        team_count=None, season_metadata_status="pending", **kwargs
    )
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(document), encoding="utf-8")
    return snapshot


@pytest.mark.unit
def test_pending_season_is_refused_unless_the_refresh_lane_allows_it(tmp_path):
    # The history campaign only ever pays for a season whose team pages were
    # fetched; the refresh lane (F2) plans matches from Bronze evidence and is
    # the only caller allowed to take a pending season.
    snapshot = _pending_snapshot(tmp_path)

    with pytest.raises(CampaignScopeError, match="metadata_status must be ready"):
        load_exact_scope(snapshot, tournament_id=17, source_season_id=76986)

    scope = load_exact_scope(
        snapshot,
        tournament_id=17,
        source_season_id=76986,
        allow_pending_season=True,
    )

    assert scope["capture_key"] == "SS-17"
    assert scope["canonical_season"] == "2526"
    assert scope["team_count"] is None
    assert scope["team_count_evidence"] is None
    assert len(scope["scope_digest"]) == 64


@pytest.mark.unit
def test_excluded_season_stays_refused_even_for_the_refresh_lane(tmp_path):
    document = _snapshot(team_count=None, season_metadata_status="excluded")
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(CampaignScopeError, match="metadata_status must be ready"):
        load_exact_scope(
            snapshot,
            tournament_id=17,
            source_season_id=76986,
            allow_pending_season=True,
        )


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["league", "cup"])
def test_pending_season_overlays_carry_no_team_count_and_fail_closed_on_pages(
    tmp_path, kind, monkeypatch
):
    snapshot = _pending_snapshot(tmp_path, kind=kind)
    scope = load_exact_scope(
        snapshot,
        tournament_id=17,
        source_season_id=76986,
        allow_pending_season=True,
    )

    paths = render_scope_overlays(scope, tmp_path / "scope")

    # The registry overlay keeps the source season id (the match phase needs
    # it for its specs) but claims no team count it never measured.
    catalog = SofaScoreCatalog.load(paths.registry_path)
    season = catalog.resolve_source_season(17, "2526")
    assert season.season_id == 76986
    assert season.team_count is None
    registry_season = json.loads(paths.registry_path.read_text())[
        "tournaments"
    ][0]["seasons"][0]
    assert "team_count" not in registry_season
    assert "team_count_evidence" not in registry_season
    # The medallion overlay must still load (season_format drives the Bronze
    # partition label), yet its team count must not map onto any measured
    # band: page-evidence planning of a pending season fails closed.
    competitions = yaml.safe_load(paths.competitions_path.read_text())
    _validate_competitions_schema(competitions)
    season_config = competitions["competitions"][0]["seasons"][0]
    assert season_config["season_format"] == "split_year"
    assert season_config["team_count_pending"] is True
    from dags.utils import medallion_config
    monkeypatch.setattr(medallion_config, "load_competitions", lambda: competitions)
    with pytest.raises(medallion_config.MedallionConfigError, match="evidence is pending"):
        medallion_config.get_season_team_count("SS-17", "2526")


@pytest.mark.unit
def test_scope_overlay_leading_zero_season_resolves_team_count(tmp_path, monkeypatch):
    import yaml
    from dags.utils import medallion_config
    from dags.utils.medallion_config import _validate_competitions_schema

    from scrapers.sofascore.all_mens_campaign import _snapshot_digest

    doc = _snapshot()
    doc["tournaments"][0]["seasons"][0]["canonical_season"] = "0809"
    doc["tournaments"][0]["seasons"][0]["source_name"] = "08/09"
    doc["tournaments"][0]["seasons"][0]["start_year"] = 2008
    doc["tournaments"][0]["seasons"][0]["team_count"] = 36
    doc["tournaments"][0]["seasons"][0]["team_count_evidence"]["count"] = 36
    doc["snapshot_id"] = _snapshot_digest(doc)
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(doc), encoding="utf-8")

    scope = load_exact_scope(snapshot, tournament_id=17, source_season_id=76986)
    paths = render_scope_overlays(scope, tmp_path / "overlay")
    competitions = yaml.safe_load(paths.competitions_path.read_text())
    _validate_competitions_schema(competitions)
    monkeypatch.setattr(medallion_config, "load_competitions", lambda: competitions)
    assert medallion_config.get_season_team_count("SS-17", "0809") == 36


@pytest.mark.unit
@pytest.mark.parametrize("tournament_class", ["esoccer", "student"])
def test_scope_outside_the_denominator_queues_is_refused(tmp_path, tournament_class):
    from scrapers.sofascore.denominator import (
        CLASS_PRIORITY,
        Denominator,
        DenominatorRow,
    )

    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(_snapshot()), encoding="utf-8")
    denominator = Denominator(rows={17: DenominatorRow(
        tournament_id=17, capture_key="SS-17", name="x",
        tournament_class=tournament_class,
        queue_priority=CLASS_PRIORITY[tournament_class], basis="test",
    )})

    with pytest.raises(
        CampaignScopeError,
        match=rf"tournament 17 is outside the denominator queues \({tournament_class}\)",
    ):
        load_exact_scope(
            snapshot, tournament_id=17, source_season_id=76986,
            denominator=denominator,
        )
    # The committed file keeps the same scope admitted (17 is core there).
    assert load_exact_scope(
        snapshot, tournament_id=17, source_season_id=76986
    )["capture_key"] == "SS-17"


DAILY_LEAGUES = {8, 16, 17, 23, 34, 35, 203}
# Enabled registry leagues the live campaign snapshot already holds.
CAMPAIGN_REGISTRY_LEAGUES = (37, 38, 44, 52, 53, 182, 202, 238)


def _campaign_without_daily_leagues():
    """A policy-bound snapshot shaped like the live one: no daily league."""

    document = _snapshot()
    [row] = document["tournaments"]
    document["tournaments"] = [
        {**row, "unique_tournament_id": tid, "capture_key": f"SS-{tid}"}
        for tid in CAMPAIGN_REGISTRY_LEAGUES
    ]
    document["candidate_count"] = len(CAMPAIGN_REGISTRY_LEAGUES)
    policy = {
        "candidate_count": len(CAMPAIGN_REGISTRY_LEAGUES),
        "candidate_ids_sha256": candidate_ids_digest(document["tournaments"]),
    }
    document["policy_id"] = campaign_policy_id(policy)
    document["campaign_id"] = _digest({
        "policy_id": document["policy_id"],
        "candidate_ids_sha256": policy["candidate_ids_sha256"],
    })
    document.pop("snapshot_id")
    document["snapshot_id"] = _digest(document)
    validate_campaign_snapshot(document, policy)
    return document, policy


@pytest.mark.unit
def test_registry_overlay_adds_the_daily_leagues_under_the_same_campaign():
    base, policy = _campaign_without_daily_leagues()

    overlaid = with_registry_refresh(base)

    kept = len(CAMPAIGN_REGISTRY_LEAGUES)
    added = {row["unique_tournament_id"]: row for row in overlaid["tournaments"][kept:]}
    assert set(added) == DAILY_LEAGUES
    assert overlaid["tournaments"][:kept] == base["tournaments"]
    for field in ("campaign_id", "policy_id", "candidate_count"):
        assert overlaid[field] == base[field]
    unsigned = {key: value for key, value in overlaid.items() if key != "snapshot_id"}
    assert overlaid["snapshot_id"] == _digest(unsigned) != base["snapshot_id"]
    assert len(base["tournaments"]) == kept  # the input is not mutated
    epl = added[17]
    assert (epl["capture_key"], epl["lane"], epl["metadata_status"]) == (
        "SS-17", "registry_refresh", "ready"
    )
    assert [
        (s["source_season_id"], s["canonical_season"], s["start_year"], s["metadata_status"])
        for s in epl["seasons"]
    ] == [(96668, "2627", 2026, "pending"), (76986, "2526", 2025, "pending")]
    assert [s["start_year"] for s in added[16]["seasons"]] == [2026, 2022]
    # The overlay never passes as a snapshot of its own.
    with pytest.raises(CampaignScopeError):
        validate_campaign_snapshot(overlaid, policy)


@pytest.mark.unit
def test_registry_overlay_leaves_a_tournament_already_in_the_snapshot():
    base = _snapshot()  # holds 17 with its own ready season

    overlaid = with_registry_refresh(base)

    [epl] = [row for row in overlaid["tournaments"] if row["unique_tournament_id"] == 17]
    assert epl == base["tournaments"][0]


@pytest.mark.unit
def test_exact_scope_admits_a_daily_league_only_with_the_registry_overlay(tmp_path):
    base, _policy = _campaign_without_daily_leagues()
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(base), encoding="utf-8")

    # The history campaign reads the file alone: 17 stays refused.
    with pytest.raises(CampaignScopeError, match="exactly one tournament 17"):
        load_exact_scope(
            snapshot, tournament_id=17, source_season_id=96668,
            allow_pending_season=True,
        )
    scope = load_exact_scope(
        snapshot, tournament_id=17, source_season_id=96668,
        expected_campaign_id=base["campaign_id"],
        allow_pending_season=True, registry_overlay=True,
    )

    assert scope["campaign_id"] == base["campaign_id"]
    assert scope["snapshot_id"] == with_registry_refresh(base)["snapshot_id"]
    assert (scope["capture_key"], scope["canonical_season"], scope["team_count"]) == (
        "SS-17", "2627", None
    )
    paths = render_scope_overlays(scope, tmp_path / "scope")
    assert SofaScoreCatalog.load(paths.registry_path)


@pytest.mark.unit
def test_refresh_lane_targets_and_plans_the_daily_leagues(tmp_path):
    from dags.utils.sofascore_all_mens_state import (
        current_season_targets,
        plan_refresh_batch,
        read_refresh_snapshot,
    )

    base, policy = _campaign_without_daily_leagues()
    snapshot_path = tmp_path / "snapshot.json"
    policy_path = tmp_path / "policy.json"
    snapshot_path.write_text(json.dumps(base), encoding="utf-8")
    policy_path.write_text(json.dumps(policy), encoding="utf-8")

    snapshot = read_refresh_snapshot(snapshot_path, policy_path=policy_path)

    targets = {t.tournament_id: t for t in current_season_targets(snapshot, frozenset())}
    assert DAILY_LEAGUES < set(targets)
    assert targets[17].partition == ("SS-17", "2627")
    assert targets[16].partition == ("SS-16", "2026")
    [env] = plan_refresh_batch(
        snapshot, [("SS-17", "2627", 3, 1792024800, 3, 96668)],
        queue_mode="deadline", snapshot_path=str(snapshot_path),
        policy_path=str(policy_path),
    )
    assert env["SOFASCORE_TOURNAMENT_ID"] == "17"
    assert env["SOFASCORE_SOURCE_SEASON_ID"] == "96668"
    assert env["SOFASCORE_EXPECTED_CAMPAIGN_ID"] == base["campaign_id"]
    # The scope cycle re-derives the very snapshot the plan was made from.
    assert env["SOFASCORE_EXPECTED_SNAPSHOT_ID"] == snapshot["snapshot_id"]
    scope = load_exact_scope(
        snapshot_path, tournament_id=17, source_season_id=96668,
        expected_snapshot_id=env["SOFASCORE_EXPECTED_SNAPSHOT_ID"],
        expected_campaign_id=env["SOFASCORE_EXPECTED_CAMPAIGN_ID"],
        allow_pending_season=True, registry_overlay=True,
    )
    assert scope["snapshot_id"] == env["SOFASCORE_EXPECTED_SNAPSHOT_ID"]
