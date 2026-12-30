"""Unit tests for Russian scope expansion and women's football retirement (#2883, #2888)."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog

from identity.backbone import run_backbone_resolution
from identity.backbone_models import (
    CompetitionInput,
    MatchInput,
    ReepBridgeIndex,
    SeasonInput,
    TeamInput,
    extract_parent_club_name,
    normalize_team_name,
    team_ref_key,
)
from identity.clubelo import (
    ClubEloClubInput,
    ClubEloMatchInput,
    run_clubelo_resolution,
)
from identity.contracts import classify_stratum, load_competition_tiers
from identity.daily_extract import (
    DailySliceConfig,
    ESPN_COMP_SLUGS,
    FBREF_COMP_IDS,
    FOTMOB_COMP_IDS,
    SOFASCORE_COMP_IDS,
    TM_COMP_IDS,
    extract_p1_backbone_live,
)
from identity.daily_resolver import _merge_p2_cache_parquet, build_incremental_resolve_fn
from identity.ids import SourceRefKey, allocate_entity_id
from identity.lifecycle import has_active_female_scope, retire_female_scope
from identity.pipeline import IncrementalPipelineConfig, run_incremental_pipeline
from identity.snapshot import InputSliceManifest, TableSliceEntry
from identity.staff_models import verify_p4a_invariants
from identity.store import (
    IdentityStore,
    SourceRefRecord,
    add_review_item_deduped,
    reconcile_cluster,
    upsert_canonical_match,
    upsert_club_team,
    upsert_season_phase,
    verify_backbone_invariants,
)
from identity.views import apply_trino_views_duckdb
from identity.writer import IdentityIcebergWriter
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter


def _local_iceberg_writer(tmp_path: Path) -> IdentityIcebergWriter:
    wh = tmp_path / "warehouse"
    wh.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "local_test",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": wh.as_uri(),
            },
        )

    bronze = PyIcebergBronzeWriter(catalog_factory=factory)
    return IdentityIcebergWriter(bronze, database="identity")


def test_competition_lists_and_women_gate_config():
    cfg = load_competition_tiers()
    assert cfg["strata"]["women"]["gate_enabled"] is False
    # Gender isolation stratum classification stays intact for veto tests.
    assert classify_stratum(tier=1, gender="female", age_group="senior") == ("women", [])

    # Female / mixed competitions removed from live extractor lists.
    for cid in ("9227", "9294", "9907", "9134", "10178", "9906"):
        assert cid not in FOTMOB_COMP_IDS
    assert "28368" not in SOFASCORE_COMP_IDS

    # Russian competitions added across all 5 non-WhoScored sources.
    assert {"203", "204", "91", "397"}.issubset(SOFASCORE_COMP_IDS)
    assert {"63", "9333", "338", "193", "195"}.issubset(FOTMOB_COMP_IDS)
    assert {"rus.1", "rus.1.promotion.relegation"}.issubset(ESPN_COMP_SLUGS)
    assert "30" in FBREF_COMP_IDS
    assert {"RU1", "RUSR", "RU2", "RUP", "RUSS"}.issubset(TM_COMP_IDS)


def test_russian_team_normalization_and_no_non_russian_regression():
    assert normalize_team_name("Zenit") == normalize_team_name("FC Zenit") == normalize_team_name("Zenit St. Petersburg")
    assert normalize_team_name("Zenit") != normalize_team_name("Zenit Penza")

    assert (
        normalize_team_name("Samara")
        == normalize_team_name("Krylia Sovetov")
        == normalize_team_name("Kryliya Sovetov")
        == normalize_team_name("Krylya Sovetov Samara")
    )
    assert (
        normalize_team_name("Pari Nizhny Novgorod")
        == normalize_team_name("FC Nizhniy Novgorod")
        == normalize_team_name("Nizhny Novgorod")
    )
    assert normalize_team_name("Pari Nizhny Novgorod") != normalize_team_name("Volna Nizhny Novgorod")
    assert normalize_team_name("Gazovik Orenburg") == normalize_team_name("FC Orenburg")
    assert (
        normalize_team_name("Terek Grozny")
        == normalize_team_name("FK Akhmat")
        == normalize_team_name("Akhmat Grozny")
    )
    assert normalize_team_name("Akron Togliatti") == normalize_team_name("Akron Tolyatti")
    assert normalize_team_name("Lok Moskva") == normalize_team_name("Lokomotiv Moscow")
    assert (
        normalize_team_name("Dinamo Moscow")
        == normalize_team_name("Dynamo Moskva")
        == normalize_team_name("Dynamo Moscow")
    )
    assert normalize_team_name("Dinamo Makhachkala") == normalize_team_name("Makhachkala")
    assert normalize_team_name("Dinamo Makhachkala") != normalize_team_name("Dinamo Moscow")
    assert normalize_team_name("Dinamo Makhachkala") != normalize_team_name("Legion Makhachkala")
    assert normalize_team_name("Sverdlovsk") == normalize_team_name("Ural") == normalize_team_name("Ural Yekaterinburg")
    assert normalize_team_name("Tula") == normalize_team_name("Arsenal Tula")
    assert normalize_team_name("PFC Sochi") == normalize_team_name("Sochi")

    # Non-Russian club parent name stays untouched (transliteration.yaml unchanged).
    assert extract_parent_club_name("Dinamo Zagreb") == "dinamo zagreb"


def test_russian_competitions_and_playoff_matches_resolve_without_collision():
    comps = [
        # RPL
        CompetitionInput("sofascore", "203", "Premier League", country_raw="RU"),
        CompetitionInput("fotmob", "63", "Premier League", country_raw="RUS"),
        CompetitionInput("espn", "rus.1", "rus.1"),
        CompetitionInput("fbref", "30", "Russian Premier League"),
        CompetitionInput("transfermarkt", "RU1", "Premier Liga", country_raw="Russia"),
        # RPL Playoff
        CompetitionInput("fotmob", "9333", "Premier League Qualification", country_raw="RUS"),
        CompetitionInput("espn", "rus.1.promotion.relegation", "rus.1.promotion.relegation"),
        CompetitionInput("transfermarkt", "RUSR", "Relegation Premier Liga", country_raw="Russia"),
        # First League
        CompetitionInput("sofascore", "204", "First League", country_raw="RU"),
        CompetitionInput("fotmob", "338", "1. Division", country_raw="RUS"),
        CompetitionInput("transfermarkt", "RU2", "1.Division", country_raw="Russia"),
        # Russian Cup
        CompetitionInput("sofascore", "91", "Russian Cup", country_raw="RU"),
        CompetitionInput("fotmob", "193", "Russian Cup", country_raw="RUS"),
        CompetitionInput("transfermarkt", "RUP", "Russian Cup", country_raw="Russia"),
        # Russian Super Cup
        CompetitionInput("sofascore", "397", "Super Cup", country_raw="RU"),
        CompetitionInput("fotmob", "195", "Super Cup", country_raw="RUS"),
        CompetitionInput("transfermarkt", "RUSS", "Russian Super Cup", country_raw="Russia"),
    ]
    seasons = [
        SeasonInput("sofascore", "203", "s203", "2526"),
        SeasonInput("fotmob", "63", "2025/2026", "2025/2026"),
        SeasonInput("espn", "rus.1", "2025:2526", "2526", season_year=2025, season_format_hint="split_year"),
        SeasonInput("fbref", "30", "2526", "2526"),
        SeasonInput("transfermarkt", "RU1", "2025", "2526", season_format_hint="split_year"),
        SeasonInput("fotmob", "9333", "2025/2026", "2025/2026"),
        SeasonInput("espn", "rus.1.promotion.relegation", "2025:2526", "2526", season_year=2025, season_format_hint="split_year"),
        SeasonInput("transfermarkt", "RUSR", "2025", "2526", season_format_hint="split_year"),
        SeasonInput("sofascore", "204", "s204", "2526"),
        SeasonInput("fotmob", "338", "2025/2026", "2025/2026"),
        SeasonInput("transfermarkt", "RU2", "2025", "2526", season_format_hint="split_year"),
        SeasonInput("sofascore", "91", "s91", "2526"),
        SeasonInput("fotmob", "193", "2025/2026", "2025/2026"),
        SeasonInput("transfermarkt", "RUP", "2025", "2526", season_format_hint="split_year"),
        SeasonInput("sofascore", "397", "s397", "2526"),
        SeasonInput("fotmob", "195", "2025/2026", "2025/2026"),
        SeasonInput("transfermarkt", "RUSS", "2025", "2526", season_format_hint="split_year"),
    ]
    teams = [
        TeamInput("sofascore", "2321", "Zenit St. Petersburg", country_raw="RU", competition_ids=("203", "91", "397"), season_refs=(("203", "s203"),)),
        TeamInput("sofascore", "24118", "FC Orenburg", country_raw="RU", competition_ids=("203",), season_refs=(("203", "s203"),)),
        TeamInput("fotmob", "8716", "Zenit St. Petersburg", country_raw="RUS", competition_ids=("63", "193", "195"), season_refs=(("63", "2025/2026"),)),
        TeamInput("fotmob", "100001", "FC Orenburg", country_raw="RUS", competition_ids=("63", "9333"), season_refs=(("63", "2025/2026"), ("9333", "2025/2026"))),
        TeamInput("fotmob", "100002", "Ural", country_raw="RUS", competition_ids=("338", "9333"), season_refs=(("338", "2025/2026"), ("9333", "2025/2026"))),
        TeamInput("sofascore", "5001", "Ural Yekaterinburg", country_raw="RU", competition_ids=("203", "204"), season_refs=(("203", "s203"), ("204", "s204"))),
        TeamInput("espn", "es_zen", "Zenit St Petersburg", competition_ids=("rus.1",), season_refs=(("rus.1", "2025:2526"),)),
        TeamInput("espn", "es_orn", "Gazovik Orenburg", competition_ids=("rus.1", "rus.1.promotion.relegation"), season_refs=(("rus.1", "2025:2526"), ("rus.1.promotion.relegation", "2025:2526"))),
        TeamInput("espn", "es_url", "FC Ural Ekaterinburg", competition_ids=("rus.1", "rus.1.promotion.relegation"), season_refs=(("rus.1", "2025:2526"), ("rus.1.promotion.relegation", "2025:2526"))),
    ]
    # 3 regular/cup matches for each club + 1 playoff match linking SofaScore 203 <-> FotMob 9333 <-> ESPN playoff.
    matches = [
        MatchInput("sofascore", "ss_m1", "203", "s203", "2321", "Zenit St. Petersburg", "24118", "FC Orenburg", "2025-08-01", home_score_regular=2, away_score_regular=0, raw_status="finished"),
        MatchInput("sofascore", "ss_m2", "203", "s203", "24118", "FC Orenburg", "2321", "Zenit St. Petersburg", "2025-08-15", home_score_regular=1, away_score_regular=3, raw_status="finished"),
        MatchInput("sofascore", "ss_m3", "203", "s203", "2321", "Zenit St. Petersburg", "24118", "FC Orenburg", "2025-09-01", home_score_regular=1, away_score_regular=0, raw_status="finished"),
        MatchInput("sofascore", "ss_u1", "203", "s203", "2321", "Zenit St. Petersburg", "5001", "Ural Yekaterinburg", "2025-09-15", home_score_regular=3, away_score_regular=0, raw_status="finished"),
        MatchInput("sofascore", "ss_u2", "203", "s203", "5001", "Ural Yekaterinburg", "2321", "Zenit St. Petersburg", "2025-10-01", home_score_regular=1, away_score_regular=2, raw_status="finished"),
        MatchInput("sofascore", "ss_u3", "203", "s203", "24118", "FC Orenburg", "5001", "Ural Yekaterinburg", "2025-10-15", home_score_regular=0, away_score_regular=0, raw_status="finished"),
        MatchInput("sofascore", "ss_po", "203", "s203", "24118", "FC Orenburg", "5001", "Ural Yekaterinburg", "2026-05-20", home_score_regular=2, away_score_regular=1, raw_status="finished"),
        MatchInput("fotmob", "fm_m1", "63", "2025/2026", "8716", "Zenit St. Petersburg", "100001", "FC Orenburg", "2025-08-01", home_score_regular=2, away_score_regular=0, raw_status="fulltime"),
        MatchInput("fotmob", "fm_m2", "63", "2025/2026", "100001", "FC Orenburg", "8716", "Zenit St. Petersburg", "2025-08-15", home_score_regular=1, away_score_regular=3, raw_status="fulltime"),
        MatchInput("fotmob", "fm_m3", "63", "2025/2026", "8716", "Zenit St. Petersburg", "100001", "FC Orenburg", "2025-09-01", home_score_regular=1, away_score_regular=0, raw_status="fulltime"),
        MatchInput("fotmob", "fm_u1", "63", "2025/2026", "8716", "Zenit St. Petersburg", "100002", "Ural", "2025-09-15", home_score_regular=3, away_score_regular=0, raw_status="fulltime"),
        MatchInput("fotmob", "fm_u2", "63", "2025/2026", "100002", "Ural", "8716", "Zenit St. Petersburg", "2025-10-01", home_score_regular=1, away_score_regular=2, raw_status="fulltime"),
        MatchInput("fotmob", "fm_u3", "63", "2025/2026", "100001", "FC Orenburg", "100002", "Ural", "2025-10-15", home_score_regular=0, away_score_regular=0, raw_status="fulltime"),
        MatchInput("fotmob", "fm_po", "9333", "2025/2026", "100001", "FC Orenburg", "100002", "Ural", "2026-05-20", home_score_regular=2, away_score_regular=1, raw_status="fulltime"),
        MatchInput("espn", "es_m1", "rus.1", "2025:2526", "es_zen", "Zenit St Petersburg", "es_orn", "Gazovik Orenburg", "2025-08-01", season_year=2025, home_score_regular=2, away_score_regular=0, raw_status="STATUS_FULL_TIME"),
        MatchInput("espn", "es_m2", "rus.1", "2025:2526", "es_orn", "Gazovik Orenburg", "es_zen", "Zenit St Petersburg", "2025-08-15", season_year=2025, home_score_regular=1, away_score_regular=3, raw_status="STATUS_FULL_TIME"),
        MatchInput("espn", "es_m3", "rus.1", "2025:2526", "es_zen", "Zenit St Petersburg", "es_orn", "Gazovik Orenburg", "2025-09-01", season_year=2025, home_score_regular=1, away_score_regular=0, raw_status="STATUS_FULL_TIME"),
        MatchInput("espn", "es_u1", "rus.1", "2025:2526", "es_zen", "Zenit St Petersburg", "es_url", "FC Ural Ekaterinburg", "2025-09-15", season_year=2025, home_score_regular=3, away_score_regular=0, raw_status="STATUS_FULL_TIME"),
        MatchInput("espn", "es_u2", "rus.1", "2025:2526", "es_url", "FC Ural Ekaterinburg", "es_zen", "Zenit St Petersburg", "2025-10-01", season_year=2025, home_score_regular=1, away_score_regular=2, raw_status="STATUS_FULL_TIME"),
        MatchInput("espn", "es_u3", "rus.1", "2025:2526", "es_orn", "Gazovik Orenburg", "es_url", "FC Ural Ekaterinburg", "2025-10-15", season_year=2025, home_score_regular=0, away_score_regular=0, raw_status="STATUS_FULL_TIME"),
        MatchInput("espn", "es_po", "rus.1.promotion.relegation", "2025:2526", "es_orn", "Gazovik Orenburg", "es_url", "FC Ural Ekaterinburg", "2026-05-20", season_year=2025, home_score_regular=2, away_score_regular=1, raw_status="STATUS_FULL_TIME"),
    ]
    # Reep falsely claims Russian Cup == Russian Super Cup; guard must block merging distinct canonical keys.
    bad_reep = ReepBridgeIndex(
        release_id="2026-12-18.1",
        competitions={("sofascore", "91"): "bad_cup_merge", ("sofascore", "397"): "bad_cup_merge"},
    )
    with IdentityStore(":memory:") as store:
        res = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            reep_index=bad_reep,
            use_reep_evidence=True,
        )
        assert res.competition_clusters == 5
        assert res.invariants["all_ok"] is True
        assert res.invariants["same_source_duplicate_violations"] == 0

        # Verify playoff match linked 1-to-1 across all 3 sources.
        po_eids = {
            res.match_entity_by_ref[k]
            for k in res.match_entity_by_ref
            if k.source_id in ("ss_po", "fm_po", "es_po")
        }
        assert len(po_eids) == 1

        # Verify Russian Cup and Super Cup stayed distinct despite bad Reep bridge.
        cup_eid = res.comp_entity_by_ref[SourceRefKey("sofascore", "tournament_id", "global", "91")]
        scup_eid = res.comp_entity_by_ref[SourceRefKey("sofascore", "tournament_id", "global", "397")]
        assert cup_eid != scup_eid


def test_clubelo_provisional_russian_club_promoted_and_redirected():
    ce_clubs = [
        ClubEloClubInput("Zenit", "Zenit", "Zenit", country="RUS", level=1),
        ClubEloClubInput("TerekGrozny", "TerekGrozny", "Terek Grozny", country="RUS", level=1),
        ClubEloClubInput("LokMoskva", "LokMoskva", "Lok Moskva", country="RUS", level=1),
    ]
    ce_matches = [
        ClubEloMatchInput("clubelo_result", "cr:2025-08-01:Zenit:TerekGrozny", date(2025, 8, 1), "Zenit", "TerekGrozny", "Zenit", "TerekGrozny", "Zenit", "Terek Grozny", "RUS", "RUS", 2, 0),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-08:Zenit:LokMoskva", date(2025, 8, 8), "Zenit", "LokMoskva", "Zenit", "LokMoskva", "Zenit", "Lok Moskva", "RUS", "RUS", 1, 1),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-15:TerekGrozny:Zenit", date(2025, 8, 15), "TerekGrozny", "Zenit", "TerekGrozny", "Zenit", "Terek Grozny", "Zenit", "RUS", "RUS", 0, 1),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-22:LokMoskva:Zenit", date(2025, 8, 22), "LokMoskva", "Zenit", "LokMoskva", "Zenit", "Lok Moskva", "Zenit", "RUS", "RUS", 1, 2),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-29:TerekGrozny:LokMoskva", date(2025, 8, 29), "TerekGrozny", "LokMoskva", "TerekGrozny", "LokMoskva", "Terek Grozny", "Lok Moskva", "RUS", "RUS", 1, 0),
        ClubEloMatchInput("clubelo_result", "cr:2025-09-05:LokMoskva:TerekGrozny", date(2025, 9, 5), "LokMoskva", "TerekGrozny", "LokMoskva", "TerekGrozny", "Lok Moskva", "Terek Grozny", "RUS", "RUS", 2, 0),
    ]
    with IdentityStore(":memory:") as store:
        # Run 1: before Russian P1 teams exist -> all 3 ClubElo clubs become standalone provisional entities.
        r1 = run_clubelo_resolution(store, ce_clubs, ce_matches, run_id="ce_run1")
        assert r1.clubs_standalone_provisional == 3
        old_zenit_eid = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_system='clubelo' AND source_id='Zenit'"
        ).fetchone()[0]

        # Run 2: add canonical P1 Russian teams & matches (>= 3 signatures each), then re-run ClubElo.
        canon_ids: dict[str, str] = {}
        for src_id, name in (("2321", "Zenit St. Petersburg"), ("34425", "Akhmat Grozny"), ("2320", "Lokomotiv Moscow")):
            eid, _ = reconcile_cluster(
                store,
                "p1_rus",
                "team",
                [SourceRefRecord(team_ref_key("sofascore", src_id), "team", name, gender="male", age_group="senior", country_code="RUS")],
                canonical_name=name,
                gender="male",
                age_group="senior",
                country_code="RUS",
                bypass_circuit_breaker=True,
            )
            upsert_club_team(
                store,
                team_entity_id=eid,
                club_entity_id=None,
                team_kind="first",
                gender="male",
                age_group="senior",
                country_code="RUS",
                display_name=name,
            )
            canon_ids[src_id] = eid

        for idx, (mdate, hid, aid, hg, ag) in enumerate(
            [
                (date(2025, 8, 1), "2321", "34425", 2, 0),
                (date(2025, 8, 8), "2321", "2320", 1, 1),
                (date(2025, 8, 15), "34425", "2321", 0, 1),
                (date(2025, 8, 22), "2320", "2321", 1, 2),
                (date(2025, 8, 29), "34425", "2320", 1, 0),
                (date(2025, 9, 5), "2320", "34425", 2, 0),
            ]
        ):
            meid, _ = reconcile_cluster(
                store,
                "p1_rus",
                "match",
                [SourceRefRecord(SourceRefKey("sofascore", "match_id", "global", f"ru_m{idx}"), "match", f"M{idx}", gender="male", age_group="senior")],
                canonical_name=f"M{idx}",
                gender="male",
                age_group="senior",
                bypass_circuit_breaker=True,
            )
            upsert_canonical_match(
                store,
                match_entity_id=meid,
                competition_entity_id=None,
                season_entity_id=None,
                phase_entity_id=None,
                home_team_entity_id=canon_ids[hid],
                away_team_entity_id=canon_ids[aid],
                match_date_utc=mdate,
                kickoff_utc=None,
                home_score_regular=hg,
                away_score_regular=ag,
                home_score_extra_time=None,
                away_score_extra_time=None,
                home_score_penalties=None,
                away_score_penalties=None,
                match_status="completed",
                is_neutral_venue=False,
                stratum="top_leagues",
                edge_case_tags=["top_leagues"],
                confidence_tier="A",
                created_run_id="p1_rus",
            )

        r2 = run_clubelo_resolution(store, ce_clubs, ce_matches, run_id="ce_run2")
        assert r2.clubs_linked_to_canonical == 3
        assert r2.invariants["all_ok"] is True

        # Old provisional Zenit entity is merged & redirected to canonical P1 Zenit.
        old_status, merged_into = store.con.execute(
            "SELECT status, merged_into_id FROM entity WHERE entity_id = ?",
            [old_zenit_eid],
        ).fetchone()
        assert old_status == "merged"
        assert merged_into == canon_ids["2321"]
        assert store.resolve_redirect(old_zenit_eid) == canon_ids["2321"]
        # Auditability: merge decision_log row & change_feed event recorded.
        merge_dec_cnt = store.con.execute(
            """
            SELECT COUNT(*) FROM decision_log
            WHERE action = 'merge' AND subject_entity_id = ? AND target_entity_id = ?
              AND reason_code = 'clubelo_provisional_promoted_to_canonical'
            """,
            [old_zenit_eid, canon_ids["2321"]],
        ).fetchone()[0]
        assert merge_dec_cnt == 1
        chg_cnt = store.con.execute(
            """
            SELECT COUNT(*) FROM change_feed
            WHERE event_type = 'merge' AND old_entity_id = ? AND new_entity_id = ?
            """,
            [old_zenit_eid, canon_ids["2321"]],
        ).fetchone()[0]
        assert chg_cnt == 1

        # Zero orphan provisional duplicates remain in active/provisional entity rows.
        orphan_prov = store.con.execute(
            "SELECT COUNT(*) FROM entity WHERE entity_type='team' AND status IN ('active','provisional') AND is_provisional=true"
        ).fetchone()[0]
        assert orphan_prov == 0
        assert verify_backbone_invariants(store)["all_ok"] is True

        # Run 3 replay produces 0 new writes.
        r3 = run_clubelo_resolution(store, ce_clubs, ce_matches, run_id="ce_run3")
        assert r3.store_stats["added_xrefs"] == 0
        assert r3.store_stats["created_entities"] == 0


def test_retire_female_scope_preserves_shared_and_replays_zero_diff(tmp_path: Path):
    db_path = tmp_path / "identity.duckdb"
    writer = _local_iceberg_writer(tmp_path)

    # Seed store with men's + women's scope, shared Arsenal club, women-only club, shared & women-only venues/refs.
    with IdentityStore(db_path) as store:
        # Shared club Arsenal
        ars_club, _ = reconcile_cluster(
            store, "seed", "club",
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "parent_club", "9825"), "club", "Arsenal", country_code="ENG")],
            canonical_name="Arsenal", country_code="ENG", bypass_circuit_breaker=True,
        )
        # Women-only club Angel City FC (W)
        ac_club, _ = reconcile_cluster(
            store, "seed", "club",
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "parent_club", "99999"), "club", "Angel City FC (W)", country_code="USA")],
            canonical_name="Angel City FC (W)", country_code="USA", bypass_circuit_breaker=True,
        )
        # Competitions: EPL (male) & WSL (female)
        epl_cmp, _ = reconcile_cluster(
            store, "seed", "competition",
            [SourceRefRecord(SourceRefKey("fotmob", "competition_id", "global", "47"), "competition", "ENG-Premier League", gender="male", age_group="senior", country_code="ENG")],
            canonical_name="ENG-Premier League", gender="male", age_group="senior", country_code="ENG", bypass_circuit_breaker=True,
        )
        wsl_cmp, _ = reconcile_cluster(
            store, "seed", "competition",
            [SourceRefRecord(SourceRefKey("fotmob", "competition_id", "global", "9227"), "competition", "ENG-WSL", gender="female", age_group="senior", country_code="ENG")],
            canonical_name="ENG-WSL", gender="female", age_group="senior", country_code="ENG", bypass_circuit_breaker=True,
        )
        # Seasons & phases
        epl_sea, _ = reconcile_cluster(
            store, "seed", "season",
            [SourceRefRecord(SourceRefKey("fotmob", "season_entity", epl_cmp, "2025-26:2025/2026"), "season", "2025-26")],
            canonical_name="2025-26", bypass_circuit_breaker=True,
        )
        epl_phs, _ = reconcile_cluster(
            store, "seed", "season_phase",
            [SourceRefRecord(SourceRefKey("fotmob", "season_key", "47", "2025/2026"), "season_phase", "2025-26")],
            canonical_name="2025-26", bypass_circuit_breaker=True,
        )
        upsert_season_phase(store, phase_entity_id=epl_phs, season_entity_id=epl_sea, competition_entity_id=epl_cmp, canonical_season_key="2025-26", season_format="split_year", phase_name="full")

        wsl_sea, _ = reconcile_cluster(
            store, "seed", "season",
            [SourceRefRecord(SourceRefKey("fotmob", "season_entity", wsl_cmp, "2025-26:2025/2026"), "season", "2025-26")],
            canonical_name="2025-26", bypass_circuit_breaker=True,
        )
        wsl_phs, _ = reconcile_cluster(
            store, "seed", "season_phase",
            [SourceRefRecord(SourceRefKey("fotmob", "season_key", "9227", "2025/2026"), "season_phase", "2025-26")],
            canonical_name="2025-26", bypass_circuit_breaker=True,
        )
        upsert_season_phase(store, phase_entity_id=wsl_phs, season_entity_id=wsl_sea, competition_entity_id=wsl_cmp, canonical_season_key="2025-26", season_format="split_year", phase_name="full")

        # Teams
        ars_men, _ = reconcile_cluster(
            store, "seed", "team",
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "global", "9825"), "team", "Arsenal", gender="male", age_group="senior", country_code="ENG")],
            canonical_name="Arsenal", gender="male", age_group="senior", country_code="ENG", bypass_circuit_breaker=True,
        )
        upsert_club_team(store, team_entity_id=ars_men, club_entity_id=ars_club, team_kind="first", gender="male", age_group="senior", country_code="ENG", display_name="Arsenal")

        ars_women, _ = reconcile_cluster(
            store, "seed", "team",
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "global", "98250"), "team", "Arsenal (W)", gender="female", age_group="senior", country_code="ENG")],
            canonical_name="Arsenal (W)", gender="female", age_group="senior", country_code="ENG", bypass_circuit_breaker=True,
        )
        upsert_club_team(store, team_entity_id=ars_women, club_entity_id=ars_club, team_kind="women", gender="female", age_group="senior", country_code="ENG", display_name="Arsenal (W)")

        ac_women, _ = reconcile_cluster(
            store, "seed", "team",
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "global", "99999"), "team", "Angel City FC (W)", gender="female", age_group="senior", country_code="USA")],
            canonical_name="Angel City FC (W)", gender="female", age_group="senior", country_code="USA", bypass_circuit_breaker=True,
        )
        upsert_club_team(store, team_entity_id=ac_women, club_entity_id=ac_club, team_kind="women", gender="female", age_group="senior", country_code="USA", display_name="Angel City FC (W)")

        # Matches
        m_men, _ = reconcile_cluster(
            store, "seed", "match",
            [SourceRefRecord(SourceRefKey("fotmob", "match_id", "global", "fm_men_1"), "match", "Arsenal vs Men Opp", gender="male", age_group="senior")],
            canonical_name="Arsenal vs Men Opp", gender="male", age_group="senior", bypass_circuit_breaker=True,
        )
        upsert_canonical_match(store, match_entity_id=m_men, competition_entity_id=epl_cmp, season_entity_id=epl_sea, phase_entity_id=epl_phs, home_team_entity_id=ars_men, away_team_entity_id=None, match_date_utc=date(2025, 10, 1), kickoff_utc=None, home_score_regular=2, away_score_regular=1, home_score_extra_time=None, away_score_extra_time=None, home_score_penalties=None, away_score_penalties=None, match_status="completed", is_neutral_venue=False, stratum="top_leagues", edge_case_tags=[], confidence_tier="A", created_run_id="seed")

        m_women, _ = reconcile_cluster(
            store, "seed", "match",
            [SourceRefRecord(SourceRefKey("fotmob", "match_id", "global", "fm_wom_1"), "match", "Arsenal (W) vs AC (W)", gender="female", age_group="senior")],
            canonical_name="Arsenal (W) vs AC (W)", gender="female", age_group="senior", bypass_circuit_breaker=True,
        )
        upsert_canonical_match(store, match_entity_id=m_women, competition_entity_id=wsl_cmp, season_entity_id=wsl_sea, phase_entity_id=wsl_phs, home_team_entity_id=ars_women, away_team_entity_id=ac_women, match_date_utc=date(2025, 10, 2), kickoff_utc=None, home_score_regular=1, away_score_regular=0, home_score_extra_time=None, away_score_extra_time=None, home_score_penalties=None, away_score_penalties=None, match_status="completed", is_neutral_venue=False, stratum="women", edge_case_tags=[], confidence_tier="A", created_run_id="seed")

        # Female player + female manager
        f_plr, _ = reconcile_cluster(
            store, "seed", "player",
            [SourceRefRecord(SourceRefKey("fotmob", "player_id", "global", "fp1"), "player", "Beth Mead", gender="female", age_group="senior")],
            canonical_name="Beth Mead", gender="female", age_group="senior", bypass_circuit_breaker=True,
        )
        f_mgr, _ = reconcile_cluster(
            store, "seed", "manager",
            [SourceRefRecord(SourceRefKey("fotmob", "coach_id", "global", "fc1"), "manager", "Renee Slegers", gender="female", age_group="senior")],
            canonical_name="Renee Slegers", gender="female", age_group="senior", bypass_circuit_breaker=True,
        )
        # Shared stadium (used in men's & women's match) + women-only stadium
        shared_ven, _ = reconcile_cluster(
            store, "seed", "venue",
            [
                SourceRefRecord(SourceRefKey("fotmob", "venue_name", "match:fm_men_1", "emirates stadium"), "venue", "Emirates Stadium"),
                SourceRefRecord(SourceRefKey("fotmob", "venue_name", "match:fm_wom_1", "emirates stadium"), "venue", "Emirates Stadium"),
            ],
            canonical_name="Emirates Stadium", bypass_circuit_breaker=True,
        )
        wom_ven, _ = reconcile_cluster(
            store, "seed", "venue",
            [SourceRefRecord(SourceRefKey("fotmob", "venue_name", "match:fm_wom_1", "meadow park"), "venue", "Meadow Park")],
            canonical_name="Meadow Park", bypass_circuit_breaker=True,
        )
        # Shared referee + women-only referee
        shared_ref, _ = reconcile_cluster(
            store, "seed", "referee",
            [
                SourceRefRecord(SourceRefKey("fotmob", "referee_name", "match:fm_men_1", "shared ref"), "referee", "Shared Ref"),
                SourceRefRecord(SourceRefKey("fotmob", "referee_name", "match:fm_wom_1", "shared ref"), "referee", "Shared Ref"),
            ],
            canonical_name="Shared Ref", bypass_circuit_breaker=True,
        )
        wom_ref, _ = reconcile_cluster(
            store, "seed", "referee",
            [SourceRefRecord(SourceRefKey("fotmob", "referee_name", "match:fm_wom_1", "women ref"), "referee", "Women Ref")],
            canonical_name="Women Ref", bypass_circuit_breaker=True,
        )
        # Review items: 1 women (must be dismissed), 1 top_leagues (must stay open).
        add_review_item_deduped(store, queue="club_team", entity_type="team", reason_code="ambiguous_club_name", run_id="seed", stratum="women", left_ref=ars_women, right_ref=ac_women)
        add_review_item_deduped(store, queue="club_team", entity_type="team", reason_code="ambiguous_club_name", run_id="seed", stratum="top_leagues", left_ref=ars_men, right_ref="other_men")
        assert has_active_female_scope(store) is True

    # Verify _merge_p2_cache_parquet filters out female rows.
    prev_cache = tmp_path / "prev_cache"
    curr_p2 = tmp_path / "curr_p2"
    merged_dir = tmp_path / "merged_p2"
    prev_cache.mkdir()
    curr_p2.mkdir()
    pq.write_table(pa.Table.from_pylist([
        {"source_system": "fotmob", "source_player_id": "m1", "player_name": "Male Player", "gender": "male"},
        {"source_system": "fotmob", "source_player_id": "f1", "player_name": "Female Player", "gender": "female"},
    ]), prev_cache / "player_profiles.parquet")
    pq.write_table(pa.Table.from_pylist([
        {"season_key": "2025-26", "source_system": "fotmob", "source_match_id": "fm_men_1", "source_player_id": "m1", "local_player_key": "m1", "player_name": "Male Player", "gender": "male", "stratum": "top_leagues"},
        {"season_key": "2025-26", "source_system": "fotmob", "source_match_id": "fm_wom_1", "source_player_id": "f1", "local_player_key": "f1", "player_name": "Female Player", "gender": "female", "stratum": "women"},
    ]), prev_cache / "lineups.parquet")
    _merge_p2_cache_parquet(prev_cache_dir=prev_cache, curr_p2_dir=curr_p2, merged_dir=merged_dir, exclude_female_scope=True)
    con_chk = duckdb.connect(":memory:")
    assert con_chk.execute("SELECT source_player_id FROM read_parquet(?)", [str(merged_dir / "player_profiles.parquet")]).fetchall() == [("m1",)]
    assert con_chk.execute("SELECT source_player_id FROM read_parquet(?)", [str(merged_dir / "lineups.parquet")]).fetchall() == [("m1",)]
    con_chk.close()

    # Run 1 via run_incremental_pipeline + IdentityIcebergWriter
    slice_dir = tmp_path / "empty_slice"
    slice_dir.mkdir()
    manifest = InputSliceManifest(
        identity_version="2026-12-29.1",
        run_id="run1",
        policy_version="2026-12-26.1",
        algorithm_version="identity-p4b-0.2.0",
        created_at="2026-12-29T10:00:00+00:00",
        tables={"t": TableSliceEntry("t", "snap1", 10, "abc")},
    )
    pipe_cfg = IncrementalPipelineConfig(
        state_db_path=db_path,
        spill_dir=tmp_path / "spill",
        human_backup_dir=tmp_path / "backup",
        monitoring_out_path=tmp_path / "monitoring.json",
        algorithm_version="identity-p4b-0.2.0",
    )
    slice_cfg = DailySliceConfig(include_clubelo=False, include_tm_players=False, include_p4a=False, exclude_female_scope=True)
    r1 = run_incremental_pipeline(
        pipe_cfg,
        run_id="run1",
        identity_version="2026-12-29.1",
        input_manifest=manifest,
        resolve_fn=build_incremental_resolve_fn(client=None, slice_dir=slice_dir, input_manifest=manifest, config=slice_cfg),
        iceberg_writer=writer,
    )
    assert r1.circuit_breaker.ok is True
    assert r1.view_invariants["all_ok"] is True
    assert r1.publish_summary is not None and r1.publish_summary.snapshots_created > 0

    with IdentityStore(db_path) as store:
        apply_trino_views_duckdb(store.con)
        assert has_active_female_scope(store) is False
        assert store.con.execute("SELECT COUNT(*) FROM current_entity WHERE gender = 'female'").fetchone()[0] == 0
        # Shared entities stay active; female-only entities are retired.
        status_of = lambda eid: store.con.execute("SELECT status FROM entity WHERE entity_id = ?", [eid]).fetchone()[0]
        assert status_of(ars_club) == "active"
        assert status_of(ars_men) == "active"
        assert status_of(shared_ven) == "active"
        assert status_of(shared_ref) == "active"
        assert status_of(epl_cmp) == "active"
        assert status_of(epl_sea) == "active"
        assert status_of(epl_phs) == "active"
        assert status_of(m_men) == "active"

        for eid in (ac_club, ars_women, ac_women, wsl_cmp, wsl_sea, wsl_phs, m_women, f_plr, f_mgr, wom_ven, wom_ref):
            assert status_of(eid) == "retired", f"Expected {eid} retired"

        # Female assertions retracted (not stale).
        stale_cnt = store.con.execute("SELECT COUNT(*) FROM source_ref_assertion WHERE status = 'stale'").fetchone()[0]
        assert stale_cnt == 0
        retracted_cnt = store.con.execute("SELECT COUNT(*) FROM source_ref_assertion WHERE status = 'retracted'").fetchone()[0]
        assert retracted_cnt > 0

        # Review items: women dismissed, top_leagues stays open.
        rev_states = dict(store.con.execute("SELECT stratum, status FROM review_item").fetchall())
        assert rev_states == {"women": "dismissed", "top_leagues": "open"}
        assert verify_backbone_invariants(store)["all_ok"] is True
        assert verify_p4a_invariants(store)["all_ok"] is True

        # Direct second call to retire_female_scope is 0/0/0.
        assert retire_female_scope(store, "noop") == {
            "entities_retired": 0,
            "assertions_retracted": 0,
            "review_items_dismissed": 0,
        }

    # Run 2 replay on the exact same input: 0 diff and 0 Iceberg snapshots!
    r2 = run_incremental_pipeline(
        pipe_cfg,
        run_id="run2",
        identity_version="2026-12-29.1",
        input_manifest=manifest,
        resolve_fn=build_incremental_resolve_fn(client=None, slice_dir=slice_dir, input_manifest=manifest, config=slice_cfg),
        iceberg_writer=writer,
    )
    assert r2.zero_diff is True
    assert r2.publish_summary is not None and r2.publish_summary.snapshots_created == 0


def test_live_extractor_filters_stray_female_rows(tmp_path: Path):
    class _StubClient:
        def query_dicts(self, sql: str, cols: list[str] | tuple[str, ...]) -> list[dict[str, Any]]:
            if "FROM iceberg.silver.sofascore_matches" in sql:
                return [
                    {
                        "match_id": "m_ok", "tid": "203", "sid": "s1", "season_slug": "2526",
                        "season_name": "25/26", "tname": "Premier League", "cc": "RU",
                        "match_date": "2025-08-01", "kickoff": "2025-08-01T15:00:00Z",
                        "hid": "1", "hname": "Zenit", "hgender": "M", "aid": "2", "aname": "Spartak",
                        "hs_nt": 1, "as_nt": 0, "hs_cur": 1, "as_cur": 0,
                        "hs_et": None, "as_et": None, "hs_pen": None, "as_pen": None,
                        "stype": "finished", "sdesc": "Ended", "venue": "Gazprom Arena",
                    },
                    {
                        "match_id": "m_fem", "tid": "203", "sid": "s1", "season_slug": "2526",
                        "season_name": "25/26", "tname": "Premier League Women", "cc": "RU",
                        "match_date": "2025-08-02", "kickoff": "2025-08-02T15:00:00Z",
                        "hid": "3", "hname": "Zenit (W)", "hgender": "F", "aid": "4", "aname": "CSKA (W)",
                        "hs_nt": 2, "as_nt": 1, "hs_cur": 2, "as_cur": 1,
                        "hs_et": None, "as_et": None, "hs_pen": None, "as_pen": None,
                        "stype": "finished", "sdesc": "Ended", "venue": "Stadium",
                    },
                ]
            if "FROM iceberg.silver.fotmob_matches" in sql:
                return [
                    {
                        "mid": "fm_fem", "cid": "489", "skey": "2025", "pkey": None,
                        "kickoff": "2025-08-02T15:00:00Z", "cc": "INT", "gender": "female",
                        "hid": "10", "hname": "Club A (W)", "aid": "11", "aname": "Club B (W)",
                        "hs": 1, "as": 0, "hp": None, "ap": None,
                        "postponed": False, "status_short": "fulltime", "venue": "Ground",
                    }
                ]
            return []

    counts = extract_p1_backbone_live(_StubClient(), tmp_path / "p1", DailySliceConfig(exclude_female_scope=True))
    assert counts["matches"] == 1
    con = duckdb.connect(":memory:")
    mids = [r[0] for r in con.execute("SELECT source_match_id FROM read_parquet(?)", [str(tmp_path / "p1" / "matches.parquet")]).fetchall()]
    con.close()
    assert mids == ["m_ok"]


def test_backbone_promotes_provisional_friendly_team_to_active_with_country():
    with IdentityStore(":memory:") as store:
        # Seed a legacy friendly-only provisional team entity (country_code=None, is_provisional=True).
        zenit_eid, _ = reconcile_cluster(
            store,
            "seed_friendly",
            "team",
            [SourceRefRecord(team_ref_key("fotmob", "8698"), "team", "Zenit St. Petersburg")],
            canonical_name="Zenit St. Petersburg",
            gender="unknown",
            age_group="unknown",
            country_code=None,
            is_provisional=True,
            bypass_circuit_breaker=True,
        )
        upsert_club_team(
            store,
            team_entity_id=zenit_eid,
            club_entity_id=None,
            team_kind="first",
            gender="unknown",
            age_group="unknown",
            country_code=None,
            display_name="Zenit St. Petersburg",
            is_provisional=True,
            confirmed_match_signatures=0,
        )

        # Now run backbone with domestic RUS-Premier League matches.
        res = run_backbone_resolution(
            store,
            competitions=[CompetitionInput("fotmob", "63", "Premier League", country_raw="RUS")],
            seasons=[SeasonInput("fotmob", "63", "2025/2026", "2025/2026")],
            teams=[TeamInput("fotmob", "8698", "Zenit St. Petersburg", country_raw="RUS", competition_ids=("63",), season_refs=(("63", "2025/2026"),))],
            matches=[],
            run_id="promote_test",
        )
        assert res.invariants["all_ok"] is True
        st, is_prov, cc, gender, age = store.con.execute(
            "SELECT status, is_provisional, country_code, gender, age_group FROM entity WHERE entity_id = ?",
            [zenit_eid],
        ).fetchone()
        assert st == "active"
        assert is_prov is False
        assert cc == "RUS"
        assert gender == "male"
        assert age == "senior"


def test_clubelo_seed_prefers_unique_confirmed_team_over_unconfirmed_duplicate():
    ce_clubs = [
        ClubEloClubInput("Zenit", "Zenit", "Zenit", country="RUS", level=1),
        ClubEloClubInput("TerekGrozny", "TerekGrozny", "Terek Grozny", country="RUS", level=1),
        ClubEloClubInput("LokMoskva", "LokMoskva", "Lok Moskva", country="RUS", level=1),
    ]
    ce_matches = [
        ClubEloMatchInput("clubelo_result", "cr:2025-08-01:Zenit:TerekGrozny", date(2025, 8, 1), "Zenit", "TerekGrozny", "Zenit", "TerekGrozny", "Zenit", "Terek Grozny", "RUS", "RUS", 2, 0),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-08:Zenit:LokMoskva", date(2025, 8, 8), "Zenit", "LokMoskva", "Zenit", "LokMoskva", "Zenit", "Lok Moskva", "RUS", "RUS", 1, 1),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-15:TerekGrozny:Zenit", date(2025, 8, 15), "TerekGrozny", "Zenit", "TerekGrozny", "Zenit", "Terek Grozny", "Zenit", "RUS", "RUS", 0, 1),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-22:LokMoskva:Zenit", date(2025, 8, 22), "LokMoskva", "Zenit", "LokMoskva", "Zenit", "Lok Moskva", "Zenit", "RUS", "RUS", 1, 2),
        ClubEloMatchInput("clubelo_result", "cr:2025-08-29:TerekGrozny:LokMoskva", date(2025, 8, 29), "TerekGrozny", "LokMoskva", "TerekGrozny", "LokMoskva", "Terek Grozny", "Lok Moskva", "RUS", "RUS", 1, 0),
        ClubEloMatchInput("clubelo_result", "cr:2025-09-05:LokMoskva:TerekGrozny", date(2025, 9, 5), "LokMoskva", "TerekGrozny", "LokMoskva", "TerekGrozny", "Lok Moskva", "Terek Grozny", "RUS", "RUS", 2, 0),
    ]
    with IdentityStore(":memory:") as store:
        canon_ids: dict[str, str] = {}
        # Confirmed 4-source RPL rows (confirmed_match_signatures > 0) + unconfirmed FBref duplicates (0 sigs).
        for ss_id, fb_id, cname, fname in (
            ("2321", "98ce363d", "Zenit St. Petersburg", "Zenit"),
            ("34425", "8aa1135c", "Akhmat Grozny", "Akhmat Grozny"),
            ("2320", "5a8dc328", "Lokomotiv Moscow", "Lokomotiv Moscow"),
        ):
            eid, _ = reconcile_cluster(
                store,
                "p1_conf",
                "team",
                [SourceRefRecord(team_ref_key("sofascore", ss_id), "team", cname, gender="male", age_group="senior", country_code="RUS")],
                canonical_name=cname,
                gender="male",
                age_group="senior",
                country_code="RUS",
                bypass_circuit_breaker=True,
            )
            upsert_club_team(
                store,
                team_entity_id=eid,
                club_entity_id=None,
                team_kind="first",
                gender="male",
                age_group="senior",
                country_code="RUS",
                display_name=cname,
                is_provisional=False,
                confirmed_match_signatures=47,
            )
            canon_ids[ss_id] = eid

            dup_eid, _ = reconcile_cluster(
                store,
                "p1_unconf",
                "team",
                [SourceRefRecord(team_ref_key("fbref", fb_id), "team", fname, gender="male", age_group="senior", country_code="RUS")],
                canonical_name=fname,
                gender="male",
                age_group="senior",
                country_code="RUS",
                bypass_circuit_breaker=True,
            )
            upsert_club_team(
                store,
                team_entity_id=dup_eid,
                club_entity_id=None,
                team_kind="first",
                gender="male",
                age_group="senior",
                country_code="RUS",
                display_name=fname,
                is_provisional=False,
                confirmed_match_signatures=0,
            )

        for idx, (mdate, hid, aid, hg, ag) in enumerate(
            [
                (date(2025, 8, 1), "2321", "34425", 2, 0),
                (date(2025, 8, 8), "2321", "2320", 1, 1),
                (date(2025, 8, 15), "34425", "2321", 0, 1),
                (date(2025, 8, 22), "2320", "2321", 1, 2),
                (date(2025, 8, 29), "34425", "2320", 1, 0),
                (date(2025, 9, 5), "2320", "34425", 2, 0),
            ]
        ):
            meid, _ = reconcile_cluster(
                store,
                "p1_conf",
                "match",
                [SourceRefRecord(SourceRefKey("sofascore", "match_id", "global", f"ru_s{idx}"), "match", f"M{idx}", gender="male", age_group="senior")],
                canonical_name=f"M{idx}",
                gender="male",
                age_group="senior",
                bypass_circuit_breaker=True,
            )
            upsert_canonical_match(
                store,
                match_entity_id=meid,
                competition_entity_id=None,
                season_entity_id=None,
                phase_entity_id=None,
                home_team_entity_id=canon_ids[hid],
                away_team_entity_id=canon_ids[aid],
                match_date_utc=mdate,
                kickoff_utc=None,
                home_score_regular=hg,
                away_score_regular=ag,
                home_score_extra_time=None,
                away_score_extra_time=None,
                home_score_penalties=None,
                away_score_penalties=None,
                match_status="completed",
                is_neutral_venue=False,
                stratum="top_leagues",
                edge_case_tags=["top_leagues"],
                confidence_tier="A",
                created_run_id="p1_conf",
            )

        res = run_clubelo_resolution(store, ce_clubs, ce_matches, run_id="ce_seed_disambig")
        assert res.clubs_linked_to_canonical == 3
        assert res.invariants["all_ok"] is True
        zenit_eid = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_system='clubelo' AND source_id='Zenit'"
        ).fetchone()[0]
        assert zenit_eid == canon_ids["2321"]


def test_has_active_female_scope_detects_club_team_women_with_unknown_entity_gender():
    with IdentityStore(":memory:") as store:
        tid, _ = reconcile_cluster(
            store, "seed", "team",
            [SourceRefRecord(team_ref_key("fotmob", "77777"), "team", "Unknown Gender Women")],
            canonical_name="Unknown Gender Women",
            gender="unknown",
            age_group="senior",
            bypass_circuit_breaker=True,
        )
        upsert_club_team(
            store,
            team_entity_id=tid,
            club_entity_id=None,
            team_kind="women",
            gender="female",
            age_group="senior",
            country_code="ENG",
            display_name="Unknown Gender Women",
        )
        assert has_active_female_scope(store) is True
        ret = retire_female_scope(store, "ret_test")
        assert ret["entities_retired"] == 1
        assert has_active_female_scope(store) is False


def test_writer_publish_records_algorithm_version_bump_even_with_zero_data_diff(tmp_path: Path):
    db_path = tmp_path / "algo_bump.duckdb"
    writer = _local_iceberg_writer(tmp_path)
    with IdentityStore(db_path) as store:
        reconcile_cluster(
            store, "seed", "competition",
            [SourceRefRecord(SourceRefKey("fotmob", "competition_id", "global", "47"), "competition", "ENG-Premier League", gender="male", age_group="senior", country_code="ENG")],
            canonical_name="ENG-Premier League", gender="male", age_group="senior", country_code="ENG", bypass_circuit_breaker=True,
        )
    slice_dir = tmp_path / "empty"
    slice_dir.mkdir()
    m1 = InputSliceManifest("v1", "r1", "2026-12-26.1", "identity-p4b-0.1.0", "2026-12-29T10:00:00+00:00", {"t": TableSliceEntry("t", "s1", 1, "h1")})
    m2 = InputSliceManifest("v2", "r2", "2026-12-26.1", "identity-p4b-0.2.0", "2026-12-29T11:00:00+00:00", {"t": TableSliceEntry("t", "s1", 1, "h1")})
    cfg1 = IncrementalPipelineConfig(state_db_path=db_path, spill_dir=tmp_path / "sp1", human_backup_dir=tmp_path / "hb1", algorithm_version="identity-p4b-0.1.0")
    cfg2 = IncrementalPipelineConfig(state_db_path=db_path, spill_dir=tmp_path / "sp2", human_backup_dir=tmp_path / "hb2", algorithm_version="identity-p4b-0.2.0")

    r1 = run_incremental_pipeline(cfg1, run_id="r1", identity_version="v1", input_manifest=m1, resolve_fn=lambda s, r: None, iceberg_writer=writer)
    assert r1.publish_summary is not None and r1.publish_summary.manifest_published is True
    assert writer.read_latest_input_algorithm_version() == "identity-p4b-0.1.0"

    r2 = run_incremental_pipeline(cfg2, run_id="r2", identity_version="v2", input_manifest=m2, resolve_fn=lambda s, r: None, iceberg_writer=writer)
    assert r2.publish_summary is not None and r2.publish_summary.manifest_published is True
    assert writer.read_latest_input_algorithm_version() == "identity-p4b-0.2.0"

    r3 = run_incremental_pipeline(cfg2, run_id="r3", identity_version="v2", input_manifest=m2, resolve_fn=lambda s, r: None, iceberg_writer=writer)
    assert r3.publish_summary is not None and r3.publish_summary.snapshots_created == 0
