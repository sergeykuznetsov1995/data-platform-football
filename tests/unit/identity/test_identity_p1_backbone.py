"""Unit tests for P1 upper backbone resolution (#2885): competitions, seasons/phases, clubs/teams, TM, invariants, replay & stability."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from identity.backbone import run_backbone_resolution, score_team_match_signatures
from identity.backbone_extract import load_backbone_slice
from identity.backbone_models import (
    CompetitionInput,
    MatchInput,
    MatchParticipation,
    ReepBridgeIndex,
    SeasonInput,
    TeamInput,
    competition_ref_key,
    derive_team_profile,
    extract_parent_club_name,
    infer_competition_context,
    match_ref_key,
    normalize_season_phase,
    team_ref_key,
)
from identity.backbone_stability import (
    append_stability_measurement,
    export_active_ref_snapshot,
    measure_id_stability,
)
from identity.store import (
    IdentityStore,
    compute_full_store_fingerprint,
    verify_backbone_invariants,
)


def _epl_fixtures(
    *,
    num_matches: int = 4,
    include_tm: bool = True,
    include_espn_dup: bool = False,
) -> tuple[list[CompetitionInput], list[SeasonInput], list[TeamInput], list[MatchInput]]:
    comps = [
        CompetitionInput("sofascore", "17", "Premier League", country_raw="EN"),
        CompetitionInput("fotmob", "47", "Premier League", country_raw="ENG"),
        CompetitionInput("whoscored", "ENG-Premier League", "Premier League", country_raw="ENG"),
        CompetitionInput("espn", "eng.1", "English Premier League"),
        CompetitionInput("fbref", "9", "Premier League"),
        CompetitionInput("transfermarkt", "GB1", "Premier League", country_raw="England", competition_type_raw="domestic_league", gender_raw="men", age_group_raw="senior"),
    ]
    seasons = [
        SeasonInput("sofascore", "17", "76986", "2526"),
        SeasonInput("fotmob", "47", "2025/2026", "2025/2026"),
        SeasonInput("whoscored", "ENG-Premier League", "10743", "2526"),
        SeasonInput("espn", "eng.1", "2025:2025-26", "2025-26", season_year=2025, season_format_hint="split_year"),
        SeasonInput("fbref", "9", "2025-2026", "2526"),
        SeasonInput("transfermarkt", "GB1", "2025", "2025", season_format_hint="split_year"),
    ]
    teams = [
        TeamInput("sofascore", "42", "Arsenal", country_raw="EN", competition_ids=("17",), season_refs=(("17", "76986"),)),
        TeamInput("sofascore", "38", "Chelsea", country_raw="EN", competition_ids=("17",), season_refs=(("17", "76986"),)),
        TeamInput("sofascore", "44", "Liverpool", country_raw="EN", competition_ids=("17",), season_refs=(("17", "76986"),)),
        TeamInput("sofascore", "35", "Manchester United", country_raw="EN", competition_ids=("17",), season_refs=(("17", "76986"),)),
        TeamInput("fotmob", "9825", "Arsenal", country_raw="ENG", competition_ids=("47",), season_refs=(("47", "2025/2026"),)),
        TeamInput("fotmob", "8455", "Chelsea", country_raw="ENG", competition_ids=("47",), season_refs=(("47", "2025/2026"),)),
        TeamInput("fotmob", "8650", "Liverpool", country_raw="ENG", competition_ids=("47",), season_refs=(("47", "2025/2026"),)),
        TeamInput("fotmob", "10260", "Man Utd", country_raw="ENG", competition_ids=("47",), season_refs=(("47", "2025/2026"),)),
        TeamInput("whoscored", "13", "Arsenal", country_raw="ENG", competition_ids=("ENG-Premier League",), season_refs=(("ENG-Premier League", "10743"),)),
        TeamInput("whoscored", "15", "Chelsea", country_raw="ENG", competition_ids=("ENG-Premier League",), season_refs=(("ENG-Premier League", "10743"),)),
        TeamInput("whoscored", "26", "Liverpool", country_raw="ENG", competition_ids=("ENG-Premier League",), season_refs=(("ENG-Premier League", "10743"),)),
        TeamInput("whoscored", "32", "Manchester United", country_raw="ENG", competition_ids=("ENG-Premier League",), season_refs=(("ENG-Premier League", "10743"),)),
        TeamInput("espn", "359", "Arsenal", country_raw="ENG", competition_ids=("eng.1",), season_refs=(("eng.1", "2025:2025-26"),)),
        TeamInput("espn", "363", "Chelsea", country_raw="ENG", competition_ids=("eng.1",), season_refs=(("eng.1", "2025:2025-26"),)),
        TeamInput("espn", "364", "Liverpool", country_raw="ENG", competition_ids=("eng.1",), season_refs=(("eng.1", "2025:2025-26"),)),
        TeamInput("espn", "360", "Manchester United", country_raw="ENG", competition_ids=("eng.1",), season_refs=(("eng.1", "2025:2025-26"),)),
        TeamInput("fbref", "18bb7c10", "Arsenal", country_raw="ENG", competition_ids=("9",), season_refs=(("9", "2025-2026"),)),
        TeamInput("fbref", "cff3d9bb", "Chelsea", country_raw="ENG", competition_ids=("9",), season_refs=(("9", "2025-2026"),)),
        TeamInput("fbref", "822bd0ba", "Liverpool", country_raw="ENG", competition_ids=("9",), season_refs=(("9", "2025-2026"),)),
        TeamInput("fbref", "19538871", "Manchester Utd", country_raw="ENG", competition_ids=("9",), season_refs=(("9", "2025-2026"),)),
    ]
    if include_tm:
        teams.extend([
            TeamInput("transfermarkt", "11", "Arsenal FC", country_raw="ENG", competition_ids=("GB1",), season_refs=(("GB1", "2025"),)),
            TeamInput("transfermarkt", "631", "Chelsea FC", country_raw="ENG", competition_ids=("GB1",), season_refs=(("GB1", "2025"),)),
            TeamInput("transfermarkt", "31", "Liverpool FC", country_raw="ENG", competition_ids=("GB1",), season_refs=(("GB1", "2025"),)),
            TeamInput("transfermarkt", "985", "Manchester United", country_raw="ENG", competition_ids=("GB1",), season_refs=(("GB1", "2025"),)),
        ])

    # Round-robin pairings so each team plays >= num_matches games
    pairings = [
        ("ars", "che", 2, 1),
        ("liv", "mun", 3, 0),
        ("che", "liv", 1, 1),
        ("mun", "ars", 0, 2),
        ("ars", "liv", 2, 2),
        ("che", "mun", 2, 0),
        ("mun", "liv", 1, 2),
        ("che", "ars", 1, 3),
    ][: max(1, num_matches * 2)]

    id_map = {
        "sofascore": {"ars": ("42", "Arsenal"), "che": ("38", "Chelsea"), "liv": ("44", "Liverpool"), "mun": ("35", "Manchester United")},
        "fotmob": {"ars": ("9825", "Arsenal"), "che": ("8455", "Chelsea"), "liv": ("8650", "Liverpool"), "mun": ("10260", "Man Utd")},
        "whoscored": {"ars": ("13", "Arsenal"), "che": ("15", "Chelsea"), "liv": ("26", "Liverpool"), "mun": ("32", "Manchester United")},
        "espn": {"ars": ("359", "Arsenal"), "che": ("363", "Chelsea"), "liv": ("364", "Liverpool"), "mun": ("360", "Manchester United")},
        "fbref": {"ars": ("18bb7c10", "Arsenal"), "che": ("cff3d9bb", "Chelsea"), "liv": ("822bd0ba", "Liverpool"), "mun": ("19538871", "Manchester Utd")},
    }
    comp_map = {
        "sofascore": ("17", "76986"),
        "fotmob": ("47", "2025/2026"),
        "whoscored": ("ENG-Premier League", "10743"),
        "espn": ("eng.1", "2025:2025-26"),
        "fbref": ("9", "2025-2026"),
    }

    matches: list[MatchInput] = []
    base = date(2025, 9, 1)
    for idx, (hk, ak, hs, as_) in enumerate(pairings):
        md = base + timedelta(days=idx * 7)
        for src in ("sofascore", "fotmob", "whoscored", "espn", "fbref"):
            cid, sid = comp_map[src]
            hid, hname = id_map[src][hk]
            aid, aname = id_map[src][ak]
            raw_status = (
                "finished" if src == "sofascore" else
                "fulltime_short" if src == "fotmob" else
                "FT" if src == "whoscored" else
                "STATUS_FULL_TIME" if src == "espn" else
                None
            )
            matches.append(
                MatchInput(
                    source_system=src,
                    source_match_id=f"{src[:2]}_m_{idx}",
                    source_competition_id=cid,
                    source_season_id=sid,
                    home_team_id=hid,
                    home_team_name=hname,
                    away_team_id=aid,
                    away_team_name=aname,
                    match_date_utc=md,
                    home_score_regular=hs,
                    away_score_regular=as_,
                    raw_status=raw_status,
                    raw_status_detail="Ended" if src == "sofascore" else None,
                    is_completed_flag=True if src == "fbref" else None,
                    season_year=2025 if src == "espn" else None,
                    season_slug="2025-26" if src == "espn" else None,
                )
            )

    if include_espn_dup:
        matches.append(
            MatchInput(
                source_system="espn",
                source_match_id="es_m_0",
                source_competition_id="eng.1",
                source_season_id="2026:2025-26",
                home_team_id="359",
                home_team_name="Arsenal",
                away_team_id="363",
                away_team_name="Chelsea",
                match_date_utc=base,
                home_score_regular=2,
                away_score_regular=1,
                raw_status="STATUS_FULL_TIME",
                is_duplicate_edition=True,
                duplicate_of="es_m_0",
                season_year=2026,
                season_slug="2025-26",
            )
        )
    return comps, seasons, teams, matches


def test_full_five_match_sources_plus_tm_and_zero_diff_replay(tmp_path: Path):
    comps, seasons, teams, matches = _epl_fixtures(num_matches=4, include_tm=True, include_espn_dup=True)
    db = tmp_path / "p1.duckdb"

    with IdentityStore(db) as store:
        r1 = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            use_reep_evidence=False,
            run_id="run_1",
        )
        assert r1.competition_clusters == 1
        assert r1.season_clusters == 1
        assert r1.team_clusters == 4
        assert r1.club_clusters == 4
        assert r1.match_clusters == 8
        assert r1.invariants["all_ok"] is True
        assert r1.invariants["decision_coverage"] == 1.0
        assert r1.invariants["evidence_coverage"] == 1.0
        assert r1.invariants["gender_age_team_kind_violations"] == 0
        assert r1.invariants["same_source_duplicate_violations"] == 0

        # Verify TM Arsenal club linked to the exact same tem_ entity as SofaScore/FotMob/WhoScored/ESPN/FBref
        ars_eids = {
            r1.team_entity_by_ref[team_ref_key("sofascore", "42")],
            r1.team_entity_by_ref[team_ref_key("fotmob", "9825")],
            r1.team_entity_by_ref[team_ref_key("whoscored", "13")],
            r1.team_entity_by_ref[team_ref_key("espn", "359")],
            r1.team_entity_by_ref[team_ref_key("fbref", "18bb7c10")],
            r1.team_entity_by_ref[team_ref_key("transfermarkt", "11")],
        }
        assert len(ars_eids) == 1

        # Verify ESPN duplicate edition mapped onto canonical match while keeping all source refs
        m0_canon = r1.match_entity_by_ref[match_ref_key("espn", "es_m_0", competition_slug="eng.1", season_year=2025)]
        m0_dup = r1.match_entity_by_ref[match_ref_key("espn", "es_m_0", competition_slug="eng.1", season_year=2026)]
        assert m0_canon == m0_dup
        assert m0_canon == r1.match_entity_by_ref[match_ref_key("sofascore", "so_m_0")]

        fp1 = compute_full_store_fingerprint(store)

    # Second identical run against persisted DB MUST produce 0 changes across ALL 14 tables
    with IdentityStore(db) as store:
        r2 = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            use_reep_evidence=False,
            run_id="run_2",
        )
        fp2 = compute_full_store_fingerprint(store)
        assert r2.store_stats["created_entities"] == 0
        assert r2.store_stats["added_xrefs"] == 0
        assert r2.store_stats["merges"] == 0
        assert r2.review_items_created == 0
        assert fp1 == fp2


def test_fotmob_split_seasons_and_tm_malformed_competition_names():
    comps = [
        CompetitionInput("fotmob", "112", "Liga Profesional", country_raw="ARG"),
        CompetitionInput("transfermarkt", "ES1", "41.7 %", country_raw="Spain", competition_type_raw="domestic_league", gender_raw="men", age_group_raw="senior"),
        CompetitionInput("espn", "esp.1", "LaLiga"),
        CompetitionInput("transfermarkt", "CL", "UEFA Champions League", country_raw="Netherlands", competition_type_raw="continental_club", gender_raw="men", age_group_raw="senior"),
        CompetitionInput("sofascore", "7", "UEFA Champions League", country_raw="INT"),
        CompetitionInput("fbref", "Big5", "Big 5 European Leagues Combined"),
    ]
    seasons = [
        SeasonInput("fotmob", "112", "2026 - Apertura", "2026 - Apertura", parent_season_key="2026", season_part="Apertura"),
        SeasonInput("fotmob", "112", "2026 - Clausura", "2026 - Clausura", parent_season_key="2026", season_part="Clausura"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=[],
            matches=[],
            use_reep_evidence=False,
        )
        # TM ES1 ("41.7 %") matches ESPN esp.1; TM CL matches SS 7 despite bogus Netherlands country;
        # FBref Big5 stays isolated singleton; FotMob 112 stays distinct.
        assert res.comp_entity_by_ref[competition_ref_key("transfermarkt", "ES1")] == res.comp_entity_by_ref[competition_ref_key("espn", "esp.1")]
        assert res.comp_entity_by_ref[competition_ref_key("transfermarkt", "CL")] == res.comp_entity_by_ref[competition_ref_key("sofascore", "7")]
        assert res.comp_entity_by_ref[competition_ref_key("fbref", "Big5")] != res.comp_entity_by_ref[competition_ref_key("espn", "esp.1")]
        assert res.season_clusters == 1
        assert res.phase_rows == 2
        rows = store.con.execute(
            "SELECT season_entity_id, canonical_season_key, phase_name, phase_order FROM season_phase ORDER BY phase_order"
        ).fetchall()
        assert len(rows) == 2
        assert rows[0][0] == rows[1][0]
        assert rows[0][1] == "2026"
        assert (rows[0][2], rows[0][3]) == ("Apertura", 1)
        assert (rows[1][2], rows[1][3]) == ("Clausura", 2)


def test_iterative_team_match_threshold_and_weekly_id_stability(tmp_path: Path):
    # Only 1 match (2 teams play once) -> MUST NOT confirm team link (< 3 signatures)!
    comps, seasons, teams, matches = _epl_fixtures(num_matches=1, include_tm=False)
    matches = [m for m in matches if m.source_match_id.endswith("_0")]
    with IdentityStore(":memory:") as store:
        res = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            use_reep_evidence=False,
        )
        assert res.confirmed_team_pairs == 0
        insufficient = store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue = 'club_team' AND reason_code = 'insufficient_match_signatures'"
        ).fetchone()[0]
        assert insufficient > 0

    # Weekly ID stability test: T0 (first 6 pairings) -> snapshot -> T1 (all 8 pairings)
    c_full, s_full, t_full, m_full = _epl_fixtures(num_matches=4, include_tm=True)
    m_t0 = [m for m in m_full if int(m.source_match_id.rsplit("_", 1)[1]) < 6]
    db = tmp_path / "stability.duckdb"
    snap_path = tmp_path / "t0_refs.parquet"
    log_path = tmp_path / "stability.jsonl"

    with IdentityStore(db) as store:
        run_backbone_resolution(store, competitions=c_full, seasons=s_full, teams=t_full, matches=m_t0, run_id="t0")
        exported = export_active_ref_snapshot(store, snap_path)
        assert exported > 0

    with IdentityStore(db) as store:
        run_backbone_resolution(store, competitions=c_full, seasons=s_full, teams=t_full, matches=m_full, run_id="t1")
        meas = measure_id_stability(snap_path, store, label="t0_to_t1")
        append_stability_measurement(log_path, meas)
        assert meas["meets_target"] is True
        assert meas["stability_rate"] >= 0.9999
        assert meas["drifted_keys"] == 0
        assert meas["reused_ids"] == 0
        assert log_path.is_file()


def test_generic_match_signature_scorer_reusable_for_clubelo():
    d0 = date(2025, 10, 1)
    parts = []
    for i in range(3):
        d = d0 + timedelta(days=i * 7)
        parts.append(MatchParticipation("sofascore:team_id:global:1", "sofascore", f"ss_{i}", d, "home", f"opp_{i}", 2, 0, False, None, "completed", "male", "senior", "first"))
        parts.append(MatchParticipation("clubelo:club_key:global:Arsenal", "clubelo", f"ce_{i}", d + timedelta(days=1), "home", f"opp_{i}", 2, 0, False, None, "completed", "male", "senior", "first"))
    scores = score_team_match_signatures(parts, lambda x: x, window_days=1, min_signatures=3)
    pair = ("clubelo:club_key:global:Arsenal", "sofascore:team_id:global:1")
    assert scores[pair]["count"] == 3
    assert scores[pair]["meets_threshold"] is True


def test_reep_evidence_promotes_to_tier_a_and_load_golden_fixture():
    fixture_dir = Path(__file__).resolve().parents[2] / "fixtures" / "identity" / "p1_backbone_sample"
    comps, seasons, teams, matches = load_backbone_slice(fixture_dir)
    assert comps and seasons and teams and matches
    reep = ReepBridgeIndex(
        release_id="2026-12-18.1",
        competitions={("sofascore", "17"): "rc_epl", ("fotmob", "47"): "rc_epl"},
        teams={("sofascore", "42"): "rt_ars", ("fotmob", "9825"): "rt_ars", ("transfermarkt", "11"): "rt_ars"},
        matches={("sofascore", "so_m_0"): "rm_0", ("fotmob", "fo_m_0"): "rm_0"},
    )
    with IdentityStore(":memory:") as store:
        res = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            reep_index=reep,
            use_reep_evidence=True,
        )
        assert res.invariants["all_ok"] is True
        reep_ev = store.con.execute(
            "SELECT COUNT(*) FROM evidence WHERE evidence_source = 'reep_v1' AND supports_link = true"
        ).fetchone()[0]
        assert reep_ev >= 2


def test_transfermarkt_split_season_slug_parses_as_canonical_split_year():
    assert normalize_season_phase(
        SeasonInput("transfermarkt", "GB1", "2025", "2526", season_format_hint="split_year")
    ) == ("2025-26", "full", "split_year", 0)
    assert normalize_season_phase(
        SeasonInput("transfermarkt", "GB1", "2026", "2627", season_format_hint="split_year")
    ) == ("2026-27", "full", "split_year", 0)
    assert normalize_season_phase(
        SeasonInput("transfermarkt", "GB1", "2025", "2025", season_format_hint="split_year")
    ) == ("2025-26", "full", "split_year", 0)
