"""Unit tests for Wave 1 smart-wide expansion and 4 systemic fixes (#2991, Refs #2883)."""

from __future__ import annotations

import ast
from datetime import date
from pathlib import Path

from identity.backbone import _score_match_candidate, run_backbone_resolution, score_team_match_signatures
from identity.backbone_models import (
    KNOWN_COMPETITION_MAP,
    CompetitionInput,
    MatchInput,
    MatchParticipation,
    SeasonInput,
    TeamInput,
    derive_team_profile,
    normalize_country_code,
    normalize_espn_scores,
    normalize_match_status,
    normalize_sofascore_scores,
    infer_competition_context as resolve_competition_context,
    resolve_match_scores,
)
from identity.contracts import load_competition_tiers, normalize_country
from identity.daily_extract import (
    ESPN_COMP_SLUGS,
    FBREF_COMP_IDS,
    FOTMOB_COMP_IDS,
    SOFASCORE_COMP_IDS,
    TM_COMP_IDS,
    WHOSCORED_COMP_IDS,
)
from identity.ids import EntityType, SourceRefKey
from identity.lifecycle import dismiss_superseded_open_reviews, retire_female_scope
from identity.player_models import LineupSlotInput, PlayerProfileSummary, compare_dobs
from identity.players import run_player_resolution
from identity.store import IdentityStore, SourceRefRecord, add_review_item_deduped, reconcile_cluster
from identity.tm_players import (
    CanonicalPlayerClusterInput,
    TMPlayerInput,
    _compare_tm_dob_to_cluster,
    _evaluate_pair_policy,
)
from identity.views import apply_trino_views_duckdb

REPO_ROOT = Path(__file__).resolve().parents[3]


def _extract_be_sql_tuple(var_name: str) -> set[str]:
    text = (REPO_ROOT / "identity" / "backbone_extract.py").read_text(encoding="utf-8")
    for ln in text.splitlines():
        s = ln.strip()
        if s.startswith(f'{var_name} = "('):
            val = s.split("=", 1)[1].strip()
            return set(ast.literal_eval(ast.literal_eval(val)))
    raise AssertionError(f"Could not find {var_name} in backbone_extract.py")


def test_wave1_competition_registry_and_extractor_parity() -> None:
    tiers = load_competition_tiers()
    overrides = tiers["competition_tier_overrides"]

    # SX alias for Scotland (SofaScore)
    assert normalize_country_code("SX") == "SCO"
    assert normalize_country("SX")["fifa_code"] == "SCO"

    # Parity between daily_extract.py and backbone_extract.py
    assert set(SOFASCORE_COMP_IDS) == _extract_be_sql_tuple("ss_tids")
    assert set(FOTMOB_COMP_IDS) == _extract_be_sql_tuple("fm_cids")
    assert set(WHOSCORED_COMP_IDS) == _extract_be_sql_tuple("ws_cids")
    assert set(ESPN_COMP_SLUGS) == _extract_be_sql_tuple("espn_slugs")
    assert set(FBREF_COMP_IDS) == _extract_be_sql_tuple("fb_cids")
    assert set(TM_COMP_IDS) == _extract_be_sql_tuple("tm_cids")

    # Every Wave 1 country, UEFA qualifier, playoff, and WhoScored addition resolves cleanly
    for key, expected_ck, expected_tier, expected_cc in (
        (("sofascore", "38"), "BEL-Pro League", 1, "BEL"),
        (("sofascore", "52"), "TUR-Super Lig", 1, "TUR"),
        (("sofascore", "36"), "SCO-Premiership", 1, "SCO"),
        (("sofascore", "45"), "AUT-Bundesliga", 1, "AUT"),
        (("sofascore", "215"), "SUI-Super League", 1, "SUI"),
        (("sofascore", "185"), "GRE-Super League", 1, "GRE"),
        (("sofascore", "39"), "DEN-Superliga", 1, "DEN"),
        (("sofascore", "20"), "NOR-Eliteserien", 1, "NOR"),
        (("sofascore", "40"), "SWE-Allsvenskan", 1, "SWE"),
        (("sofascore", "202"), "POL-Ekstraklasa", 1, "POL"),
        (("sofascore", "172"), "CZE-First League", 1, "CZE"),
        (("sofascore", "170"), "CRO-HNL", 1, "CRO"),
        (("sofascore", "210"), "SRB-SuperLiga", 1, "SRB"),
        (("espn", "uefa.europa.conf_qual"), "UEFA-Conference League Qualification", 1, "INT"),
        (("espn", "ger.playoff.relegation"), "GER-Bundesliga Playoff", 1, "GER"),
        (("espn", "fra.1.promotion.relegation"), "FRA-Ligue 1 Playoff", 1, "FRA"),
        (("espn", "por.1.promotion.relegation"), "POR-Primeira Liga Playoff", 1, "POR"),
        (("whoscored", "FRA-Ligue 1"), "FRA-Ligue 1", 1, "FRA"),
        (("whoscored", "WS-252-7"), "ENG-Championship", 2, "ENG"),
    ):
        meta = KNOWN_COMPETITION_MAP[key]
        assert meta["canonical_key"] == expected_ck
        assert meta["tier"] == expected_tier
        assert meta["country_code"] == expected_cc
        assert expected_ck in overrides

    # Zero duplicate source IDs mapped under the same (source_system, canonical_key)
    seen: dict[tuple[str, str], str] = {}
    for (src, cid), meta in KNOWN_COMPETITION_MAP.items():
        pair = (src, meta["canonical_key"])
        assert pair not in seen, f"Duplicate {pair}: {seen[pair]} vs {cid}"
        seen[pair] = cid

    # WhoScored WS-252-7 gets tier 2 when tier_raw=None
    ws_ctx = resolve_competition_context(
        CompetitionInput(
            source_system="whoscored",
            source_competition_id="WS-252-7",
            competition_name="Championship",
            country_raw=None,
            tier_raw=None,
        )
    )
    assert ws_ctx.canonical_key_hint == "ENG-Championship"
    assert ws_ctx.tier == 2
    assert ws_ctx.country_code == "ENG"


def test_friendly_only_unknown_gender_not_classified_as_women(tmp_path: Path) -> None:
    friendly_ctx = resolve_competition_context(
        CompetitionInput(
            source_system="fotmob",
            source_competition_id="489",
            competition_name="Club Friendlies",
            country_raw="INT",
            gender_raw="male",
            competition_type_raw="friendly",
        )
    )
    comp_map = {"489": friendly_ctx}

    # Unknown-gender friendly club (like Dinamo București / Slovan Liberec) stays 'first', NOT 'women'
    p_unk = derive_team_profile(
        TeamInput(source_system="fotmob", source_team_id="10271", team_name="Dinamo București", competition_ids=("489",)),
        comp_map,
    )
    assert p_unk.team_kind == "first"
    assert p_unk.gender == "unknown"

    # Explicit female friendly team still gets 'women'
    p_w = derive_team_profile(
        TeamInput(source_system="fotmob", source_team_id="99999", team_name="Arsenal Women", gender_raw="female", competition_ids=("489",)),
        comp_map,
    )
    assert p_w.team_kind == "women"
    assert p_w.gender == "female"

    # End-to-end: survives retire_female_scope() and keeps non-NULL team name in v_match_cross_source
    with IdentityStore(tmp_path / "friendly.duckdb") as store:
        run_backbone_resolution(
            store,
            competitions=[
                CompetitionInput("fotmob", "489", "Club Friendlies", country_raw="INT", gender_raw="male", competition_type_raw="friendly")
            ],
            seasons=[SeasonInput("fotmob", "489", "2026", "2026")],
            teams=[
                TeamInput("fotmob", "101", "Young Boys", competition_ids=("489",)),
                TeamInput("fotmob", "10271", "Dinamo București", competition_ids=("489",)),
            ],
            matches=[
                MatchInput("fotmob", "9001", "489", "2026", "101", "Young Boys", "10271", "Dinamo București", "2026-01-07", home_score_regular=2, away_score_regular=1)
            ],
            run_id="t_friendly",
        )
        ret = retire_female_scope(store, "t_retire")
        assert ret["entities_retired"] == 0
        apply_trino_views_duckdb(store.con)
        row = store.con.execute("SELECT home_team_name, away_team_name FROM v_match_cross_source").fetchone()
        assert row == ("Young Boys", "Dinamo București")


def test_cup_extra_time_and_penalties_score_normalization_and_matching() -> None:
    # Real samples from live Silver verified 31.12.2026
    # 1) AET: Rotherham vs Swindon (90' 1-1, ET delta 0-1, 120' 1-2)
    ss_aet = normalize_sofascore_scores(1, 1, 1, 2, 0, 1, "AET")
    assert ss_aet == (1, 1, 1, 2)
    es_aet = normalize_espn_scores(1, 2, 0, 1, "STATUS_FINAL_AET")
    assert es_aet == (1, 1, 1, 2)

    # 2) AP/PEN: Newport vs Gillingham (90' 1-1, ET delta 1-1 -> 120' 2-2, SS current=6-5 includes pens 4-3!)
    ss_ap = normalize_sofascore_scores(1, 1, 6, 5, 1, 1, "AP")
    assert ss_ap == (1, 1, 2, 2)
    es_pen = normalize_espn_scores(2, 2, 5, 4, "STATUS_FINAL_PEN")
    assert es_pen == (2, 2, 2, 2)

    cup_ctx = resolve_competition_context(
        CompetitionInput("sofascore", "19", "FA Cup", country_raw="ENG", gender_raw="male", competition_type_raw="cup")
    )
    m_ss_ap = MatchInput(
        "sofascore", "14888314", "19", "2526", "h1", "Newport", "a1", "Gillingham", "2025-11-01",
        home_score_regular=ss_ap[0], away_score_regular=ss_ap[1],
        home_score_extra_time=ss_ap[2], away_score_extra_time=ss_ap[3],
        home_score_penalties=4, away_score_penalties=3, raw_status="finished", raw_status_detail="AP",
    )
    m_es_pen = MatchInput(
        "espn", "759991", "eng.fa", "2025:2025", "h2", "Newport", "a2", "Gillingham", "2025-11-01",
        home_score_regular=es_pen[0], away_score_regular=es_pen[1],
        home_score_extra_time=es_pen[2], away_score_extra_time=es_pen[3],
        raw_status="STATUS_FINAL_PEN",
    )
    m_fm_pen = MatchInput(
        "fotmob", "5010622", "132", "2025/2026", "h3", "Newport", "a3", "Gillingham", "2025-11-01",
        home_score_regular=2, away_score_regular=2, home_score_penalties=4, away_score_penalties=3,
        raw_status="penalties_short",
    )

    for left, right in ((m_ss_ap, m_es_pen), (m_ss_ap, m_fm_pen)):
        ls, lst = normalize_match_status(left)
        rs, rst = normalize_match_status(right)
        ok, w, reason, _ = _score_match_candidate(
            left, right, "tem_h", "tem_a", "tem_h", "tem_a",
            ls, rs, lst, rst, resolve_match_scores(left), resolve_match_scores(right),
            cup_ctx, cup_ctx, None, None,
        )
        assert ok and w > 0 and reason is None

    # Regular 90' mismatch must STILL be rejected!
    m_reg_a = MatchInput("sofascore", "1", "182", "2526", "h1", "A", "a1", "B", "2025-12-05", home_score_regular=0, away_score_regular=3, raw_status="finished", raw_status_detail="Ended")
    m_reg_b = MatchInput("espn", "2", "fra.2", "2025:2025", "h2", "A", "a2", "B", "2025-12-05", home_score_regular=0, away_score_regular=0, raw_status="STATUS_FULL_TIME")
    ok_reg, _, reason_reg, _ = _score_match_candidate(
        m_reg_a, m_reg_b, "tem_h", "tem_a", "tem_h", "tem_a",
        "completed", "completed", "regular_90", "regular_90",
        resolve_match_scores(m_reg_a), resolve_match_scores(m_reg_b),
        cup_ctx, cup_ctx, None, None,
    )
    assert not ok_reg and reason_reg == "score_mismatch_in_window"

    # Team signature confirmation also matches 90' 1-1 against 120' 2-2 via alt_goals
    parts = [
        MatchParticipation("sofascore:t1", "sofascore", "m1", date(2025, 11, 1), "home", "opp_a", 1, 1, False, None, "completed", "male", "senior", "first", alt_goals_for=2, alt_goals_against=2),
        MatchParticipation("fotmob:t2", "fotmob", "m2", date(2025, 11, 1), "home", "opp_a", 2, 2, False, None, "completed", "male", "senior", "first"),
    ]
    sigs = score_team_match_signatures(parts, lambda x: x, min_signatures=1)
    assert sigs[("fotmob:t2", "sofascore:t1")]["count"] == 1


def test_sofascore_1day_dob_shift_corroboration_and_tm_policy(tmp_path: Path) -> None:
    # 1. Pure compare_dobs
    assert compare_dobs("1997-08-26", "sofascore.date_of_birth", "1997-08-27", "fotmob.birth_date")[0] == "sofascore_1day_shift"
    assert compare_dobs("1997-08-26", "fotmob.birth_date", "1997-08-27", "whoscored.date_of_birth")[0] == "confirmed_conflict"
    assert compare_dobs("1997-08-25", "sofascore.date_of_birth", "1997-08-27", "fotmob.birth_date")[0] == "confirmed_conflict"

    # 2. P2 auto-links corroborated SofaScore +-1d shift at >=5 shared matches & >=2 shirt hits
    def _make_slots(n_matches: int) -> list[LineupSlotInput]:
        slots: list[LineupSlotInput] = []
        for idx in range(n_matches):
            mid = f"mch_{idx:02d}"
            slots.append(LineupSlotInput("sofascore", f"ss_{idx}", mid, "2526", "1", "tem_1", "home", "839981", None, "Lucas Paquetá", shirt_number=10, is_starter=True, minutes_played=90, dob="1997-08-26", dob_source_field="sofascore.date_of_birth", nationality_raw="BRA", gender="male", age_group="senior", stratum="top_leagues"))
            slots.append(LineupSlotInput("fotmob", f"fm_{idx}", mid, "2526", "2", "tem_1", "home", "766435", None, "Lucas Paquetá", shirt_number=10, is_starter=True, minutes_played=90, dob="1997-08-27", dob_source_field="fotmob.birth_date", nationality_raw="BRA", gender="male", age_group="senior", stratum="top_leagues"))
        return slots

    with IdentityStore(tmp_path / "p2_5.duckdb") as store5:
        res5 = run_player_resolution(store5, lineup_slots=_make_slots(5), run_id="t_5")
        assert res5.invariants["all_ok"]
        eids = {r[0] for r in store5.con.execute("SELECT entity_id FROM source_ref_current").fetchall()}
        assert len(eids) == 1

    # 2b. 3-source unification: corroborated (FotMob 08-27, SofaScore 08-26) x5 + WhoScored (08-27) x2
    # Put WhoScored on 2 additional matches so WhoScored anchor priority does not split the 5 (FM, SS) matches.
    slots_3src = _make_slots(5)
    for idx in (5, 6):
        mid = f"mch_{idx:02d}"
        slots_3src.append(LineupSlotInput("sofascore", f"ss_{idx}", mid, "2526", "1", "tem_1", "home", "839981", None, "Lucas Paquetá", shirt_number=10, is_starter=True, minutes_played=90, dob="1997-08-26", dob_source_field="sofascore.date_of_birth", nationality_raw="BRA", gender="male", age_group="senior", stratum="top_leagues"))
        slots_3src.append(LineupSlotInput("fotmob", f"fm_{idx}", mid, "2526", "2", "tem_1", "home", "766435", None, "Lucas Paquetá", shirt_number=10, is_starter=True, minutes_played=90, dob="1997-08-27", dob_source_field="fotmob.birth_date", nationality_raw="BRA", gender="male", age_group="senior", stratum="top_leagues"))
        slots_3src.append(LineupSlotInput("whoscored", f"ws_{idx}", mid, "2526", "3", "tem_1", "home", "323548", None, "Lucas Paquetá", shirt_number=10, is_starter=True, minutes_played=90, dob="1997-08-27", dob_source_field="whoscored.date_of_birth", nationality_raw="BRA", gender="male", age_group="senior", stratum="top_leagues"))
    with IdentityStore(tmp_path / "p2_3src.duckdb") as store_3src:
        res_3src = run_player_resolution(store_3src, lineup_slots=slots_3src, run_id="t_3src")
        assert res_3src.invariants["all_ok"]
        eids_3src = {r[0] for r in store_3src.con.execute("SELECT entity_id FROM source_ref_current").fetchall()}
        assert len(eids_3src) == 1

    # 3. At <5 matches, routes to review_item (dob_sofascore_1day_shift), NOT auto-linked
    with IdentityStore(tmp_path / "p2_3.duckdb") as store3:
        res3 = run_player_resolution(store3, lineup_slots=_make_slots(3), run_id="t_3")
        assert res3.invariants["all_ok"]
        eids3 = {r[0] for r in store3.con.execute("SELECT entity_id FROM source_ref_current").fetchall()}
        assert len(eids3) == 2
        reasons = {r[0] for r in store3.con.execute("SELECT reason_code FROM review_item").fetchall()}
        assert "dob_sofascore_1day_shift" in reasons

    # 4. Transfermarkt exact match onto cluster containing FotMob (08-27) + SofaScore (08-26)
    tm = TMPlayerInput(
        player_id=444523, player_slug="lucas-paqueta", player_name="Lucas Paquetá",
        position="AM", dob="1997-08-27", height_cm=180, nationality="Brazil",
        latest_competition_id="GB1", latest_season_slug="2526", latest_club_id=379,
    )
    cl_mixed = CanonicalPlayerClusterInput(
        entity_id="plr_test",
        anchor_ref=SourceRefKey("fotmob", "player_id", "global", "766435"),
        member_refs=(SourceRefKey("fotmob", "player_id", "global", "766435"), SourceRefKey("sofascore", "player_id", "global", "839981")),
        names=("Lucas Paquetá",), canonical_name="Lucas Paquetá",
        confirmed_dobs=("1997-08-26", "1997-08-27"), birth_years=(1997,),
        nationality_codes=("BRA",), position_groups=("MID",), heights_cm=(180,),
        gender="male", age_group="senior", stratum="top_leagues",
    )
    assert _compare_tm_dob_to_cluster(tm, cl_mixed)[0] == "exact_match"

    # Without exact match in cluster (only SofaScore 08-26), TM routes to review (never auto-merges)
    cl_ss_only = CanonicalPlayerClusterInput(
        entity_id="plr_ss",
        anchor_ref=SourceRefKey("sofascore", "player_id", "global", "839981"),
        member_refs=(SourceRefKey("sofascore", "player_id", "global", "839981"),),
        names=("Lucas Paquetá",), canonical_name="Lucas Paquetá",
        confirmed_dobs=("1997-08-26",), birth_years=(1997,),
        nationality_codes=("BRA",), position_groups=("MID",), heights_cm=(180,),
        gender="male", age_group="senior", stratum="top_leagues",
    )
    rel, _ = _compare_tm_dob_to_cluster(tm, cl_ss_only)
    assert rel == "sofascore_1day_shift"
    status, tier, veto, rcode = _evaluate_pair_policy(
        stage="squad_bipartite", tm=tm, cl=cl_ss_only,
        feat={"dob_relation": rel, "name_sim": 1.0, "height_diff_cm": 0, "nat_rel": "match", "pos_rel": "match", "first_name_conflict": False, "has_direct_team_overlap": True, "has_parent_club_overlap": False},
        margin_vs_second=0.5, calibrated_prob=0.999, min_margin=0.15, tier_b_min_prob=0.995, tier_c_min_prob=0.95,
    )
    assert (status, tier, veto, rcode) == ("queued", "D", None, "dob_sofascore_1day_shift")


def test_dismiss_superseded_open_reviews_idempotent_and_safe(tmp_path: Path) -> None:
    with IdentityStore(tmp_path / "sup.duckdb") as store:
        ka = SourceRefKey("fotmob", "player_id", "global", "1")
        kb = SourceRefKey("sofascore", "player_id", "global", "2")
        kc = SourceRefKey("sofascore", "player_id", "global", "3")
        reconcile_cluster(
            store, "r1", EntityType.PLAYER,
            [SourceRefRecord(ka, EntityType.PLAYER, "P1"), SourceRefRecord(kb, EntityType.PLAYER, "P1")],
        )
        reconcile_cluster(
            store, "r1", EntityType.PLAYER,
            [SourceRefRecord(kc, EntityType.PLAYER, "P2")],
        )
        r_same, c_same = add_review_item_deduped(store, run_id="r1", queue="player", entity_type=EntityType.PLAYER, reason_code="dob_sofascore_1day_shift", left_ref=ka.as_token(), right_ref=kb.as_token())
        r_diff, c_diff = add_review_item_deduped(store, run_id="r1", queue="player", entity_type=EntityType.PLAYER, reason_code="confirmed_dob_conflict", left_ref=ka.as_token(), right_ref=kc.as_token())
        r_drift, c_drift = add_review_item_deduped(store, run_id="r1", queue="player", entity_type=EntityType.PLAYER, reason_code="persisted_dob_drift", left_ref=ka.as_token(), right_ref=kb.as_token())
        assert r_same and c_same and r_diff and c_diff and r_drift and c_drift

        d1 = dismiss_superseded_open_reviews(store, "r2")
        assert d1["superseded_reviews_dismissed"] == 1
        d2 = dismiss_superseded_open_reviews(store, "r3")
        assert d2["superseded_reviews_dismissed"] == 0

        statuses = dict(store.con.execute("SELECT reason_code, status FROM review_item").fetchall())
        assert statuses["dob_sofascore_1day_shift"] == "dismissed"
        assert statuses["confirmed_dob_conflict"] == "open"
        assert statuses["persisted_dob_drift"] == "open"


def test_preexisting_persisted_cannot_link_drift_routes_to_review_without_breaking_run(tmp_path: Path) -> None:
    """When an already-linked cross-source pair later collides on opposing teams due to
    upstream homonym ID conflation (e.g. ESPN athlete_id reused across two players),
    it routes to review_item ('persisted_cannot_link_drift') instead of crashing P2,
    is preserved by dismiss_superseded_open_reviews, and stays zero-diff on replay.
    """
    from identity.store import compute_full_store_fingerprint

    r1_slots = [
        LineupSlotInput("espn", "e_1", "m1", "2526", "10", "tem_andorra", "home", "389455", None, "Marc Domenech", shirt_number=18, is_starter=True, minutes_played=90, nationality_raw="ESP", gender="male", age_group="senior", stratum="top_leagues"),
        LineupSlotInput("fotmob", "f_1", "m1", "2526", "20", "tem_andorra", "home", "1639357", None, "Marc Domenech", shirt_number=18, is_starter=True, minutes_played=90, dob="2002-11-01", dob_source_field="fotmob.birth_date", nationality_raw="ESP", gender="male", age_group="senior", stratum="top_leagues"),
    ]
    r2_slots = [
        LineupSlotInput("espn", "e_2", "m2", "2526", "11", "tem_ceuta", "home", "389455", None, "Marc Domenech", shirt_number=27, is_starter=True, minutes_played=90, nationality_raw="ESP", gender="male", age_group="senior", stratum="top_leagues"),
        LineupSlotInput("fotmob", "f_2", "m2", "2526", "20", "tem_andorra", "away", "1639357", None, "Marc Domenech", shirt_number=18, is_starter=True, minutes_played=90, dob="2002-11-01", dob_source_field="fotmob.birth_date", nationality_raw="ESP", gender="male", age_group="senior", stratum="top_leagues"),
    ]
    with IdentityStore(tmp_path / "cl_drift.duckdb") as store:
        r1 = run_player_resolution(store, r1_slots, run_id="r1")
        assert r1.invariants["all_ok"] is True
        eids1 = {r[0] for r in store.con.execute("SELECT entity_id FROM source_ref_current").fetchall()}
        assert len(eids1) == 1

        r2 = run_player_resolution(store, r2_slots, run_id="r2")
        assert r2.invariants["all_ok"] is True
        assert r2.invariants["cannot_link_violations"] == 0
        assert r2.invariants["preexisting_cannot_link_drift"] == 1
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue='player' AND reason_code='persisted_cannot_link_drift' AND status='open'"
        ).fetchone()[0] == 1

        d_sup = dismiss_superseded_open_reviews(store, "r2_sup")
        assert d_sup["superseded_reviews_dismissed"] == 0
        assert store.con.execute(
            "SELECT status FROM review_item WHERE reason_code='persisted_cannot_link_drift'"
        ).fetchone()[0] == "open"

        fp_after_r2 = compute_full_store_fingerprint(store)
        run_player_resolution(store, r2_slots, run_id="r3")
        assert compute_full_store_fingerprint(store) == fp_after_r2


def test_preexisting_tm_dob_drift_and_circuit_breaker_and_flora_club_guard(tmp_path: Path) -> None:
    """Covers the 3 fixes found during the full Wave 1 offline dry-run:
    1. Pre-existing TM DOB drift routes to persisted_dob_drift without failing all_ok
       (while direct verify_tm_player_invariants without preexisting map still fails).
    2. retire_female_scope preserves a parent club whose active parent_club source ref
       matches an active non-female team (e.g. Flora Tallinn).
    3. evaluate_run_circuit_breaker counts merges across run_id and f"{run_id}:*" stages.
    """
    from identity.lifecycle import evaluate_run_circuit_breaker
    from identity.store import compute_full_store_fingerprint, upsert_club_team
    from identity.tm_players import run_tm_player_resolution, verify_tm_player_invariants

    # 1. Pre-existing TM DOB drift
    with IdentityStore(tmp_path / "tm_drift.duckdb") as store:
        fm_ref = SourceRefKey("fotmob", "player_id", "global", "1126874")
        tm_ref = SourceRefKey("transfermarkt", "player_id", "global", "648541")
        eid, _ = reconcile_cluster(
            store, "r1", EntityType.PLAYER,
            [SourceRefRecord(fm_ref, EntityType.PLAYER, "Gabi Caschili", gender="male", age_group="senior")],
        )
        # Seed pre-existing TM assertion on the same entity (as of prior run r1)
        reconcile_cluster(
            store, "r1", EntityType.PLAYER,
            [
                SourceRefRecord(fm_ref, EntityType.PLAYER, "Gabi Caschili", gender="male", age_group="senior"),
                SourceRefRecord(tm_ref, EntityType.PLAYER, "Gabi Caschili", gender="male", age_group="senior"),
            ],
        )
        tm = TMPlayerInput(
            player_id=648541, player_slug="gabi-caschili", player_name="Gabi Caschili",
            position="CM", dob="2003-07-14", height_cm=182, nationality="Netherlands",
            latest_competition_id="NL1", latest_season_slug="2526", latest_club_id=123,
        )
        drifted_cl = CanonicalPlayerClusterInput(
            entity_id=eid, anchor_ref=fm_ref, member_refs=(fm_ref,),
            names=("Gabi Caschili",), canonical_name="Gabi Caschili",
            confirmed_dobs=("2003-06-14",), birth_years=(2003,),
            nationality_codes=("NED",), position_groups=("MID",), heights_cm=(182,),
            gender="male", age_group="senior", stratum="top_leagues",
        )
        # Without preexisting map, hard violation fires!
        strict_inv = verify_tm_player_invariants(
            store, tm_players_by_ref={tm_ref: tm}, canon_clusters_by_eid={eid: drifted_cl},
        )
        assert strict_inv["confirmed_dob_violations"] == 1
        assert strict_inv["all_ok"] is False

        # Through run_tm_player_resolution, pre-existing drift routes to review_item & stays 0-diff
        r2 = run_tm_player_resolution(
            store, [tm], [], [], canon_players=[drifted_cl], run_id="r2",
            enable_splink_tail=False, verify_invariants=True,
        )
        assert r2.invariants["all_ok"] is True
        assert r2.invariants["confirmed_dob_violations"] == 0
        assert r2.invariants["preexisting_dob_drift"] == 1
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue='player' AND reason_code='persisted_dob_drift' AND status='open'"
        ).fetchone()[0] == 1
        fp_after_r2 = compute_full_store_fingerprint(store)
        r3 = run_tm_player_resolution(
            store, [tm], [], [], canon_players=[drifted_cl], run_id="r3",
            enable_splink_tail=False, verify_invariants=True,
        )
        assert r3.invariants["all_ok"] is True
        assert compute_full_store_fingerprint(store) == fp_after_r2

    # 2. retire_female_scope preserves parent club backed by an active non-female team ref
    with IdentityStore(tmp_path / "flora.duckdb") as store:
        club_eid, _ = reconcile_cluster(
            store, "r1", EntityType.CLUB,
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "parent_club", "8155"), EntityType.CLUB, "Flora Tallinn")],
        )
        women_team_eid, _ = reconcile_cluster(
            store, "r1", EntityType.TEAM,
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "global", "999999"), EntityType.TEAM, "Flora Tallinn Women", gender="female")],
            gender="female",
        )
        upsert_club_team(
            store, team_entity_id=women_team_eid, club_entity_id=club_eid,
            team_kind="women", gender="unknown", age_group="unknown",
            country_code="EST", display_name="Flora Tallinn", is_provisional=True, confirmed_match_signatures=0,
        )
        # Active male team holds the same (fotmob, 8155) ref, grouped under a separate club_eid
        reconcile_cluster(
            store, "r1", EntityType.TEAM,
            [SourceRefRecord(SourceRefKey("fotmob", "team_id", "global", "8155"), EntityType.TEAM, "Flora", gender="male", age_group="senior")],
            gender="male", age_group="senior",
        )
        ret = retire_female_scope(store, "r2")
        assert ret["entities_retired"] == 1  # only the women team, NOT the parent club!
        club_status = store.con.execute("SELECT status FROM entity WHERE entity_id = ?", [club_eid]).fetchone()[0]
        assert club_status == "active"

    # 3. evaluate_run_circuit_breaker counts merges logged under f"{run_id}:*" stages
    with IdentityStore(tmp_path / "cb.duckdb") as store:
        e1, _ = reconcile_cluster(store, "seed", EntityType.TEAM, [SourceRefRecord(SourceRefKey("fotmob", "team_id", "global", "1"), EntityType.TEAM, "A")])
        e2, _ = reconcile_cluster(store, "seed", EntityType.TEAM, [SourceRefRecord(SourceRefKey("sofascore", "team_id", "global", "2"), EntityType.TEAM, "A")])
        store.merge_entities("wave1:p1", e2, e1, reason="test_merge", bypass_circuit_breaker=True)
        cb = evaluate_run_circuit_breaker(store, "wave1", pre_existing_active_entities=2, max_existing_merge_share=0.6, raise_on_trip=False)
        assert cb.system_merges_in_run == 1
        assert cb.existing_merge_share == 0.5
        assert cb.ok is True


def test_pipeline_upgrade_merge_share_allowance_reverts_after_upgrade(tmp_path: Path) -> None:
    """One-time algorithm_version upgrade allows up to max_upgrade_merge_share (2%),
    commits the new manifest version, and reverts to strict 0.5% on the very next run.
    """
    import pytest

    from identity.lifecycle import CircuitBreakerTripped
    from identity.pipeline import IncrementalPipelineConfig, run_incremental_pipeline
    from identity.snapshot import InputSliceManifest, TableSliceEntry

    state_db = tmp_path / "state" / "identity.duckdb"
    cfg = IncrementalPipelineConfig(
        state_db_path=state_db,
        spill_dir=tmp_path / "spill",
        human_backup_dir=tmp_path / "backup",
        max_existing_merge_share=0.005,
        max_upgrade_merge_share=0.02,
    )

    def _manifest(algo: str, run_id: str) -> InputSliceManifest:
        return InputSliceManifest(
            identity_version=run_id,
            run_id=run_id,
            policy_version="2026-12-26.1",
            algorithm_version=algo,
            created_at="2026-12-31T16:00:00+00:00",
            tables={
                "t": TableSliceEntry(table_name="t", snapshot_id="s1", row_count=100, key_hash="h1"),
            },
        )

    # Seed 100 active team entities under 0.2.0 (odd indices use sofascore so merges are cross-source)
    def _seed(store: IdentityStore, rid: str) -> None:
        for i in range(100):
            src = "sofascore" if i in (1, 3) else "fotmob"
            reconcile_cluster(
                store,
                rid,
                EntityType.TEAM,
                [SourceRefRecord(SourceRefKey(src, "team_id", "global", str(i)), EntityType.TEAM, f"Team {i}")],
            )

    run_incremental_pipeline(
        cfg,
        run_id="seed",
        identity_version="seed",
        input_manifest=_manifest("identity-p4b-0.2.0", "seed"),
        resolve_fn=_seed,
    )

    # Upgrade 0.2.0 -> 0.3.0 with 1 merge / 100 entities = 1.0% (> 0.5%, <= 2.0%) -> ALLOWED
    def _merge_one(store: IdentityStore, rid: str) -> None:
        e0 = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id='0'").fetchone()[0]
        e1 = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id='1'").fetchone()[0]
        store.merge_entities(f"{rid}:p1", e1, e0, reason="upgrade_merge", bypass_circuit_breaker=True)

    res_up = run_incremental_pipeline(
        cfg,
        run_id="upgrade",
        identity_version="upgrade",
        input_manifest=_manifest("identity-p4b-0.3.0", "upgrade"),
        resolve_fn=_merge_one,
    )
    assert res_up.circuit_breaker.ok is True
    assert res_up.circuit_breaker.existing_merge_share == 0.01

    # Next 0.3.0 -> 0.3.0 run with 1 merge / 99 entities = 1.01% (> 0.5%) -> BLOCKED
    def _merge_next(store: IdentityStore, rid: str) -> None:
        e2 = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id='2'").fetchone()[0]
        e3 = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id='3'").fetchone()[0]
        store.merge_entities(f"{rid}:p1", e3, e2, reason="unexpected_merge", bypass_circuit_breaker=True)

    with pytest.raises(CircuitBreakerTripped):
        run_incremental_pipeline(
            cfg,
            run_id="next_daily",
            identity_version="next_daily",
            input_manifest=_manifest("identity-p4b-0.3.0", "next_daily"),
            resolve_fn=_merge_next,
        )
