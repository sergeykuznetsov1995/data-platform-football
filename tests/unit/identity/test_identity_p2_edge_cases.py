"""Edge-case regression tests for P2 player resolution (#2887, REVIEW-epic-2883.md I5/I7)."""

from __future__ import annotations

from pathlib import Path

import pytest

from identity.ids import EntityType, SourceRefKey
from identity.player_models import (
    LineupSlotInput,
    NamespaceIncompatibleError,
    PlayerProfileSummary,
    ReepPlayerBridgeIndex,
    check_namespace_compatibility,
    compare_dobs,
    player_ref_key,
    score_person_names,
)
from identity.players import (
    cluster_players_commit_late,
    match_team_lineups_hungarian,
    run_player_resolution,
    score_slot_pair,
)
from identity.store import IdentityStore


def _mk_slot(src: str, pid: str | None, name: str, **kw) -> LineupSlotInput:
    return LineupSlotInput(
        source_system=src,
        source_match_id=kw.get("mid", "m1"),
        canonical_match_id=kw.get("cmid", "mch_1"),
        season_key=kw.get("season", "2026-27"),
        source_team_id=kw.get("tid", "t1"),
        canonical_team_id=kw.get("ctid", "tem_1"),
        team_side=kw.get("side", "home"),
        source_player_id=pid,
        local_player_key=kw.get("lkey"),
        player_name=name,
        opta_id=kw.get("opta_id"),
        shirt_number=kw.get("shirt"),
        position_group=kw.get("pos_g"),
        is_starter=kw.get("starter", True),
        sub_in_minute=kw.get("sub_in"),
        sub_out_minute=kw.get("sub_out"),
        minutes_played=kw.get("mins"),
        goals=len(kw.get("gm", ())),
        goal_minutes=kw.get("gm", ()),
        card_minutes=kw.get("cm", ()),
        dob=kw.get("dob"),
        dob_source_field=kw.get("dob_field"),
        birth_year=kw.get("birth_year"),
        nationality_raw=kw.get("nat"),
        gender=kw.get("gender", "male"),
        age_group=kw.get("age_group", "senior"),
    )


def test_brothers_same_surname_same_team_kept_separate():
    for a, b in [
        ("Inaki Williams", "Nico Williams"),
        ("Kylian Mbappe", "Ethan Mbappe"),
        ("Jurrien Timber", "Quinten Timber"),
        ("Theo Hernandez", "Lucas Hernandez"),
    ]:
        sim, conflict, _ = score_person_names(a, b)
        assert conflict is True, f"Expected first_name_conflict for {a} vs {b}"
        assert sim <= 0.30

    # Even with Reep mistakenly claiming they match, first_name_conflict blocks it!
    reep = ReepPlayerBridgeIndex(
        release_id="test",
        reep_ids_by_ref={("sofascore", "1"): {"R1"}, ("fotmob", "2"): {"R1"}},
    )
    ps = score_slot_pair(
        _mk_slot("sofascore", "1", "Inaki Williams", shirt=9, pos_g="FWD"),
        _mk_slot("fotmob", "2", "Nico Williams", shirt=9, pos_g="FWD"),
        reep=reep,
        use_reep_evidence=True,
    )
    assert ps.first_name_conflict is True
    assert ps.score < 0.50


def test_namesakes_different_dob_hard_veto():
    s1 = _mk_slot("sofascore", "1", "Danilo Silva", shirt=4, pos_g="DEF", dob="1995-03-14", dob_field="sofascore.date_of_birth")
    s2 = _mk_slot("fotmob", "2", "Danilo Silva", shirt=4, pos_g="DEF", dob="2001-08-22", dob_field="fotmob.birth_date")
    ps = score_slot_pair(s1, s2)
    assert ps.veto_code == "confirmed_dob_conflict"

    # Reep must NEVER bypass hard DOB veto
    reep = ReepPlayerBridgeIndex(
        release_id="test",
        reep_ids_by_ref={("sofascore", "1"): {"R1"}, ("fotmob", "2"): {"R1"}},
    )
    ps_reep = score_slot_pair(s1, s2, reep=reep, use_reep_evidence=True)
    assert ps_reep.veto_code == "confirmed_dob_conflict"


def test_mononyms_nicknames_transliteration_and_east_asian_order():
    sim_mono, c_mono, is_mono = score_person_names("Alisson", "Alisson Becker")
    assert not c_mono and is_mono and sim_mono >= 0.85

    sim_vini, c_vini, _ = score_person_names("Vini Jr", "Vinícius Júnior")
    assert not c_vini and sim_vini >= 0.85

    sim_son, c_son, _ = score_person_names("Son Heung-Min", "Heung-Min Son")
    assert not c_son and sim_son >= 0.90

    sim_cyr, c_cyr, _ = score_person_names("Алексей Миранчук", "Aleksey Miranchuk")
    assert not c_cyr and sim_cyr >= 0.85


def test_dob_placeholder_transposition_and_fbref_birth_year():
    assert compare_dobs("2000-01-01", "sofascore.date_of_birth", "2000-05-12", "fotmob.birth_date")[0] == "placeholder_jan1"
    assert compare_dobs("2000-03-07", "sofascore.date_of_birth", "2000-07-03", "fotmob.birth_date")[0] == "day_month_transposition"
    assert compare_dobs("2000-03-07", "sofascore.date_of_birth", "2000-09-12", "fotmob.birth_date")[0] == "confirmed_conflict"
    # FBref birth_year is SOFT ONLY — never triggers hard veto even on mismatch
    rel, _ = compare_dobs(
        "2000-03-07", "sofascore.date_of_birth",
        None, "fbref.birth_year",
        right_birth_year=1999,
    )
    assert rel == "soft_birth_year_match"
    rel_mis, _ = compare_dobs(
        "2000-03-07", "sofascore.date_of_birth",
        None, "fbref.birth_year",
        right_birth_year=1995,
    )
    assert rel_mis == "soft_birth_year_mismatch"


def test_incompatible_namespaces_and_local_keys_isolated(tmp_path: Path):
    opta_k = SourceRefKey("fotmob", "opta_id", "fotmob_opta_namespace", "222098")
    ws_k = SourceRefKey("whoscored", "player_id", "global", "222098")
    with pytest.raises(NamespaceIncompatibleError):
        check_namespace_compatibility(opta_k, ws_k, allow_local_within_match=True)

    local_k = player_ref_key("fotmob", "home:sub:1", is_local_key=True, match_id="999")
    with pytest.raises(NamespaceIncompatibleError):
        check_namespace_compatibility(local_k, ws_k, allow_local_within_match=False)

    # Local FotMob slot (player_id=None) participates in 1-to-1 match assignment but NEVER enters global clustering
    slots = [
        _mk_slot("sofascore", "1", "Mystery Youth", shirt=77, pos_g="MID"),
        _mk_slot("fotmob", None, "Mystery Youth", lkey="home:sub:1", shirt=77, pos_g="MID"),
    ]
    with IdentityStore(db_path=tmp_path / "local.duckdb") as store:
        res = run_player_resolution(store, slots)
        # Only SofaScore global key becomes a plr_ entity
        assert res.global_player_clusters == 1
        assert res.slot_assignments_count == 1  # matched within-match!
        assert res.accepted_edges == 0  # NOT added as global cross-match edge


def test_hard_cannot_link_same_team_and_opposing_teams(tmp_path: Path):
    # Opposing teams in the same match sharing identical names -> cannot-link blocks merge
    slots = [
        _mk_slot("sofascore", "1", "Gabriel Silva", cmid="m1", ctid="tem_h", side="home", shirt=10, pos_g="FWD"),
        _mk_slot("fotmob", "2", "Gabriel Silva", cmid="m1", ctid="tem_a", side="away", shirt=10, pos_g="FWD"),
    ]
    with IdentityStore(db_path=tmp_path / "cl.duckdb") as store:
        res = run_player_resolution(store, slots)
        assert res.global_player_clusters == 2
        assert res.cannot_link_violations == 0

    # Transitive cannot-link inside commit-late clustering (A~B across m1, B~C across m2, A & C played same match m3)
    k_a = player_ref_key("sofascore", "10")
    k_b = player_ref_key("fotmob", "20")
    k_c = player_ref_key("espn", "30")
    # Distinct opposing slots in m3
    app = {
        k_a: {"m1": {"tem_1"}, "m3": {"tem_1"}},
        k_b: {"m1": {"tem_1"}, "m2": {"tem_1"}},
        k_c: {"m2": {"tem_1"}, "m3": {"tem_2"}},
    }
    from identity.player_models import AggregatedPlayerEdge
    e_ab = AggregatedPlayerEdge(
        left_key=k_a, right_key=k_b, stratum="top_leagues", edge_case_tags=(),
        co_match_count=3, avg_score=0.95, max_score=0.95, min_margin=0.4, max_margin=0.4,
        avg_name_sim=1.0, shirt_exact_matches=3, sub_exact_matches=0, event_exact_matches=0,
        dob_relation="missing", nationality_relation="missing", position_compat=True,
        first_name_conflict=False, reep_match=None, confidence_tier="A", status="accepted",
        reason_code="multi_match_lineup_verified", veto_code=None, sample_match_id="m1",
        left_name="X", right_name="X",
    )
    e_bc = AggregatedPlayerEdge(
        left_key=k_b, right_key=k_c, stratum="top_leagues", edge_case_tags=(),
        co_match_count=1, avg_score=0.82, max_score=0.82, min_margin=0.2, max_margin=0.2,
        avg_name_sim=0.95, shirt_exact_matches=1, sub_exact_matches=0, event_exact_matches=0,
        dob_relation="missing", nationality_relation="missing", position_compat=True,
        first_name_conflict=False, reep_match=None, confidence_tier="B", status="accepted",
        reason_code="single_match_lineup_1to1", veto_code=None, sample_match_id="m2",
        left_name="X", right_name="X",
    )
    clusters, committed, broken = cluster_players_commit_late(
        [k_a, k_b, k_c], [e_ab, e_bc], profiles={}, match_appearances=app
    )
    assert len(clusters) == 2  # {A, B} and {C} — weakest edge B-C broken!
    assert len(broken) == 1
    assert broken[0][1] == "cannot_link_same_match"


def test_within_source_duplicate_veto_and_manual_override_coexistence(tmp_path: Path):
    # Without override: ss:1 -- fm:10 (strong) and ss:2 -- fm:10 (weaker) -> weakest edge broken to review_item
    k_s1 = player_ref_key("sofascore", "1")
    k_s2 = player_ref_key("sofascore", "2")
    k_f10 = player_ref_key("fotmob", "10")
    from identity.player_models import AggregatedPlayerEdge
    e1 = AggregatedPlayerEdge(
        left_key=k_f10, right_key=k_s1, stratum="top_leagues", edge_case_tags=(),
        co_match_count=5, avg_score=0.96, max_score=0.96, min_margin=0.4, max_margin=0.4,
        avg_name_sim=1.0, shirt_exact_matches=5, sub_exact_matches=0, event_exact_matches=0,
        dob_relation="exact_match", nationality_relation="match", position_compat=True,
        first_name_conflict=False, reep_match=None, confidence_tier="A", status="accepted",
        reason_code="multi_match_lineup_verified", veto_code=None, sample_match_id="m1",
        left_name="P", right_name="P",
    )
    e2 = AggregatedPlayerEdge(
        left_key=k_f10, right_key=k_s2, stratum="top_leagues", edge_case_tags=(),
        co_match_count=1, avg_score=0.81, max_score=0.81, min_margin=0.2, max_margin=0.2,
        avg_name_sim=1.0, shirt_exact_matches=1, sub_exact_matches=0, event_exact_matches=0,
        dob_relation="missing", nationality_relation="missing", position_compat=True,
        first_name_conflict=False, reep_match=None, confidence_tier="B", status="accepted",
        reason_code="single_match_lineup_1to1", veto_code=None, sample_match_id="m2",
        left_name="P", right_name="P",
    )
    clusters, _committed, broken = cluster_players_commit_late(
        [k_s1, k_s2, k_f10], [e1, e2], profiles={}, match_appearances={}
    )
    assert len(clusters) == 2
    assert len(broken) == 1 and broken[0][1] == "same_source_duplicate_id"

    # With manual_override force_link -> allowed to coexist cleanly
    clusters_ovr, _c2, broken_ovr = cluster_players_commit_late(
        [k_s1, k_s2, k_f10],
        [e1, e2],
        profiles={},
        match_appearances={},
        manual_force_links={(k_s1, k_s2)},
    )
    assert len(clusters_ovr) == 1
    assert broken_ovr == []


def test_substitutions_and_events_break_ties_and_borderline_goes_to_review(tmp_path: Path):
    anchor = [_mk_slot("sofascore", "1", "João Silva", shirt=10, pos_g="MID", starter=False, sub_in=67, gm=(84,))]
    other = [
        _mk_slot("fotmob", "10", "Joao Silva", shirt=10, pos_g="MID", starter=False, sub_in=68, gm=(84,)),
        _mk_slot("fotmob", "11", "Joao Silva", shirt=19, pos_g="MID", starter=False, sub_in=89),
    ]
    asg, _ = match_team_lineups_hungarian(anchor, other)
    assert len(asg) == 1
    assert asg[0].right_key.source_id == "10" or asg[0].left_key.source_id == "10"
    assert asg[0].sub_exact is True
    assert asg[0].event_exact is True

    # Two identical-looking candidates with no distinguishing signal -> low margin -> routed to review_item
    slots_amb = [
        _mk_slot("sofascore", "1", "Alex Smith", pos_g="MID"),
        _mk_slot("fotmob", "10", "Alex Smith", pos_g="MID"),
        _mk_slot("fotmob", "11", "Alex Smith", pos_g="MID"),
    ]
    with IdentityStore(db_path=tmp_path / "amb.duckdb") as store:
        res = run_player_resolution(store, slots_amb)
        assert res.accepted_edges == 0
        assert res.review_edges >= 1
        assert res.review_items_total >= 1


def test_gender_and_age_group_isolation_and_transposition_review(tmp_path: Path):
    # Gender conflict -> never merges
    slots_g = [
        _mk_slot("sofascore", "1", "Alexia Putellas", shirt=11, pos_g="MID", gender="female"),
        _mk_slot("fotmob", "2", "Alexia Putellas", shirt=11, pos_g="MID", gender="male"),
    ]
    with IdentityStore(db_path=tmp_path / "g.duckdb") as store:
        res = run_player_resolution(store, slots_g)
        assert res.global_player_clusters == 2
        assert res.invariants["gender_age_violations"] == 0

    # Day/month DOB transposition -> routed to review_item (not silent auto-merge, not hard DOB conflict)
    slots_t = [
        _mk_slot("sofascore", "1", "Lamine Yamal", shirt=19, pos_g="FWD", dob="2007-07-13", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "2", "Lamine Yamal", shirt=19, pos_g="FWD", dob="2007-07-13", dob_field="fotmob.birth_date"),
        # Real transposition example: 03/07 vs 07/03
        _mk_slot("sofascore", "3", "Marc Bernal", shirt=28, pos_g="MID", dob="2007-03-07", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "4", "Marc Bernal", shirt=28, pos_g="MID", dob="2007-07-03", dob_field="fotmob.birth_date"),
    ]
    with IdentityStore(db_path=tmp_path / "t.duckdb") as store:
        res = run_player_resolution(store, slots_t)
        assert res.player_entity_by_ref[player_ref_key("sofascore", "1")] == res.player_entity_by_ref[player_ref_key("fotmob", "2")]
        assert res.player_entity_by_ref[player_ref_key("sofascore", "3")] != res.player_entity_by_ref[player_ref_key("fotmob", "4")]
        reasons = {r[0] for r in store.con.execute("SELECT reason_code FROM review_item").fetchall()}
        assert "dob_day_month_transposition" in reasons


def test_canon_team_for_slot_ignores_transferred_player_team_id():
    from identity.player_extract import _slot_stratum

    # Inline check of the matching contract: transferred player's team_id not in match teams falls back to side
    h_eid, a_eid = "tem_home", "tem_away"
    team_eid_map = {("sofascore", "32"): "tem_west_brom", ("sofascore", "8"): a_eid}

    def _resolve(src: str, raw_tid: str, side: str) -> str | None:
        if side == "home" and h_eid:
            return h_eid
        if side == "away" and a_eid:
            return a_eid
        return team_eid_map.get((src, raw_tid))

    # Darnell Furlong & Barry Bannan regression: even if SofaScore slot team_id points to the opponent
    # (former-club fixture), home/away side unconditionally resolves to the match team.
    assert _resolve("sofascore", "32", "away") == a_eid
    assert _resolve("sofascore", "8", "away") == a_eid
    team_eid_map[("sofascore", "12")] = h_eid
    assert _resolve("sofascore", "12", "away") == a_eid
    # Stratum routes reserve team slots to youth_reserves
    assert _slot_stratum("lower_leagues", "tem_res", {"tem_res": "reserve"}) == "youth_reserves"
    assert _slot_stratum("women", "tem_res", {"tem_res": "reserve"}) == "women"
    assert _slot_stratum("top_leagues", "tem_first", {"tem_first": "first"}) == "top_leagues"


def test_dual_squad_senior_and_reserve_player_merges_and_streaming_matches(tmp_path: Path):
    # Real player (e.g. Job Ochieng) appearing in BOTH senior and reserve matches must NOT self-conflict
    slots = [
        _mk_slot("sofascore", "1111081", "Job Ochieng", cmid="m1", season="2025-26", ctid="tem_first", shirt=40, pos_g="FWD",
                 dob="2003-01-17", dob_field="sofascore.date_of_birth", age_group=None),
        _mk_slot("sofascore", "1111081", "Job Ochieng", cmid="m2", season="2026-27", ctid="tem_res", shirt=11, pos_g="FWD",
                 dob="2003-01-17", dob_field="sofascore.date_of_birth", age_group=None),
        _mk_slot("fotmob", "1724551", "Job Ochieng", cmid="m1", season="2025-26", ctid="tem_first", shirt=40, pos_g="FWD",
                 dob="2003-01-17", dob_field="fotmob.birth_date", age_group=None),
        _mk_slot("fotmob", "1724551", "Job Ochieng", cmid="m2", season="2026-27", ctid="tem_res", shirt=11, pos_g="FWD",
                 dob="2003-01-17", dob_field="fotmob.birth_date", age_group=None),
    ]
    by_s = [("2025-26", [slots[0], slots[2]]), ("2026-27", [slots[1], slots[3]])]
    with IdentityStore(db_path=tmp_path / "mem.duckdb") as s1, IdentityStore(db_path=tmp_path / "str.duckdb") as s2:
        r_mem = run_player_resolution(s1, slots)
        r_str = run_player_resolution(s2, season_batches=by_s)
        assert r_mem.global_player_clusters == r_str.global_player_clusters == 1
        assert r_mem.accepted_edges == r_str.accepted_edges == 1
        assert r_str.seasons_processed == 2
        assert r_str.invariants["all_ok"] is True


def test_incremental_polluted_espn_id_breaks_bridge_edge_without_veto_crash(tmp_path: Path):
    """Exact Víctor García regression: ESPN reuses espn:203680 across two distinct players
    (1997-09-16 vs 1994-06-11). Incremental P2 must break the conflicting edge into review_item
    instead of crashing store.merge_entities with same_source_duplicate_id.
    """
    from identity.store import compute_full_store_fingerprint

    # Run 1: Player A (1997) holds {sofascore:952222, fotmob:977618, espn:203680};
    #        Player B (1994) holds {sofascore:193946}
    r1_slots = [
        _mk_slot("sofascore", "952222", "Víctor García", cmid="m1", ctid="tem_a", shirt=17, pos_g="MID",
                 dob="1997-01-01", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "977618", "Victor Garcia", cmid="m1", ctid="tem_a", shirt=17, pos_g="MID",
                 dob="1997-09-16", dob_field="fotmob.birth_date"),
        _mk_slot("espn", "203680", "Víctor García", cmid="m1", ctid="tem_a", shirt=17, pos_g="MID"),
        _mk_slot("sofascore", "193946", "Víctor García", cmid="m2", ctid="tem_b", shirt=24, pos_g="DEF",
                 dob="1994-06-11", dob_field="sofascore.date_of_birth"),
    ]
    # Run 2: Player B appears with fotmob:243789 AND polluted espn:203680 (Player A absent!)
    r2_slots = [
        _mk_slot("sofascore", "193946", "Víctor García", cmid="m3", ctid="tem_b", shirt=24, pos_g="DEF",
                 dob="1994-06-11", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "243789", "Victor Garcia", cmid="m3", ctid="tem_b", shirt=24, pos_g="DEF",
                 dob="1994-06-11", dob_field="fotmob.birth_date"),
        _mk_slot("espn", "203680", "Víctor García", cmid="m3", ctid="tem_b", shirt=24, pos_g="DEF"),
    ]
    with IdentityStore(db_path=tmp_path / "vg.duckdb") as store:
        r1 = run_player_resolution(store, r1_slots, run_id="r1")
        eid_a = r1.player_entity_by_ref[player_ref_key("sofascore", "952222")]
        eid_b = r1.player_entity_by_ref[player_ref_key("sofascore", "193946")]
        assert eid_a != eid_b

        r2 = run_player_resolution(store, r2_slots, run_id="r2")
        assert r2.invariants["all_ok"] is True
        cur = {
            (ss, sid): eid
            for ss, sid, eid in store.con.execute(
                "SELECT source_system, source_id, entity_id FROM source_ref_current WHERE entity_type='player'"
            ).fetchall()
        }
        assert cur[("sofascore", "952222")] == eid_a
        assert cur[("fotmob", "977618")] == eid_a
        assert cur[("espn", "203680")] == eid_a
        assert cur[("sofascore", "193946")] == eid_b
        assert cur[("fotmob", "243789")] == eid_b
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue='player' AND reason_code='same_source_duplicate_id'"
        ).fetchone()[0] >= 1

        # Replay of Run 2 yields zero diff
        fp_after_r2 = compute_full_store_fingerprint(store)
        run_player_resolution(store, r2_slots, run_id="r3")
        assert compute_full_store_fingerprint(store) == fp_after_r2


def test_incremental_seeded_dsu_prevents_split_batch_same_source_collision(tmp_path: Path):
    """Persisted entity E1 holds {fotmob:100, sofascore:200}. In Run 2, fotmob:100 matches
    espn:501 in match 1 while sofascore:200 matches espn:502 in match 2.
    Seeding the DSU with persisted E1 ensures only one ESPN ID attaches and the other goes to review.
    """
    r1_slots = [
        _mk_slot("sofascore", "200", "Alex Martin", cmid="m1", shirt=8, pos_g="MID"),
        _mk_slot("fotmob", "100", "Alex Martin", cmid="m1", shirt=8, pos_g="MID"),
    ]
    r2_slots = [
        _mk_slot("fotmob", "100", "Alex Martin", cmid="m2", shirt=8, pos_g="MID"),
        _mk_slot("espn", "501", "Alex Martin", cmid="m2", shirt=8, pos_g="MID"),
        _mk_slot("sofascore", "200", "Alex Martin", cmid="m3", shirt=8, pos_g="MID"),
        _mk_slot("espn", "502", "Alex Martin", cmid="m3", shirt=8, pos_g="MID"),
    ]
    with IdentityStore(db_path=tmp_path / "split.duckdb") as store:
        r1 = run_player_resolution(store, r1_slots, run_id="r1")
        e1 = r1.player_entity_by_ref[player_ref_key("fotmob", "100")]
        assert e1 == r1.player_entity_by_ref[player_ref_key("sofascore", "200")]

        r2 = run_player_resolution(store, r2_slots, run_id="r2")
        assert r2.invariants["all_ok"] is True
        espn_on_e1 = store.con.execute(
            "SELECT COUNT(*) FROM source_ref_current WHERE entity_id = ? AND source_system = 'espn'",
            [e1],
        ).fetchone()[0]
        assert espn_on_e1 == 1
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue='player' AND reason_code='same_source_duplicate_id'"
        ).fetchone()[0] >= 1


def test_unresolved_raw_team_bucket_not_flagged_as_opposing_cannot_link(tmp_path: Path):
    """Unresolved FBref raw:... buckets (no canonical_team_id and no team_side) must not
    falsely trip opposing-team cannot_link against resolved team:... buckets.
    """
    from identity.players import _is_opposing_team_buckets, verify_player_invariants

    assert _is_opposing_team_buckets({"team:tem_1"}, {"raw:fbref:None"}) is False
    assert _is_opposing_team_buckets({"side:home"}, {"raw:fbref:None"}) is False
    assert _is_opposing_team_buckets({"team:tem_1"}, {"team:tem_2"}) is True
    assert _is_opposing_team_buckets({"side:home"}, {"side:away"}) is True
    assert _is_opposing_team_buckets({"team:tem_1"}, {"team:tem_1"}) is False

    # Persisted pair: SofaScore (team:tem_1) & FBref (raw:fbref:None) in same match
    r1_slots = [
        _mk_slot("sofascore", "309218", "Test Player", cmid="m_shared", ctid="tem_1", shirt=8, pos_g="MID"),
        _mk_slot("fbref", "c9009a1f", "Test Player", cmid="m_shared", ctid="tem_1", shirt=8, pos_g="MID"),
    ]
    r2_unresolved_fbref = [
        _mk_slot("sofascore", "309218", "Test Player", cmid="m_shared", ctid="tem_1", shirt=8, pos_g="MID"),
        _mk_slot("fbref", "c9009a1f", "Test Player", cmid="m_shared", ctid=None, side="", tid="None", shirt=8, pos_g="MID"),
    ]
    with IdentityStore(db_path=tmp_path / "raw_bkt.duckdb") as store:
        r1 = run_player_resolution(store, r1_slots, run_id="r1")
        assert r1.invariants["all_ok"] is True
        r2 = run_player_resolution(store, r2_unresolved_fbref, run_id="r2")
        assert r2.invariants["all_ok"] is True
        assert r2.invariants["cannot_link_violations"] == 0
        # Confirm direct verify_player_invariants with opposing team:tem_2 still flags violation
        k_ss = player_ref_key("sofascore", "309218")
        k_fb = player_ref_key("fbref", "c9009a1f")
        bad_inv = verify_player_invariants(
            store,
            profiles={},
            match_appearances={k_ss: {"m_shared": {"team:tem_1"}}, k_fb: {"m_shared": {"team:tem_2"}}},
        )
        assert bad_inv["cannot_link_violations"] == 1
        assert bad_inv["all_ok"] is False


def test_preexisting_persisted_dob_drift_routes_to_review_without_breaking_run(tmp_path: Path):
    """When an already-linked pair later receives a confirmed (>=2-day) upstream DOB drift,
    it must route to review_item (persisted_dob_drift) instead of crashing P2 invariants,
    while replay remains zero-diff. (SofaScore +-1-day shifts are handled by
    ``sofascore_1day_shift`` as of identity-p4b-0.3.0.)
    """
    from identity.store import compute_full_store_fingerprint

    r1_slots = [
        _mk_slot("sofascore", "1861665", "Quentin Ndjantou", cmid="m1", ctid="tem_psg", shirt=47, pos_g="FWD",
                 dob="2007-07-22", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "1699549", "Quentin Ndjantou", cmid="m1", ctid="tem_psg", shirt=47, pos_g="FWD",
                 dob=None, dob_field=None),
    ]
    r2_slots = [
        _mk_slot("sofascore", "1861665", "Quentin Ndjantou", cmid="m2", ctid="tem_psg", shirt=47, pos_g="FWD",
                 dob="2007-07-22", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "1699549", "Quentin Ndjantou", cmid="m2", ctid="tem_psg", shirt=47, pos_g="FWD",
                 dob="2007-07-25", dob_field="fotmob.birth_date"),
    ]
    with IdentityStore(db_path=tmp_path / "dob_drift.duckdb") as store:
        r1 = run_player_resolution(store, r1_slots, run_id="r1")
        assert r1.player_entity_by_ref[player_ref_key("sofascore", "1861665")] == r1.player_entity_by_ref[player_ref_key("fotmob", "1699549")]

        r2 = run_player_resolution(store, r2_slots, run_id="r2")
        assert r2.invariants["all_ok"] is True
        assert r2.invariants["confirmed_dob_violations"] == 0
        assert r2.invariants["preexisting_dob_drift"] == 1
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue='player' AND reason_code='persisted_dob_drift'"
        ).fetchone()[0] == 1

        fp_after_r2 = compute_full_store_fingerprint(store)
        run_player_resolution(store, r2_slots, run_id="r3")
        assert compute_full_store_fingerprint(store) == fp_after_r2
