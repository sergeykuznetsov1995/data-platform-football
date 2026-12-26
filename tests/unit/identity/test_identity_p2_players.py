"""Core unit & golden-fixture tests for P2 player lineup resolution (#2887)."""

from __future__ import annotations

import csv
import random
from pathlib import Path

import pytest

from identity.ids import SourceRefKey
from identity.player_benchmark import evaluate_fpl_id_map_benchmark
from identity.player_extract import load_player_slice
from identity.player_models import (
    LineupSlotInput,
    PlayerProfileSummary,
    ReepPlayerBridgeIndex,
    compare_dobs,
    normalize_position_group,
    player_ref_key,
    score_person_names,
)
from identity.players import (
    cluster_players_commit_late,
    match_team_lineups_all_sources,
    match_team_lineups_hungarian,
    run_player_resolution,
    score_slot_pair,
    select_lineup_anchor,
)
from identity.store import IdentityStore, compute_full_store_fingerprint

FIXTURE_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "identity" / "p2_players_sample"


def _mk_slot(
    src: str,
    pid: str | None,
    name: str,
    *,
    mid: str = "m1",
    cmid: str = "mch_1",
    season: str = "2026-27",
    tid: str = "t1",
    ctid: str | None = "tem_1",
    side: str = "home",
    lkey: str | None = None,
    shirt: int | None = None,
    pos: str | None = None,
    pos_g: str | None = None,
    starter: bool | None = True,
    sub_in: int | None = None,
    sub_out: int | None = None,
    mins: int | None = None,
    dob: str | None = None,
    dob_field: str | None = None,
    birth_year: int | None = None,
    nat: str | None = None,
    gender: str | None = "male",
    age_group: str | None = "senior",
    opta_id: str | None = None,
    goal_minutes: tuple[int, ...] = (),
    card_minutes: tuple[int, ...] = (),
) -> LineupSlotInput:
    return LineupSlotInput(
        source_system=src,
        source_match_id=mid,
        canonical_match_id=cmid,
        season_key=season,
        source_team_id=tid,
        canonical_team_id=ctid,
        team_side=side,
        source_player_id=pid,
        local_player_key=lkey,
        player_name=name,
        opta_id=opta_id,
        shirt_number=shirt,
        position_raw=pos,
        position_group=pos_g,
        is_starter=starter,
        sub_in_minute=sub_in,
        sub_out_minute=sub_out,
        minutes_played=mins,
        goals=len(goal_minutes),
        goal_minutes=goal_minutes,
        card_minutes=card_minutes,
        dob=dob,
        dob_source_field=dob_field,
        birth_year=birth_year,
        nationality_raw=nat,
        gender=gender,
        age_group=age_group,
    )


def test_golden_fixture_resolution_and_replay_zero_diff(tmp_path: Path):
    slots, profiles = load_player_slice(FIXTURE_DIR)
    assert len(slots) == 14
    db_path = tmp_path / "p2.duckdb"
    with IdentityStore(db_path=db_path) as store:
        res1 = run_player_resolution(store, slots, profiles=profiles, use_reep_evidence=False, run_id="r1")
        assert res1.invariants["all_ok"] is True
        assert res1.cannot_link_violations == 0
        # 5 distinct canonical players: Melih, Inaki, Nico, Alisson, Jude
        assert res1.global_player_clusters == 5
        assert res1.multi_source_player_clusters == 5
        assert res1.slot_resolution_rate == 1.0
        # SofaScore has 5 slots (more complete than WS's 4), so SS is selected as anchor
        assert res1.anchor_counts_by_source == {"sofascore": 1}

        # Verify Inaki & Nico Williams stayed strictly separate
        ws_inaki = res1.player_entity_by_ref[player_ref_key("whoscored", "1001")]
        ws_nico = res1.player_entity_by_ref[player_ref_key("whoscored", "1002")]
        assert ws_inaki != ws_nico

        # Verify Melih Kabasakal WS 313474 linked to FM 718867 (never conflated with opta_id=222098)
        assert res1.player_entity_by_ref[player_ref_key("whoscored", "313474")] == res1.player_entity_by_ref[player_ref_key("fotmob", "718867")]
        assert res1.player_entity_by_ref[player_ref_key("fotmob", "718867")] == res1.player_entity_by_ref[player_ref_key("sofascore", "3000")]

        # Verify mononym Alisson linked to Alisson Becker
        assert res1.player_entity_by_ref[player_ref_key("whoscored", "114147")] == res1.player_entity_by_ref[player_ref_key("fotmob", "2003")]

        # Replay against persisted state -> 0 changes across ALL 14 tables!
        fp1 = compute_full_store_fingerprint(store)
        res2 = run_player_resolution(store, slots, profiles=profiles, use_reep_evidence=False, run_id="r2")
        fp2 = compute_full_store_fingerprint(store)
        assert fp1 == fp2
        assert res2.store_stats["created_entities"] == 0
        assert res2.store_stats["added_xrefs"] == 0
        assert res2.store_stats["merges"] == 0
        assert res2.review_items_created == 0


def test_anchor_selection_completeness_and_tiebreak():
    ss = [_mk_slot("sofascore", "1", "A", shirt=9, mins=90), _mk_slot("sofascore", "2", "B", shirt=10, mins=90)]
    ws_smaller = [_mk_slot("whoscored", "10", "A", shirt=9, mins=90)]
    # FotMob/SofaScore with MORE slots beats smaller WhoScored
    assert select_lineup_anchor({"sofascore": ss, "whoscored": ws_smaller}) == "sofascore"
    # On exact completeness tie: WS -> FM -> SS -> ESPN -> FBref
    fm = [_mk_slot("fotmob", "20", "A", shirt=9, mins=90), _mk_slot("fotmob", "21", "B", shirt=10, mins=90)]
    ws = [_mk_slot("whoscored", "30", "A", shirt=9, mins=90), _mk_slot("whoscored", "31", "B", shirt=10, mins=90)]
    assert select_lineup_anchor({"sofascore": ss, "fotmob": fm, "whoscored": ws}) == "whoscored"
    assert select_lineup_anchor({"sofascore": ss, "fotmob": fm}) == "fotmob"


def test_rectangular_hungarian_rejects_excess_players_and_is_deterministic():
    anchor = [
        _mk_slot("sofascore", "1", "Bukayo Saka", shirt=7, pos_g="FWD"),
        _mk_slot("sofascore", "2", "Martin Odegaard", shirt=8, pos_g="MID"),
    ]
    other = [
        _mk_slot("fotmob", "10", "Bukayo Saka", shirt=7, pos_g="FWD"),
        _mk_slot("fotmob", "20", "Martin Odegaard", shirt=8, pos_g="MID"),
        _mk_slot("fotmob", "30", "Completely Different Bench Guy", shirt=99, pos_g="GK", starter=False),
    ]
    asg1, _ = match_team_lineups_hungarian(anchor, other)
    assert len(asg1) == 2
    matched_fm = {a.right_key.source_id if a.right_key.source_system == "fotmob" else a.left_key.source_id for a in asg1}
    assert matched_fm == {"10", "20"}  # excess slot #99 NOT forced!

    # Shuffle inputs -> identical output
    rng = random.Random(42)
    a_shuf, o_shuf = list(anchor), list(other)
    rng.shuffle(a_shuf)
    rng.shuffle(o_shuf)
    asg2, _ = match_team_lineups_hungarian(a_shuf, o_shuf)
    assert [(a.left_key, a.right_key, a.score) for a in asg1] == [(a.left_key, a.right_key, a.score) for a in asg2]


def test_secondary_matching_recovers_player_absent_from_anchor():
    ws = [_mk_slot("whoscored", "1", "Bukayo Saka", shirt=7, pos_g="FWD")]
    fm = [
        _mk_slot("fotmob", "10", "Bukayo Saka", shirt=7, pos_g="FWD"),
        _mk_slot("fotmob", "11", "Ethan Nwaneri", shirt=53, pos_g="MID", starter=False, sub_in=78),
    ]
    ss = [
        _mk_slot("sofascore", "20", "Bukayo Saka", shirt=7, pos_g="FWD"),
        _mk_slot("sofascore", "21", "Ethan Nwaneri", shirt=53, pos_g="MID", starter=False, sub_in=78),
    ]
    # Note: make WS tiebreak anchor even with fewer? No, give WS extra dummy so WS IS anchor
    ws.extend([
        _mk_slot("whoscored", "2", "Unmatched Dummy One", shirt=88, pos_g="DEF", mins=90),
        _mk_slot("whoscored", "3", "Unmatched Dummy Two", shirt=89, pos_g="DEF", mins=90),
    ])
    anchor, asg, _vet, _matched = match_team_lineups_all_sources({"whoscored": ws, "fotmob": fm, "sofascore": ss})
    assert anchor == "whoscored"
    sec = [a for a in asg if a.is_secondary_match]
    assert len(sec) == 1
    assert {sec[0].left_key.source_id, sec[0].right_key.source_id} == {"11", "21"}


def test_position_normalization_all_five_sources():
    assert normalize_position_group("sofascore", "G") == "GK"
    assert normalize_position_group("sofascore", "D") == "DEF"
    assert normalize_position_group("sofascore", "M") == "MID"
    assert normalize_position_group("sofascore", "F") == "FWD"
    assert normalize_position_group("fotmob", "11") == "GK"
    assert normalize_position_group("fotmob", "35", usual_position_id=1) == "DEF"
    assert normalize_position_group("fotmob", "66", usual_position_id=2) == "MID"
    assert normalize_position_group("fotmob", "115", usual_position_id=3) == "FWD"
    assert normalize_position_group("whoscored", "DMC") == "MID"
    assert normalize_position_group("whoscored", "Sub") == "SUB"
    assert normalize_position_group("espn", "Center Right Midfielder") == "MID"
    assert normalize_position_group("espn", "Goalkeeper") == "GK"
    assert normalize_position_group("fbref", "DF,MF") == "DEF"
    assert normalize_position_group("fbref", "FW") == "FWD"


def test_season_batched_equals_unbatched(tmp_path: Path):
    slots = [
        _mk_slot("sofascore", "1", "Cole Palmer", cmid="m1", season="2025-26", shirt=20, pos_g="MID", dob="2002-05-06", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "10", "Cole Palmer", cmid="m1", season="2025-26", shirt=20, pos_g="MID", dob="2002-05-06", dob_field="fotmob.birth_date"),
        _mk_slot("sofascore", "1", "Cole Palmer", cmid="m2", season="2026-27", shirt=10, pos_g="MID", dob="2002-05-06", dob_field="sofascore.date_of_birth"),
        _mk_slot("fotmob", "10", "Cole Palmer", cmid="m2", season="2026-27", shirt=10, pos_g="MID", dob="2002-05-06", dob_field="fotmob.birth_date"),
    ]
    with IdentityStore(db_path=tmp_path / "b.duckdb") as s1, IdentityStore(db_path=tmp_path / "u.duckdb") as s2:
        r1 = run_player_resolution(s1, slots, batch_by_season=True)
        r2 = run_player_resolution(s2, slots, batch_by_season=False)
        assert r1.global_player_clusters == r2.global_player_clusters == 1
        assert r1.accepted_edges == r2.accepted_edges == 1
        assert r1.seasons_processed == 2


def test_fpl_id_map_local_benchmark_disagreement_reporting(tmp_path: Path):
    slots = [
        _mk_slot("whoscored", "100", "Bukayo Saka", shirt=7, pos_g="FWD", dob="2001-09-05", dob_field="whoscored.date_of_birth"),
        _mk_slot("fbref", "abc12345", "Bukayo Saka", shirt=7, pos_g="FWD", birth_year=2001, dob_field="fbref.birth_year"),
    ]
    fpl_csv = tmp_path / "Master.csv"
    with fpl_csv.open("w", encoding="utf-8-sig", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["code", "first_name", "second_name", "whoscored", "fbref"])
        w.writeheader()
        w.writerow({"code": "1", "first_name": "Bukayo", "second_name": "Saka", "whoscored": "100", "fbref": "WRONG_FB"})

    with IdentityStore(db_path=tmp_path / "fpl.duckdb") as store:
        run_player_resolution(store, slots)
        report = evaluate_fpl_id_map_benchmark(store, fpl_csv)
        assert report["published_to_lake"] is False
        assert report["opta_as_canonical_player_refs"] == 0
        assert report["checked_ws_fb_pairs"] == 1
        assert report["exact_agreements"] == 0
        assert report["disagreements_count"] == 1
        assert report["disagreements"][0]["fpl_map_fbref_ids"] == ["WRONG_FB"]
