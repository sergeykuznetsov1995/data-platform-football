"""Unit tests for P4a manager resolution (`mgr_`), TM coach stints, and strict DOB player-manager links (#2890)."""

from __future__ import annotations

import pytest

from identity.ids import SourceRefKey
from identity.managers import (
    MatchManagerObs,
    PlayerCandidateForRoleLink,
    SourcePlayerManagerHint,
    TMCoachStintInput,
    run_manager_resolution,
)
from identity.staff_models import (
    StaffNamespaceError,
    check_tm_role_namespace_guard,
    manager_global_key,
    manager_match_scoped_key,
)
from identity.store import IdentityStore, compute_full_store_fingerprint


def test_tm_coach_player_namespace_guard_blocks_numeric_conflation():
    with pytest.raises(StaffNamespaceError):
        check_tm_role_namespace_guard(
            SourceRefKey("transfermarkt", "coach_id", "global", "8778"),
            SourceRefKey("transfermarkt", "player_id", "global", "8778"),
        )


def test_playing_manager_links_only_with_confirmed_non_jan1_dob():
    obs = [
        MatchManagerObs("sofascore", "s1", "mch_1", "tem_1", "clb_1", "home", False, "501", "Vincent Kompany", "BEL", match_date_utc="2025-09-14"),
        MatchManagerObs("sofascore", "s2", "mch_2", "tem_2", "clb_2", "home", False, "502", "Jack Wilshere", "ENG", match_date_utc="2025-09-15"),
        MatchManagerObs("sofascore", "s3", "mch_3", "tem_3", "clb_3", "home", False, "503", "Jun-Mook Choi", "KOR", match_date_utc="2025-09-16"),
        MatchManagerObs("sofascore", "s4", "mch_4", "tem_4", "clb_4", "home", False, "504", "Alex Smith", "ENG", match_date_utc="2025-09-17"),
        MatchManagerObs("sofascore", "s5", "mch_5", "tem_5", "clb_5", "home", False, "505", "Roque Santa Cruz", "PAR", match_date_utc="2025-09-18"),
    ]
    hints = [
        # Confirmed valid DOB -> MUST link
        SourcePlayerManagerHint("sofascore", "6019", "501", "Vincent Kompany", "1986-04-10", "sofascore.date_of_birth"),
        # Placeholder Jan-1 DOB -> MUST NOT auto-link!
        SourcePlayerManagerHint("sofascore", "38094", "502", "Jack Wilshere", "1992-01-01", "sofascore.date_of_birth"),
        # Live FotMob sentinel 0001-01-01 -> MUST NOT auto-link!
        SourcePlayerManagerHint("sofascore", "999", "503", "Jun-Mook Choi", "0001-01-01", "fotmob.birth_date"),
        # FBref birth_year only -> MUST NOT auto-link!
        SourcePlayerManagerHint("sofascore", "888", "504", "Alex Smith", "1988-06-15", "fbref.birth_year"),
        # Confirmed DOB CONFLICT -> MUST veto!
        SourcePlayerManagerHint("sofascore", "777", "505", "Roque Santa Cruz", "1981-08-16", "sofascore.date_of_birth"),
    ]
    players = [
        PlayerCandidateForRoleLink("plr_01000000000000000000000001", SourceRefKey("sofascore", "player_id", "global", "6019"), "Vincent Kompany", "1986-04-10", "sofascore.date_of_birth", source_player_ids_by_src=(("sofascore", "6019"),)),
        PlayerCandidateForRoleLink("plr_01000000000000000000000002", SourceRefKey("sofascore", "player_id", "global", "38094"), "Jack Wilshere", "1992-01-01", "sofascore.date_of_birth", source_player_ids_by_src=(("sofascore", "38094"),)),
        PlayerCandidateForRoleLink("plr_01000000000000000000000003", SourceRefKey("sofascore", "player_id", "global", "999"), "Jun-Mook Choi", "0001-01-01", "fotmob.birth_date", source_player_ids_by_src=(("sofascore", "999"),)),
        PlayerCandidateForRoleLink("plr_01000000000000000000000004", SourceRefKey("sofascore", "player_id", "global", "888"), "Alex Smith", "1988-06-15", "sofascore.date_of_birth", source_player_ids_by_src=(("sofascore", "888"),)),
        PlayerCandidateForRoleLink("plr_01000000000000000000000005", SourceRefKey("sofascore", "player_id", "global", "777"), "Roque Santa Cruz", "1990-02-02", "sofascore.date_of_birth", source_player_ids_by_src=(("sofascore", "777"),)),
    ]
    with IdentityStore(":memory:") as store:
        res1 = run_manager_resolution(store, obs, player_candidates=players, source_role_hints=hints, run_id="m1")
        assert res1.player_manager_links_accepted == 1
        assert res1.accepted_role_links[0]["player_entity_id"] == "plr_01000000000000000000000001"
        assert res1.accepted_role_links[0]["confirmed_dob"] == "1986-04-10"
        assert res1.player_manager_missing_dob_queued == 3
        assert res1.player_manager_dob_conflict_vetoed == 1
        assert res1.invariants["unconfirmed_dob_player_manager_links"] == 0
        assert res1.invariants["all_ok"] is True

        # Exact 0-diff replay across ALL 14 tables
        fp1 = compute_full_store_fingerprint(store)
        res2 = run_manager_resolution(store, obs, player_candidates=players, source_role_hints=hints, run_id="m2")
        fp2 = compute_full_store_fingerprint(store)
        assert fp1 == fp2
        assert res2.player_manager_links_accepted == 0
        assert res2.player_manager_links_already_persisted == 1


def test_interim_manager_and_gender_isolation_and_surname_only_fbref():
    obs = [
        # Permanent manager matched across SS, FM, WS, and FBref surname-only
        MatchManagerObs("sofascore", "s1", "mch_1", "tem_m", "clb_1", "home", False, "10", "Julen Lopetegui", "ESP", gender="male", age_group="senior", match_date_utc="2025-09-01"),
        MatchManagerObs("fotmob", "f1", "mch_1", "tem_m", "clb_1", "home", False, "20", "Julen Lopetegui", "ESP", gender="male", age_group="senior", match_date_utc="2025-09-01"),
        MatchManagerObs("fbref", "b1", "mch_1", "tem_m", "clb_1", "home", False, None, "Lopetegui", gender="male", age_group="senior", match_date_utc="2025-09-01"),
        # Interim caretaker on same team next week -> separate mgr_ entity!
        MatchManagerObs("sofascore", "s2", "mch_2", "tem_m", "clb_1", "home", False, "11", "Gary O'Neil", "ENG", gender="male", age_group="senior", match_date_utc="2025-09-12"),
        # Matchday disagreement (possible interim / assistant on touchline) -> queued, NOT merged!
        MatchManagerObs("fotmob", "f2", "mch_2", "tem_m", "clb_1", "home", False, "21", "Matt Hobbs", "ENG", gender="male", age_group="senior", match_date_utc="2025-09-12"),
        # Women's team of same club MUST NOT receive male senior TM coach stint!
        MatchManagerObs("sofascore", "s3", "mch_3", "tem_w", "clb_1", "home", False, "99", "Julen Lopetegui", "ESP", gender="female", age_group="senior", match_date_utc="2025-09-01"),
    ]
    stints = [
        TMCoachStintInput("st_perm", 5001, 100, "clb_1", ("tem_m",), "Julen Lopetegui", role="Manager", appointed_date="2025-07-01", left_date="2025-09-05"),
        TMCoachStintInput("st_int", 5002, 100, "clb_1", ("tem_m",), "Gary O'Neil", role="Caretaker Manager", appointed_date="2025-09-06", left_date="2025-09-20"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_manager_resolution(store, obs, tm_stints=stints, run_id="interim")
        perm_eid = res.entity_by_ref[manager_global_key("sofascore", "10")]
        assert res.entity_by_ref[manager_global_key("fotmob", "20")] == perm_eid
        assert res.entity_by_ref[manager_match_scoped_key("fbref", "b1", "home", "Lopetegui")] == perm_eid
        assert res.entity_by_ref[manager_global_key("transfermarkt", "5001")] == perm_eid

        int_eid = res.entity_by_ref[manager_global_key("sofascore", "11")]
        assert int_eid != perm_eid
        assert res.entity_by_ref[manager_global_key("transfermarkt", "5002")] == int_eid
        assert res.tm_interim_linked == 1
        assert res.entity_by_ref[manager_global_key("fotmob", "21")] != int_eid
        # Women's team manager stays isolated from male TM stint
        assert res.entity_by_ref[manager_global_key("sofascore", "99")] != perm_eid
        reasons = {
            r[0]
            for r in store.con.execute("SELECT reason_code FROM review_item WHERE queue='manager'").fetchall()
        }
        assert "manager_match_name_conflict_possible_interim" in reasons


def test_brother_first_name_conflict_and_home_away_cannot_link():
    obs = [
        MatchManagerObs("sofascore", "s1", "mch_1", "tem_1", "clb_1", "home", False, "1", "Simone Inzaghi", "ITA", match_date_utc="2025-09-01"),
        MatchManagerObs("fotmob", "f1", "mch_1", "tem_1", "clb_1", "home", False, "2", "Filippo Inzaghi", "ITA", match_date_utc="2025-09-01"),
        MatchManagerObs("sofascore", "s1", "mch_1", "tem_2", "clb_2", "away", False, "3", "Antonio Conte", "ITA", match_date_utc="2025-09-01"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_manager_resolution(store, obs, run_id="bro")
        assert res.entity_by_ref[manager_global_key("sofascore", "1")] != res.entity_by_ref[manager_global_key("fotmob", "2")]
        assert res.entity_by_ref[manager_global_key("sofascore", "1")] != res.entity_by_ref[manager_global_key("sofascore", "3")]
        assert res.invariants["all_ok"] is True
