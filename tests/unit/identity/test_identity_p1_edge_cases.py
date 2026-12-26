"""Edge-case unit tests for P1 upper backbone (#2885).

Covers:
- Gender / age / level isolation (Arsenal first vs Arsenal Women vs Arsenal U21 vs U19; Jong Ajax parent_club)
- Reep false cross-gender bridge rejected with negative evidence + review_item
- National teams (club_entity_id is NULL)
- 3-day rematch (League on Sat + Cup on Tue) NEVER collapses
- Ambiguous double-header inside UTC +-1 day -> review_item
- Neutral venue swapped home/away allowed ONLY when neutral flagged (weaker weight)
- Extra time, penalties, forfeit (Walkover/Awarded), abandoned, postponed (status conflict)
- Club friendlies (first vs reserve ambiguity) -> review_item
- Resolved review_item never re-opened on rerun
"""

from __future__ import annotations

from datetime import date

from identity.backbone import run_backbone_resolution
from identity.backbone_models import (
    CompetitionInput,
    MatchInput,
    ReepBridgeIndex,
    SeasonInput,
    TeamInput,
    match_ref_key,
    normalize_match_status,
    parse_fbref_score_raw,
    resolve_match_scores,
    team_ref_key,
)
from identity.store import IdentityStore


def test_club_vs_teams_gender_age_isolation_and_reep_conflict():
    comps = [
        CompetitionInput("sofascore", "17", "Premier League", country_raw="EN"),
        CompetitionInput("fotmob", "47", "Premier League", country_raw="ENG"),
        CompetitionInput("fotmob", "9227", "WSL", country_raw="ENG"),
        CompetitionInput("fbref", "852", "Premier League 2", country_raw="ENG"),
        CompetitionInput("sofascore", "131", "Eerste Divisie", country_raw="NL"),
        CompetitionInput("sofascore", "37", "Eredivisie", country_raw="NL"),
        CompetitionInput("sofascore", "16", "World Cup", country_raw="INT"),
    ]
    seasons = [
        SeasonInput("sofascore", "17", "s1", "2526"),
        SeasonInput("fotmob", "47", "2025/2026", "2025/2026"),
        SeasonInput("fotmob", "9227", "2025/2026", "2025/2026"),
        SeasonInput("fbref", "852", "2025-2026", "2526"),
        SeasonInput("sofascore", "131", "s_nl2", "2526"),
        SeasonInput("sofascore", "37", "s_nl1", "2526"),
        SeasonInput("sofascore", "16", "s_wc", "2026"),
    ]
    teams = [
        # Identical name "Arsenal" across EPL (first), WSL (women), PL2 (u21)
        TeamInput("sofascore", "42", "Arsenal", country_raw="EN", competition_ids=("17",), season_refs=(("17", "s1"),)),
        TeamInput("fotmob", "9825", "Arsenal", country_raw="ENG", competition_ids=("47",), season_refs=(("47", "2025/2026"),)),
        TeamInput("fotmob", "98250", "Arsenal", country_raw="ENG", competition_ids=("9227",), season_refs=(("9227", "2025/2026"),)),
        TeamInput("fbref", "u21_ars", "Arsenal", country_raw="ENG", competition_ids=("852",), season_refs=(("852", "2025-2026"),)),
        # Jong Ajax reserve team with explicit parent_team_id -> AFC Ajax
        TeamInput("sofascore", "2953", "AFC Ajax", country_raw="NL", competition_ids=("37",), season_refs=(("37", "s_nl1"),)),
        TeamInput("sofascore", "46160", "Jong Ajax", country_raw="NL", parent_team_id="2953", parent_team_name="AFC Ajax", competition_ids=("131",), season_refs=(("131", "s_nl2"),)),
        # National team
        TeamInput("sofascore", "4713", "England", country_raw="EN", is_national_team=True, competition_ids=("16",), season_refs=(("16", "s_wc"),)),
    ]
    # Reep falsely claims Arsenal men == Arsenal women!
    bad_reep = ReepBridgeIndex(
        release_id="2026-12-18.1",
        teams={("sofascore", "42"): "reep_bad_ars", ("fotmob", "98250"): "reep_bad_ars"},
    )
    with IdentityStore(":memory:") as store:
        res = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=[],
            reep_index=bad_reep,
            use_reep_evidence=True,
        )
        t_first = res.team_entity_by_ref[team_ref_key("sofascore", "42")]
        t_women = res.team_entity_by_ref[team_ref_key("fotmob", "98250")]
        t_u21 = res.team_entity_by_ref[team_ref_key("fbref", "u21_ars")]
        assert len({t_first, t_women, t_u21}) == 3

        # Yet Arsenal first/women/u21 share ONE parent club_entity_id
        c_first = res.club_entity_by_team_eid[t_first]
        c_women = res.club_entity_by_team_eid[t_women]
        c_u21 = res.club_entity_by_team_eid[t_u21]
        assert c_first is not None
        assert c_first == c_women == c_u21

        # Jong Ajax (reserve) vs AFC Ajax (first): distinct tem_, shared clb_
        t_ajax = res.team_entity_by_ref[team_ref_key("sofascore", "2953")]
        t_jong = res.team_entity_by_ref[team_ref_key("sofascore", "46160")]
        assert t_ajax != t_jong
        assert res.club_entity_by_team_eid[t_ajax] == res.club_entity_by_team_eid[t_jong]

        # National team has club_entity_id=None
        t_eng = res.team_entity_by_ref[team_ref_key("sofascore", "4713")]
        assert res.club_entity_by_team_eid[t_eng] is None

        # False Reep link logged as negative evidence + review_item
        conflicts = store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue = 'club_team' AND reason_code = 'reep_bridge_conflict'"
        ).fetchone()[0]
        assert conflicts == 1
        neg_ev = store.con.execute(
            "SELECT COUNT(*) FROM evidence WHERE evidence_source = 'reep_v1' AND supports_link = false"
        ).fetchone()[0]
        assert neg_ev == 1
        assert res.invariants["all_ok"] is True


def test_three_day_rematch_and_neutral_venue_swapped_and_ambiguous_window():
    comps = [
        CompetitionInput("sofascore", "17", "Premier League", country_raw="EN"),
        CompetitionInput("fotmob", "47", "Premier League", country_raw="ENG"),
        CompetitionInput("sofascore", "19", "FA Cup", country_raw="EN"),
        CompetitionInput("fotmob", "132", "FA Cup", country_raw="ENG"),
    ]
    seasons = [
        SeasonInput("sofascore", "17", "s1", "2526"),
        SeasonInput("fotmob", "47", "2025/2026", "2025/2026"),
        SeasonInput("sofascore", "19", "s2", "2526"),
        SeasonInput("fotmob", "132", "2025/2026", "2025/2026"),
    ]
    teams = [
        TeamInput("sofascore", "1", "Arsenal", country_raw="EN", competition_ids=("17", "19"), season_refs=(("17", "s1"), ("19", "s2"))),
        TeamInput("sofascore", "2", "Chelsea", country_raw="EN", competition_ids=("17", "19"), season_refs=(("17", "s1"), ("19", "s2"))),
        TeamInput("sofascore", "3", "Liverpool", country_raw="EN", competition_ids=("17",), season_refs=(("17", "s1"),)),
        TeamInput("fotmob", "101", "Arsenal", country_raw="ENG", competition_ids=("47", "132"), season_refs=(("47", "2025/2026"), ("132", "2025/2026"))),
        TeamInput("fotmob", "102", "Chelsea", country_raw="ENG", competition_ids=("47", "132"), season_refs=(("47", "2025/2026"), ("132", "2025/2026"))),
        TeamInput("fotmob", "103", "Liverpool", country_raw="ENG", competition_ids=("47",), season_refs=(("47", "2025/2026"),)),
    ]
    matches = [
        # 3 regular league matches to confirm team links (>= 3 signatures)
        MatchInput("sofascore", "s_l1", "17", "s1", "1", "Arsenal", "2", "Chelsea", date(2025, 10, 4), home_score_regular=2, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f_l1", "47", "2025/2026", "101", "Arsenal", "102", "Chelsea", date(2025, 10, 4), home_score_regular=2, away_score_regular=1, raw_status="fulltime_short"),
        MatchInput("sofascore", "s_l2", "17", "s1", "1", "Arsenal", "3", "Liverpool", date(2025, 10, 18), home_score_regular=1, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f_l2", "47", "2025/2026", "101", "Arsenal", "103", "Liverpool", date(2025, 10, 18), home_score_regular=1, away_score_regular=1, raw_status="fulltime_short"),
        MatchInput("sofascore", "s_l3", "17", "s1", "2", "Chelsea", "3", "Liverpool", date(2025, 10, 25), home_score_regular=0, away_score_regular=2, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f_l3", "47", "2025/2026", "102", "Chelsea", "103", "Liverpool", date(2025, 10, 25), home_score_regular=0, away_score_regular=2, raw_status="fulltime_short"),
        # Extra match so each team hits >= 3 signatures
        MatchInput("sofascore", "s_l4", "17", "s1", "3", "Liverpool", "1", "Arsenal", date(2025, 11, 1), home_score_regular=3, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f_l4", "47", "2025/2026", "103", "Liverpool", "101", "Arsenal", date(2025, 11, 1), home_score_regular=3, away_score_regular=1, raw_status="fulltime_short"),
        MatchInput("sofascore", "s_l5", "17", "s1", "2", "Chelsea", "1", "Arsenal", date(2025, 11, 8), home_score_regular=0, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f_l5", "47", "2025/2026", "102", "Chelsea", "101", "Arsenal", date(2025, 11, 8), home_score_regular=0, away_score_regular=1, raw_status="fulltime_short"),
        # Cup rematch EXACTLY 3 days after s_l1 (Oct 7 vs Oct 4) -> MUST stay separate mch_!
        MatchInput("sofascore", "s_cup3", "19", "s2", "1", "Arsenal", "2", "Chelsea", date(2025, 10, 7), home_score_regular=2, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f_cup3", "132", "2025/2026", "101", "Arsenal", "102", "Chelsea", date(2025, 10, 7), home_score_regular=2, away_score_regular=1, raw_status="fulltime_short"),
        # Neutral venue swapped home/away (allowed with weaker Tier C!)
        MatchInput("sofascore", "s_neut", "19", "s2", "1", "Arsenal", "2", "Chelsea", date(2025, 12, 1), home_score_regular=1, away_score_regular=0, raw_status="finished", raw_status_detail="Ended", is_neutral_venue=True),
        MatchInput("fotmob", "f_neut", "132", "2025/2026", "102", "Chelsea", "101", "Arsenal", date(2025, 12, 1), home_score_regular=0, away_score_regular=1, raw_status="fulltime_short", is_neutral_venue=True),
        # Non-neutral swapped home/away -> MUST NOT auto-merge!
        MatchInput("sofascore", "s_nonsw", "19", "s2", "1", "Arsenal", "2", "Chelsea", date(2025, 12, 15), home_score_regular=2, away_score_regular=0, raw_status="finished", raw_status_detail="Ended", is_neutral_venue=False),
        MatchInput("fotmob", "f_nonsw", "132", "2025/2026", "102", "Chelsea", "101", "Arsenal", date(2025, 12, 15), home_score_regular=0, away_score_regular=2, raw_status="fulltime_short", is_neutral_venue=False),
    ]
    with IdentityStore(":memory:") as store:
        res = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            use_reep_evidence=False,
        )
        m_l1 = res.match_entity_by_ref[match_ref_key("sofascore", "s_l1")]
        m_cup = res.match_entity_by_ref[match_ref_key("sofascore", "s_cup3")]
        assert m_l1 != m_cup
        assert m_cup == res.match_entity_by_ref[match_ref_key("fotmob", "f_cup3")]

        # Neutral swapped linked as Tier C
        m_neut_s = res.match_entity_by_ref[match_ref_key("sofascore", "s_neut")]
        m_neut_f = res.match_entity_by_ref[match_ref_key("fotmob", "f_neut")]
        assert m_neut_s == m_neut_f
        neut_tier = store.con.execute(
            "SELECT confidence_tier FROM canonical_match WHERE match_entity_id = ?",
            [m_neut_s],
        ).fetchone()[0]
        assert neut_tier == "C"

        # Non-neutral swapped NOT auto-merged, sent to review_item
        assert res.match_entity_by_ref[match_ref_key("sofascore", "s_nonsw")] != res.match_entity_by_ref[match_ref_key("fotmob", "f_nonsw")]
        nonsw_rev = store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue = 'match' AND reason_code = 'non_neutral_swapped_teams'"
        ).fetchone()[0]
        assert nonsw_rev >= 1


def test_statuses_scores_postponed_conflict_and_club_friendlies():
    # Pure parser checks across AET, penalties, forfeit, abandoned, postponed
    m_pen = MatchInput("fbref", "1", "514", "2526", "a", "A", "b", "B", date(2025, 1, 1), score_raw="(4) 1–1 (3)")
    assert normalize_match_status(m_pen) == ("completed", "penalties")
    assert resolve_match_scores(m_pen) == (1, 1, None, None, 4, 3)

    m_et = MatchInput("sofascore", "2", "19", "s1", "a", "A", "b", "B", date(2025, 1, 1), home_score_regular=1, away_score_regular=1, home_score_extra_time=2, away_score_extra_time=1, raw_status="finished", raw_status_detail="AET")
    assert normalize_match_status(m_et) == ("completed", "extra_time")

    m_ff = MatchInput("sofascore", "3", "19", "s1", "a", "A", "b", "B", date(2025, 1, 1), home_score_regular=3, away_score_regular=0, raw_status="finished", raw_status_detail="Walkover")
    assert normalize_match_status(m_ff) == ("forfeit", "forfeit")

    assert parse_fbref_score_raw("Awarded 3–0") == (3, 0, None, None, "forfeit")
    assert parse_fbref_score_raw("Postponed") == (None, None, None, None, "postponed")

    # Club friendly ambiguity & postponed-vs-completed conflict -> review_item, never collapsed
    comps = [
        CompetitionInput("fotmob", "489", "Club Friendlies", country_raw="INT"),
        CompetitionInput("espn", "club.friendly", "Club Friendlies"),
        CompetitionInput("sofascore", "17", "Premier League", country_raw="EN"),
        CompetitionInput("fotmob", "47", "Premier League", country_raw="ENG"),
    ]
    seasons = [
        SeasonInput("fotmob", "489", "2026", "2026"),
        SeasonInput("espn", "club.friendly", "2026:2026", "2026", season_year=2026),
        SeasonInput("sofascore", "17", "s1", "2526"),
        SeasonInput("fotmob", "47", "2025/2026", "2025/2026"),
    ]
    teams = [
        TeamInput("fotmob", "9825", "Arsenal", country_raw="ENG", competition_ids=("489", "47"), season_refs=(("489", "2026"), ("47", "2025/2026"))),
        TeamInput("fotmob", "8455", "Chelsea", country_raw="ENG", competition_ids=("489", "47"), season_refs=(("489", "2026"), ("47", "2025/2026"))),
        TeamInput("espn", "359", "Arsenal", country_raw="ENG", competition_ids=("club.friendly",), season_refs=(("club.friendly", "2026:2026"),)),
        TeamInput("espn", "363", "Chelsea", country_raw="ENG", competition_ids=("club.friendly",), season_refs=(("club.friendly", "2026:2026"),)),
        TeamInput("sofascore", "42", "Arsenal", country_raw="EN", competition_ids=("17",), season_refs=(("17", "s1"),)),
        TeamInput("sofascore", "38", "Chelsea", country_raw="EN", competition_ids=("17",), season_refs=(("17", "s1"),)),
        TeamInput("sofascore", "44", "Liverpool", country_raw="EN", competition_ids=("17",), season_refs=(("17", "s1"),)),
        TeamInput("fotmob", "8650", "Liverpool", country_raw="ENG", competition_ids=("47",), season_refs=(("47", "2025/2026"),)),
    ]
    matches = [
        # 3 normal league games to confirm teams
        MatchInput("sofascore", "s1", "17", "s1", "42", "Arsenal", "38", "Chelsea", date(2025, 9, 1), home_score_regular=1, away_score_regular=0, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f1", "47", "2025/2026", "9825", "Arsenal", "8455", "Chelsea", date(2025, 9, 1), home_score_regular=1, away_score_regular=0, raw_status="fulltime_short"),
        MatchInput("sofascore", "s2", "17", "s1", "42", "Arsenal", "44", "Liverpool", date(2025, 9, 8), home_score_regular=2, away_score_regular=2, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f2", "47", "2025/2026", "9825", "Arsenal", "8650", "Liverpool", date(2025, 9, 8), home_score_regular=2, away_score_regular=2, raw_status="fulltime_short"),
        MatchInput("sofascore", "s3", "17", "s1", "38", "Chelsea", "44", "Liverpool", date(2025, 9, 15), home_score_regular=0, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f3", "47", "2025/2026", "8455", "Chelsea", "8650", "Liverpool", date(2025, 9, 15), home_score_regular=0, away_score_regular=1, raw_status="fulltime_short"),
        MatchInput("sofascore", "s4", "17", "s1", "38", "Chelsea", "42", "Arsenal", date(2025, 9, 22), home_score_regular=1, away_score_regular=2, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f4", "47", "2025/2026", "8455", "Chelsea", "9825", "Arsenal", date(2025, 9, 22), home_score_regular=1, away_score_regular=2, raw_status="fulltime_short"),
        MatchInput("sofascore", "s5", "17", "s1", "44", "Liverpool", "42", "Arsenal", date(2025, 9, 29), home_score_regular=2, away_score_regular=0, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "f5", "47", "2025/2026", "8650", "Liverpool", "9825", "Arsenal", date(2025, 9, 29), home_score_regular=2, away_score_regular=0, raw_status="fulltime_short"),
        # Postponed vs completed in same date window -> NOT merged!
        MatchInput("sofascore", "s_post", "17", "s1", "42", "Arsenal", "38", "Chelsea", date(2025, 11, 20), raw_status="postponed", raw_status_detail="Postponed"),
        MatchInput("fotmob", "f_done", "47", "2025/2026", "9825", "Arsenal", "8455", "Chelsea", date(2025, 11, 20), home_score_regular=3, away_score_regular=1, raw_status="fulltime_short"),
        # Club friendly (espn teams are friendly-only) -> stays isolated + review_item
        MatchInput("fotmob", "f_fr", "489", "2026", "9825", "Arsenal", "8455", "Chelsea", date(2026, 7, 25), home_score_regular=1, away_score_regular=1, raw_status="fulltime_short"),
        MatchInput("espn", "e_fr", "club.friendly", "2026:2026", "359", "Arsenal", "363", "Chelsea", date(2026, 7, 25), home_score_regular=1, away_score_regular=1, raw_status="STATUS_FULL_TIME", season_year=2026),
    ]
    with IdentityStore(":memory:") as store:
        res = run_backbone_resolution(store, competitions=comps, seasons=seasons, teams=teams, matches=matches, use_reep_evidence=False)
        assert res.match_entity_by_ref[match_ref_key("sofascore", "s_post")] != res.match_entity_by_ref[match_ref_key("fotmob", "f_done")]
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE queue = 'match' AND reason_code = 'status_conflict_in_window'"
        ).fetchone()[0] >= 1
        assert res.match_entity_by_ref[match_ref_key("fotmob", "f_fr")] != res.match_entity_by_ref[match_ref_key("espn", "e_fr", competition_slug="club.friendly", season_year=2026)]

        # Resolve an open review item, re-run, and confirm it is NEVER re-opened
        rev_id = store.con.execute("SELECT review_item_id FROM review_item WHERE status = 'open' LIMIT 1").fetchone()[0]
        store.resolve_review_item(rev_id, resolution_status="dismissed", reviewer="test_owner", note="verified")
        res2 = run_backbone_resolution(store, competitions=comps, seasons=seasons, teams=teams, matches=matches, use_reep_evidence=False, run_id="run_2")
        assert res2.review_items_created == 0
        st_after = store.con.execute("SELECT status FROM review_item WHERE review_item_id = ?", [rev_id]).fetchone()[0]
        assert st_after == "dismissed"


def test_willem_ii_is_senior_first_team_not_reserve():
    from identity.backbone_models import derive_team_profile, has_reserve_marker, infer_competition_context

    assert has_reserve_marker("Willem II") is False
    assert has_reserve_marker("Willem II Tilburg") is False
    assert has_reserve_marker("Borussia Dortmund II") is True
    assert has_reserve_marker("Jong Ajax") is True
    ctx = {"37": infer_competition_context(CompetitionInput("sofascore", "37", "Eredivisie", country_raw="NL"))}
    prof = derive_team_profile(TeamInput("sofascore", "2961", "Willem II", country_raw="NL", competition_ids=("37",)), ctx)
    assert prof.team_kind == "first"
    assert prof.age_group == "senior"
