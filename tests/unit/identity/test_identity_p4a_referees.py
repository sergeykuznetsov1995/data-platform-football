"""Unit tests for P4a referee resolution (`ref_`, #2890)."""

from __future__ import annotations

from identity.referees import (
    MatchRefereeObs,
    RefereeProfileInput,
    TMRefereeAggregateInput,
    run_referee_resolution,
)
from identity.staff_models import referee_global_key, referee_match_scoped_key
from identity.store import IdentityStore, compute_full_store_fingerprint


def test_match_anchored_merge_across_five_sources_and_replay_zero_diff():
    obs = [
        MatchRefereeObs("sofascore", "s1", "mch_1", "101", "Michael Oliver", "ENG", stratum="top_leagues"),
        MatchRefereeObs("fotmob", "f1", "mch_1", "212801", "M. Oliver", "ENG", stratum="top_leagues"),
        MatchRefereeObs("whoscored", "w1", "mch_1", "77", "Michael Oliver", stratum="top_leagues"),
        MatchRefereeObs("espn", "e1", "mch_1", None, "Michael Oliver", stratum="top_leagues"),
        MatchRefereeObs("fbref", "b1", "mch_1", None, "Michael Oliver", stratum="top_leagues"),
    ]
    with IdentityStore(":memory:") as store:
        res1 = run_referee_resolution(store, obs, run_id="r1")
        eids = {
            res1.entity_by_ref[referee_global_key("sofascore", "101")],
            res1.entity_by_ref[referee_global_key("fotmob", "212801")],
            res1.entity_by_ref[referee_global_key("whoscored", "77")],
            res1.entity_by_ref[referee_match_scoped_key("espn", "e1", "Michael Oliver")],
            res1.entity_by_ref[referee_match_scoped_key("fbref", "b1", "Michael Oliver")],
        }
        assert len(eids) == 1
        assert next(iter(eids)).startswith("ref_")
        assert res1.invariants["all_ok"] is True
        assert res1.invariants["decision_coverage"] == 1.0
        assert res1.invariants["evidence_coverage"] == 1.0

        fp1 = compute_full_store_fingerprint(store)
        res2 = run_referee_resolution(store, obs, run_id="r2")
        fp2 = compute_full_store_fingerprint(store)
        assert fp1 == fp2
        assert res2.store_stats.get("created_entities", 0) == 0
        assert res2.review_items_created == 0


def test_homonym_referees_without_shared_match_stay_separate():
    obs = [
        MatchRefereeObs("sofascore", "s1", "mch_1", "10", "Carlos Garcia", "ESP"),
        MatchRefereeObs("fotmob", "f2", "mch_2", "20", "Carlos Garcia", "ESP"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_referee_resolution(store, obs, run_id="hom")
        eid1 = res.entity_by_ref[referee_global_key("sofascore", "10")]
        eid2 = res.entity_by_ref[referee_global_key("fotmob", "20")]
        assert eid1 != eid2
        assert res.homonym_pairs_kept_separate == 1
        reasons = {
            r[0]
            for r in store.con.execute("SELECT reason_code FROM review_item WHERE queue='referee'").fetchall()
        }
        assert "referee_homonym_without_shared_match" in reasons


def test_name_only_referee_without_match_is_candidate_only():
    obs = [
        MatchRefereeObs("sofascore", "s1", "mch_1", "101", "Anthony Taylor", "ENG"),
        MatchRefereeObs("espn", "e2", "mch_2", None, "Anthony Taylor"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_referee_resolution(store, obs, run_id="nomatch")
        eid_g = res.entity_by_ref[referee_global_key("sofascore", "101")]
        eid_s = res.entity_by_ref[referee_match_scoped_key("espn", "e2", "Anthony Taylor")]
        assert eid_g != eid_s
        assert res.name_only_candidates_queued == 1
        reasons = {
            r[0]
            for r in store.con.execute("SELECT reason_code FROM review_item WHERE queue='referee'").fetchall()
        }
        assert "referee_name_only_without_match" in reasons
        assert res.invariants["referee_name_only_cross_match_merges"] == 0


def test_confirmed_dob_conflict_and_match_name_conflict_veto():
    obs = [
        MatchRefereeObs("sofascore", "s1", "mch_1", "1", "John Smith", "ENG", dob="1980-05-10", dob_source_field="sofascore.date_of_birth"),
        MatchRefereeObs("fotmob", "f1", "mch_1", "2", "John Smith", "ENG", dob="1991-08-22", dob_source_field="fotmob.birth_date"),
        MatchRefereeObs("sofascore", "s2", "mch_2", "3", "Anthony Taylor", "ENG"),
        MatchRefereeObs("fotmob", "f2", "mch_2", "4", "Stuart Attwell", "ENG"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_referee_resolution(store, obs, run_id="veto")
        assert res.entity_by_ref[referee_global_key("sofascore", "1")] != res.entity_by_ref[referee_global_key("fotmob", "2")]
        assert res.entity_by_ref[referee_global_key("sofascore", "3")] != res.entity_by_ref[referee_global_key("fotmob", "4")]
        assert res.veto_counts["confirmed_dob_conflict"] >= 1
        assert res.veto_counts["referee_match_name_conflict"] >= 1


def test_tm_referee_aggregate_provisional_off_vs_reep_corroborated_on():
    obs = [
        MatchRefereeObs(
            "fotmob", "f1", "mch_1", "212801", "Michael Oliver", "ENG",
            competition_entity_id="cmp_epl", season_entity_id="sea_2526",
        ),
    ]
    tm_aggs = [
        TMRefereeAggregateInput(
            referee_id=1622, competition_id="GB1", edition_id="2025",
            canonical_competition_id="cmp_epl", canonical_season_key="sea_2526",
            matches_officiated=15, referee_name="Michael Oliver",
        ),
    ]
    with IdentityStore(":memory:") as store:
        # OFF: never auto-merge by name alone!
        res_off = run_referee_resolution(store, obs, tm_aggregates=tm_aggs, use_reep_evidence=False, run_id="off")
        assert res_off.entity_by_ref[referee_global_key("transfermarkt", "1622")] != res_off.entity_by_ref[referee_global_key("fotmob", "212801")]
        assert res_off.tm_standalone_provisional == 1
        assert res_off.tm_linked_via_reep_and_comp_season == 0

    with IdentityStore(":memory:") as store:
        # Seed Reep bridge evidence
        store.con.execute(
            """
            INSERT INTO ref_reep_bridge VALUES
              ('2026-12-18.1', 'ro_oliver', 'transfermarkt', 'schiedsrichter', '1622', 'referee', 'Michael Oliver', NULL, 'ENG', 'sha', CURRENT_TIMESTAMP),
              ('2026-12-18.1', 'ro_oliver', 'fotmob', 'person', '212801', 'referee', 'Michael Oliver', NULL, 'ENG', 'sha', CURRENT_TIMESTAMP)
            """
        )
        from identity.staff_models import load_reep_staff_bridge

        reep_idx = load_reep_staff_bridge(store.con, entity_type="referee", release_id="2026-12-18.1")
        res_on = run_referee_resolution(store, obs, tm_aggregates=tm_aggs, reep=reep_idx, use_reep_evidence=True, run_id="on")
        assert res_on.entity_by_ref[referee_global_key("transfermarkt", "1622")] == res_on.entity_by_ref[referee_global_key("fotmob", "212801")]
        assert res_on.tm_linked_via_reep_and_comp_season == 1


def test_pass1_regression_spanish_maternal_surname_mismatch_goes_to_review():
    obs = [
        MatchRefereeObs("sofascore", "s1", "mch_1", "5001", "Antonio Sanchez Sanchez", "ESP"),
        MatchRefereeObs("espn", "e1", "mch_1", None, "José Antonio Sánchez Villalobos"),
        MatchRefereeObs("fotmob", "f2", "mch_2", "5002", "José María Sánchez Martínez", "ESP"),
        MatchRefereeObs("espn", "e2", "mch_2", None, "José María Sánchez Santos"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_referee_resolution(store, obs, run_id="esp_reg")
        assert res.entity_by_ref[referee_global_key("sofascore", "5001")] != res.entity_by_ref[referee_match_scoped_key("espn", "e1", "José Antonio Sánchez Villalobos")]
        assert res.entity_by_ref[referee_global_key("fotmob", "5002")] != res.entity_by_ref[referee_match_scoped_key("espn", "e2", "José María Sánchez Santos")]
        assert res.veto_counts["referee_match_name_conflict"] >= 2


def test_incremental_referee_persisted_same_source_duplicate_veto():
    """Incremental P4a referee resolution must check persisted refs on touched entities
    and route cross-run same_source_duplicate_id conflicts to review instead of crashing.
    """
    r1_obs = [
        MatchRefereeObs("sofascore", "s1", "mch_1", "100", "Carlos Lopez", "ESP"),
        MatchRefereeObs("fotmob", "f1", "mch_1", "200", "Carlos Lopez", "ESP"),
    ]
    # Run 2: sofascore:100 absent; fotmob:200 co-occurs with a DIFFERENT sofascore:999
    r2_obs = [
        MatchRefereeObs("sofascore", "s2", "mch_2", "999", "Carlos Lopez", "ESP"),
        MatchRefereeObs("fotmob", "f2", "mch_2", "200", "Carlos Lopez", "ESP"),
    ]
    with IdentityStore(":memory:") as store:
        r1 = run_referee_resolution(store, r1_obs, run_id="r1")
        ref_eid = r1.entity_by_ref[referee_global_key("fotmob", "200")]
        assert ref_eid == r1.entity_by_ref[referee_global_key("sofascore", "100")]

        r2 = run_referee_resolution(store, r2_obs, run_id="r2")
        assert r2.veto_counts["same_source_duplicate_id"] >= 1
        assert r2.entity_by_ref[referee_global_key("sofascore", "999")] != ref_eid
        assert store.con.execute(
            "SELECT COUNT(*) FROM source_ref_current WHERE entity_id = ? AND source_system = 'sofascore'",
            [ref_eid],
        ).fetchone()[0] == 1
