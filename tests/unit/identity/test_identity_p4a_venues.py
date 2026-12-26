"""Unit tests for P4a venue resolution (`ven_`, #2890)."""

from __future__ import annotations

from identity.staff_models import venue_global_key, venue_match_scoped_key
from identity.store import IdentityStore, compute_full_store_fingerprint
from identity.venues import MatchVenueObs, run_venue_resolution


def test_renamed_stadium_merges_via_shared_matches_and_replays_zero_diff():
    obs = [
        MatchVenueObs("sofascore", "s1", "mch_1", "tem_vfb", False, "100", "MHPArena", city_name="Stuttgart", country_code="GER", latitude=48.7922, longitude=9.2321),
        MatchVenueObs("espn", "e1", "mch_1", "tem_vfb", False, "9100", "Mercedes-Benz Arena"),
        MatchVenueObs("fotmob", "f1", "mch_1", "tem_vfb", False, None, "Mercedes-Benz Arena", city_name="Stuttgart", country_code="GER", latitude=48.7922, longitude=9.2321),
        MatchVenueObs("sofascore", "s2", "mch_2", "tem_vfb", False, "100", "MHPArena", city_name="Stuttgart", country_code="GER", latitude=48.7922, longitude=9.2321),
        MatchVenueObs("espn", "e2", "mch_2", "tem_vfb", False, "9100", "Mercedes-Benz Arena"),
        MatchVenueObs("fotmob", "f2", "mch_2", "tem_vfb", False, None, "Mercedes-Benz Arena", city_name="Stuttgart", country_code="GER", latitude=48.7922, longitude=9.2321),
        MatchVenueObs("sofascore", "s3", "mch_3", "tem_vfb", False, "100", "MHPArena", city_name="Stuttgart", country_code="GER", latitude=48.7922, longitude=9.2321),
        MatchVenueObs("espn", "e3", "mch_3", "tem_vfb", False, "9100", "Mercedes-Benz Arena"),
        MatchVenueObs("fotmob", "f3", "mch_3", "tem_vfb", False, None, "Mercedes-Benz Arena", city_name="Stuttgart", country_code="GER", latitude=48.7922, longitude=9.2321),
    ]
    with IdentityStore(":memory:") as store:
        res1 = run_venue_resolution(store, obs, run_id="v1")
        eids = {
            res1.entity_by_ref[venue_global_key("sofascore", "100")],
            res1.entity_by_ref[venue_global_key("espn", "9100")],
            res1.entity_by_ref[venue_match_scoped_key("fotmob", "f1", "Mercedes-Benz Arena")],
            res1.entity_by_ref[venue_match_scoped_key("fotmob", "f2", "Mercedes-Benz Arena")],
        }
        assert len(eids) == 1
        assert next(iter(eids)).startswith("ven_")
        assert res1.invariants["all_ok"] is True

        fp1 = compute_full_store_fingerprint(store)
        res2 = run_venue_resolution(store, obs, run_id="v2")
        fp2 = compute_full_store_fingerprint(store)
        assert fp1 == fp2
        assert res2.store_stats.get("created_entities", 0) == 0


def test_homonym_venue_names_in_different_cities_stay_separate():
    obs = [
        MatchVenueObs("sofascore", "s1", "mch_1", "tem_1", False, "201", "Estadio Municipal", city_name="Butarque", country_code="ESP", latitude=40.3406, longitude=-3.7607),
        MatchVenueObs("sofascore", "s2", "mch_2", "tem_2", False, "202", "Estadio Municipal", city_name="Braga", country_code="POR", latitude=41.5622, longitude=-8.4310),
        MatchVenueObs("espn", "e1", "mch_3", "tem_3", False, "901", "Red Bull Arena", city_name="Leipzig", country_code="GER", latitude=51.3458, longitude=12.3483),
        MatchVenueObs("espn", "e2", "mch_4", "tem_4", False, "902", "Red Bull Arena", city_name="Harrison", country_code="USA", latitude=40.7368, longitude=-74.1502),
    ]
    with IdentityStore(":memory:") as store:
        res = run_venue_resolution(store, obs, run_id="hom")
        assert res.entity_by_ref[venue_global_key("sofascore", "201")] != res.entity_by_ref[venue_global_key("sofascore", "202")]
        assert res.entity_by_ref[venue_global_key("espn", "901")] != res.entity_by_ref[venue_global_key("espn", "902")]
        assert res.homonym_venues_kept_separate >= 2


def test_neutral_venue_does_not_conflate_with_home_stadium():
    obs = [
        # Regular home matches at Anfield
        MatchVenueObs("sofascore", "s1", "mch_1", "tem_liv", False, "1", "Anfield", city_name="Liverpool", country_code="ENG", latitude=53.4308, longitude=-2.9608),
        MatchVenueObs("sofascore", "s2", "mch_2", "tem_liv", False, "1", "Anfield", city_name="Liverpool", country_code="ENG", latitude=53.4308, longitude=-2.9608),
        MatchVenueObs("sofascore", "s3", "mch_3", "tem_liv", False, "1", "Anfield", city_name="Liverpool", country_code="ENG", latitude=53.4308, longitude=-2.9608),
        # Cup final at neutral Wembley observed by SS & ESPN
        MatchVenueObs("sofascore", "s4", "mch_4", "tem_liv", True, "2", "Wembley Stadium", city_name="London", country_code="ENG", latitude=51.5560, longitude=-0.2795),
        MatchVenueObs("espn", "e4", "mch_4", "tem_liv", True, "92", "Wembley Stadium"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_venue_resolution(store, obs, run_id="neut")
        anfield = res.entity_by_ref[venue_global_key("sofascore", "1")]
        wembley_ss = res.entity_by_ref[venue_global_key("sofascore", "2")]
        wembley_es = res.entity_by_ref[venue_global_key("espn", "92")]
        assert wembley_ss == wembley_es
        assert wembley_ss != anfield
        assert res.neutral_venue_matches == 1


def test_temporary_relocation_guard_and_geo_hard_veto():
    obs = [
        # Club A usually plays at Stadium X (3 home matches)
        MatchVenueObs("sofascore", "a1", "mch_a1", "tem_a", False, "10", "Stadium X", city_name="Alpha", country_code="ENG", latitude=51.5000, longitude=-0.1000),
        MatchVenueObs("sofascore", "a2", "mch_a2", "tem_a", False, "10", "Stadium X", city_name="Alpha", country_code="ENG", latitude=51.5000, longitude=-0.1000),
        MatchVenueObs("sofascore", "a3", "mch_a3", "tem_a", False, "10", "Stadium X", city_name="Alpha", country_code="ENG", latitude=51.5000, longitude=-0.1000),
        # Club B usually plays at Stadium Y (3 home matches)
        MatchVenueObs("espn", "b1", "mch_b1", "tem_b", False, "20", "Stadium Y", city_name="Beta", country_code="ENG", latitude=51.6000, longitude=-0.2000),
        MatchVenueObs("espn", "b2", "mch_b2", "tem_b", False, "20", "Stadium Y", city_name="Beta", country_code="ENG", latitude=51.6000, longitude=-0.2000),
        MatchVenueObs("espn", "b3", "mch_b3", "tem_b", False, "20", "Stadium Y", city_name="Beta", country_code="ENG", latitude=51.6000, longitude=-0.2000),
        # Club A plays 1 match recorded with wrong GPS > 5km across sources -> hard geo veto!
        MatchVenueObs("sofascore", "g1", "mch_g1", "tem_c", False, "30", "City Arena", city_name="Madrid", country_code="ESP", latitude=40.4168, longitude=-3.7038),
        MatchVenueObs("espn", "g2", "mch_g1", "tem_c", False, "40", "City Arena", city_name="Madrid", country_code="ESP", latitude=41.3874, longitude=2.1686),
    ]
    with IdentityStore(":memory:") as store:
        res = run_venue_resolution(store, obs, run_id="reloc")
        assert res.entity_by_ref[venue_global_key("sofascore", "10")] != res.entity_by_ref[venue_global_key("espn", "20")]
        assert res.entity_by_ref[venue_global_key("sofascore", "30")] != res.entity_by_ref[venue_global_key("espn", "40")]
        assert res.veto_counts["venue_geo_conflict"] >= 1


def test_pass1_regression_same_city_distinct_stadiums_and_two_match_low_sim_guard():
    obs = [
        # Utrecht main vs Jong Utrecht reserve ground (2.13 km apart, low name similarity)
        MatchVenueObs("sofascore", "u1", "mch_u1", "tem_ju", False, "501", "Sportcomplex Zoudenbalch", city_name="Utrecht", country_code="NED", latitude=52.0785, longitude=5.1155),
        MatchVenueObs("fotmob", "u1", "mch_u1", "tem_ju", False, None, "Stadion Galgenwaard", city_name="Utrecht", country_code="NED", latitude=52.0783, longitude=5.1458),
        # 2-match low-sim mismatch without GPS (Cepheus Park Randers vs Vejlby Stadion)
        MatchVenueObs("espn", "d1", "mch_d1", "tem_agf", False, "4933", "Cepheus Park Randers"),
        MatchVenueObs("sofascore", "d1", "mch_d1", "tem_agf", False, "4510", "Vejlby Stadion"),
        MatchVenueObs("espn", "d2", "mch_d2", "tem_agf", False, "4933", "Cepheus Park Randers"),
        MatchVenueObs("sofascore", "d2", "mch_d2", "tem_agf", False, "4510", "Vejlby Stadion"),
    ]
    with IdentityStore(":memory:") as store:
        res = run_venue_resolution(store, obs, run_id="pass1_reg")
        assert res.entity_by_ref[venue_global_key("sofascore", "501")] != res.entity_by_ref[venue_match_scoped_key("fotmob", "u1", "Stadion Galgenwaard")]
        assert res.entity_by_ref[venue_global_key("espn", "4933")] != res.entity_by_ref[venue_global_key("sofascore", "4510")]
        assert res.veto_counts["venue_geo_conflict"] >= 1
        assert res.veto_counts["venue_low_sim_insufficient_matches"] >= 1


def test_pass2_regression_capacity_mismatch_vetoes_mislabeled_upstream_venue():
    obs = [
        # Upstream SofaScore erroneously put Franz-Kremer-Stadion (cap 5457) on Südstadion's GPS (cap 11748)
        MatchVenueObs("sofascore", "k1", "mch_k1", "tem_fk", False, "29576", "Franz-Kremer-Stadion", city_name="Cologne", country_code="GER", latitude=50.917377, longitude=6.943545, capacity=5457),
        MatchVenueObs("fotmob", "k1", "mch_k1", "tem_fk", False, None, "Südstadion", city_name="Köln", country_code="GER", latitude=50.917430, longitude=6.943614, capacity=11748),
    ]
    with IdentityStore(":memory:") as store:
        res = run_venue_resolution(store, obs, run_id="cap_reg")
        assert res.entity_by_ref[venue_global_key("sofascore", "29576")] != res.entity_by_ref[venue_match_scoped_key("fotmob", "k1", "Südstadion")]
        assert res.veto_counts["venue_capacity_conflict"] >= 1
