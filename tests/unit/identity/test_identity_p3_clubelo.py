"""Offline unit tests for P3 ClubElo resolution (#2886)."""

from __future__ import annotations

from datetime import date

import pytest

from identity.clubelo import (
    ClubEloClubInput,
    ClubEloMatchInput,
    club_match_row_to_input,
    clubelo_club_ref_key,
    deduplicate_clubelo_matches,
    parse_clubelo_score,
    result_row_to_input,
    run_clubelo_resolution,
)
from identity.ids import SourceRefKey, allocate_entity_id
from identity.store import IdentityStore, compute_full_store_fingerprint


def _seed_canonical_backbone(store: IdentityStore) -> dict[str, str]:
    """Seed a minimal P1 canonical backbone (teams, matches, and one female team)."""
    ids = {
        "arsenal": allocate_entity_id("team"),
        "chelsea": allocate_entity_id("team"),
        "liverpool": allocate_entity_id("team"),
        "city": allocate_entity_id("team"),
        "tilde_club": allocate_entity_id("team"),
        "exact_name_nomatch": allocate_entity_id("team"),
        "arsenal_women": allocate_entity_id("team"),
    }
    team_meta = [
        (ids["arsenal"], "Arsenal", "ENG", "male", "senior", "first", "17"),
        (ids["chelsea"], "Chelsea", "ENG", "male", "senior", "first", "38"),
        (ids["liverpool"], "Liverpool", "ENG", "male", "senior", "first", "44"),
        (ids["city"], "Manchester City", "ENG", "male", "senior", "first", "17"),
        (ids["tilde_club"], "Borac Banja Luka", "BIH", "male", "senior", "first", "901"),
        (ids["exact_name_nomatch"], "Unique Town FC", "ENG", "male", "senior", "first", "902"),
        (ids["arsenal_women"], "Arsenal Women", "ENG", "female", "senior", "first", "903"),
    ]
    for tid, name, cc, gender, ag, tk, ss_id in team_meta:
        store.con.execute(
            """
            INSERT INTO entity VALUES (?, 'team', 'active', NULL, ?, ?, ?, ?, FALSE, 'p1', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [tid, name, gender, ag, cc],
        )
        store.con.execute(
            """
            INSERT INTO club_team VALUES (?, NULL, ?, ?, ?, ?, ?, FALSE, 5, TIMESTAMP '2026-01-01 00:00:00')
            """,
            [tid, tk, gender, ag, cc, name],
        )
        store.con.execute(
            """
            INSERT INTO decision_log VALUES (?, 'create_entity', 'team', ?, NULL, 'sofascore', 'team_id', 'global', ?, 'A', 'seed', NULL, '2026-12-26.1', 'seed', 'p1', 'system', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [f"dec_seed_{tid}", tid, f"{tid[-6:]}_{ss_id}"],
        )
        store.con.execute(
            """
            INSERT INTO source_ref_assertion VALUES (?, 'sofascore', 'team_id', 'global', ?, ?, 'team', 'active', 'A', 'seed', 1.0, ?, NULL, TIMESTAMP '2026-01-01 00:00:00', 'p1')
            """,
            [f"asr_seed_{tid}", f"{tid[-6:]}_{ss_id}", tid, f"dec_seed_{tid}"],
        )

    matches = [
        ("m1", ids["arsenal"], ids["chelsea"], date(2026, 3, 1), 2, 1, False),
        ("m2", ids["liverpool"], ids["arsenal"], date(2026, 3, 8), 1, 3, False),
        ("m3", ids["arsenal"], ids["city"], date(2026, 3, 15), 1, 0, False),
        ("m4", ids["chelsea"], ids["liverpool"], date(2026, 3, 22), 0, 2, False),
        ("m5", ids["city"], ids["chelsea"], date(2026, 3, 29), 3, 1, False),
        ("m6", ids["liverpool"], ids["city"], date(2026, 4, 5), 2, 2, False),
        # 3 independent matches for ~BIH:Borac Banja Luka against already-confirmed opponents
        ("mt1", ids["tilde_club"], ids["arsenal"], date(2026, 4, 12), 0, 2, False),
        ("mt2", ids["chelsea"], ids["tilde_club"], date(2026, 4, 19), 4, 0, False),
        ("mt3", ids["tilde_club"], ids["liverpool"], date(2026, 4, 26), 1, 1, False),
        # Ambiguous league/cup repeat: two identical matches on consecutive days
        ("ma1", ids["arsenal"], ids["city"], date(2026, 5, 1), 1, 1, False),
        ("ma2", ids["arsenal"], ids["city"], date(2026, 5, 2), 1, 1, False),
    ]
    for idx, (tag, ht, at, dt, hg, ag, neut) in enumerate(matches):
        mid = allocate_entity_id("match")
        ids[tag] = mid
        store.con.execute(
            """
            INSERT INTO entity VALUES (?, 'match', 'active', NULL, ?, 'male', 'senior', 'ENG', FALSE, 'p1', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [mid, tag],
        )
        store.con.execute(
            """
            INSERT INTO canonical_match VALUES (?, NULL, NULL, NULL, ?, ?, ?, NULL, ?, ?, NULL, NULL, NULL, NULL, 'completed', ?, 'top_leagues', '[]', 'A', 'p1', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [mid, ht, at, dt, hg, ag, neut],
        )
        store.con.execute(
            """
            INSERT INTO decision_log VALUES (?, 'create_entity', 'match', ?, NULL, 'sofascore', 'match_id', 'global', ?, 'A', 'seed', NULL, '2026-12-26.1', 'seed', 'p1', 'system', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [f"dec_m_{tag}", mid, str(1000 + idx)],
        )
        store.con.execute(
            """
            INSERT INTO source_ref_assertion VALUES (?, 'sofascore', 'match_id', 'global', ?, ?, 'match', 'active', 'A', 'seed', 1.0, ?, NULL, TIMESTAMP '2026-01-01 00:00:00', 'p1')
            """,
            [f"asr_m_{tag}", str(1000 + idx), mid, f"dec_m_{tag}"],
        )
    return ids


def test_parse_score_and_away_orientation_and_dedup():
    assert parse_clubelo_score("2-1") == (2, 1)
    assert parse_clubelo_score("0 - 3") == (0, 3)
    assert parse_clubelo_score("") is None

    # Verified live Trino quirk: clubelo_club_match.ft is ALWAYS self_goals - opp_goals
    cm_away = club_match_row_to_input(
        {
            "slug": "Sevilla",
            "row_seq": 10,
            "match_date": "2026-10-18",
            "venue": "A",
            "opp_slug": "realmadrid",
            "opp_name": "Real Madrid",
            "opp_country": "ESP",
            "ft": "1-4",
            "has_result": True,
        }
    )
    assert cm_away is not None
    assert cm_away.home_club_key == "realmadrid"
    assert cm_away.away_club_key == "Sevilla"
    assert (cm_away.home_goals, cm_away.away_goals) == (4, 1)

    res_row = result_row_to_input(
        {
            "match_date": "2026-10-18",
            "home_key": "realmadrid",
            "away_key": "Sevilla",
            "home_slug": "realmadrid",
            "away_slug": "Sevilla",
            "home_name": "Real Madrid",
            "away_name": "Sevilla",
            "home_country": "ESP",
            "away_country": "ESP",
            "ft": "4-1",
            "is_final": True,
        }
    )
    assert res_row is not None
    deduped = deduplicate_clubelo_matches([cm_away, res_row])
    assert len(deduped) == 1
    assert deduped[0].origin_table == "clubelo_result"


def test_clubelo_ref_key_preserves_tilde_prefix():
    rk_tilde = clubelo_club_ref_key("~BIH:Borac Banja Luka", None)
    assert rk_tilde == SourceRefKey("clubelo", "club_key", "global", "~BIH:Borac Banja Luka")
    assert rk_tilde.source_id.startswith("~BIH:")

    rk_slug = clubelo_club_ref_key("Arsenal", "Arsenal")
    assert rk_slug == SourceRefKey("clubelo", "club_slug", "global", "Arsenal")


def test_name_only_forbidden_tilde_quarantine_and_zero_diff_replay():
    with IdentityStore(":memory:") as store:
        ids = _seed_canonical_backbone(store)

        clubs = [
            ClubEloClubInput("Arsenal", "Arsenal", "Arsenal", country="ENG", level=1),
            ClubEloClubInput("Chelsea", "Chelsea", "Chelsea", country="ENG", level=1),
            ClubEloClubInput("Liverpool", "Liverpool", "Liverpool", country="ENG", level=1),
            ClubEloClubInput("ManCity", "ManCity", "Manchester City", country="ENG", level=1),
            # Exact name+country match with 0 matches -> MUST NOT auto-merge!
            ClubEloClubInput("UniqueTown", "UniqueTown", "Unique Town FC", country="ENG", level=2),
            # ~CC:Name with 0 matches -> MUST stay strictly quarantined as provisional!
            ClubEloClubInput("~ENG:Arsenal", None, "Arsenal", country="ENG", is_provisional=True),
            # ~CC:Name with 3 confirmed match signatures against confirmed opponents -> promoted by matches!
            ClubEloClubInput("~BIH:Borac Banja Luka", None, "Borac Banja Luka", country="BIH", is_provisional=True),
        ]
        matches = [
            # Confirmed clubs (notice away ft is self-opp!)
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 1, "match_date": "2026-03-01", "venue": "H", "opp_slug": "Chelsea", "ft": "2-1", "has_result": True}),
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 2, "match_date": "2026-03-08", "venue": "A", "opp_slug": "Liverpool", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 3, "match_date": "2026-03-15", "venue": "H", "opp_slug": "ManCity", "ft": "1-0", "has_result": True}),
            club_match_row_to_input({"slug": "Chelsea", "row_seq": 1, "match_date": "2026-03-22", "venue": "H", "opp_slug": "Liverpool", "ft": "0-2", "has_result": True}),
            club_match_row_to_input({"slug": "ManCity", "row_seq": 1, "match_date": "2026-03-29", "venue": "H", "opp_slug": "Chelsea", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "Liverpool", "row_seq": 1, "match_date": "2026-04-05", "venue": "H", "opp_slug": "ManCity", "ft": "2-2", "has_result": True}),
            # 3 matches for ~BIH:Borac Banja Luka
            result_row_to_input({"match_date": "2026-04-12", "home_key": "~BIH:Borac Banja Luka", "away_key": "Arsenal", "away_slug": "Arsenal", "ft": "0-2", "is_final": True}),
            result_row_to_input({"match_date": "2026-04-19", "home_key": "Chelsea", "away_key": "~BIH:Borac Banja Luka", "home_slug": "Chelsea", "ft": "4-0", "is_final": True}),
            result_row_to_input({"match_date": "2026-04-26", "home_key": "~BIH:Borac Banja Luka", "away_key": "Liverpool", "away_slug": "Liverpool", "ft": "1-1", "is_final": True}),
            # Ambiguous league/cup repeats (MUST be excluded from signature counting)
            result_row_to_input({"match_date": "2026-05-01", "home_key": "Arsenal", "away_key": "ManCity", "home_slug": "Arsenal", "away_slug": "ManCity", "ft": "1-1", "is_final": True}),
            result_row_to_input({"match_date": "2026-05-02", "home_key": "Arsenal", "away_key": "ManCity", "home_slug": "Arsenal", "away_slug": "ManCity", "ft": "1-1", "is_final": True}),
        ]
        matches = [m for m in matches if m is not None]

        res1 = run_clubelo_resolution(store, clubs, matches, run_id="p3_ce_1")
        assert res1.invariants["all_ok"] is True
        assert res1.invariants["clubelo_player_refs"] == 0
        assert res1.invariants["clubelo_player_pairs"] == 0
        assert res1.invariants["tilde_name_only_violations"] == 0
        assert res1.invariants["gender_age_violations"] == 0
        assert res1.ambiguous_signature_rows_excluded >= 2

        # Check active mappings
        refs = {
            (r[0], r[1]): r[2]
            for r in store.con.execute(
                "SELECT source_id_type, source_id, entity_id FROM source_ref_current WHERE source_system='clubelo' AND entity_type='team'"
            ).fetchall()
        }
        assert refs[("club_slug", "Arsenal")] == ids["arsenal"]
        assert refs[("club_slug", "Chelsea")] == ids["chelsea"]
        assert refs[("club_slug", "Liverpool")] == ids["liverpool"]
        assert refs[("club_slug", "ManCity")] == ids["city"]

        # Exact-name club with 0 matches must remain separate provisional entity!
        assert refs[("club_slug", "UniqueTown")] != ids["exact_name_nomatch"]

        # ~ENG:Arsenal with 0 matches must stay quarantined (NOT merged into Arsenal)!
        assert refs[("club_key", "~ENG:Arsenal")] != ids["arsenal"]
        eng_status = store.con.execute(
            "SELECT status, is_provisional FROM entity WHERE entity_id = ?",
            [refs[("club_key", "~ENG:Arsenal")]],
        ).fetchone()
        assert eng_status == ("provisional", True)

        # ~BIH:Borac Banja Luka WITH 3 confirmed match signatures is promoted to canonical team!
        assert refs[("club_key", "~BIH:Borac Banja Luka")] == ids["tilde_club"]

        # Confirmed Arsenal cannot accidentally link to Arsenal Women
        assert refs[("club_slug", "Arsenal")] != ids["arsenal_women"]

        # 2nd run replay must produce STRICTLY 0 changes across all 14 tables!
        fp1 = compute_full_store_fingerprint(store)
        res2 = run_clubelo_resolution(store, clubs, matches, run_id="p3_ce_2")
        fp2 = compute_full_store_fingerprint(store)
        assert fp1 == fp2
        assert res2.store_stats["created_entities"] == 0
        assert res2.store_stats["added_xrefs"] == 0
        assert res2.review_items_created == 0


def test_incremental_clubelo_rolling_match_key_shift_and_same_batch_dedup():
    """Shifted rolling row_seq keys (`cm:Arsenal:8` -> `cm:Arsenal:9` / `cm:Chelsea:12`)
    and two same-batch ClubElo rows matching the same canonical match must NOT create
    duplicate active `clubelo:match_key:global` assertions on one match entity.
    """
    from identity.clubelo import verify_clubelo_invariants
    from identity.store import verify_backbone_invariants

    with IdentityStore(":memory:") as store:
        ids = _seed_canonical_backbone(store)
        clubs = [
            ClubEloClubInput("Arsenal", "Arsenal", "Arsenal", country="ENG", level=1),
            ClubEloClubInput("Chelsea", "Chelsea", "Chelsea", country="ENG", level=1),
            ClubEloClubInput("Liverpool", "Liverpool", "Liverpool", country="ENG", level=1),
            ClubEloClubInput("ManCity", "ManCity", "Manchester City", country="ENG", level=1),
        ]
        base_matches = [
            # m1: Arsenal vs Chelsea 2026-03-01 (2-1) keyed as cm:Arsenal:8
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 8, "match_date": "2026-03-01", "venue": "H", "opp_slug": "Chelsea", "ft": "2-1", "has_result": True}),
            # m2: Liverpool vs Arsenal 2026-03-08 (1-3)
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 2, "match_date": "2026-03-08", "venue": "A", "opp_slug": "Liverpool", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 3, "match_date": "2026-03-15", "venue": "H", "opp_slug": "ManCity", "ft": "1-0", "has_result": True}),
            club_match_row_to_input({"slug": "Chelsea", "row_seq": 1, "match_date": "2026-03-22", "venue": "H", "opp_slug": "Liverpool", "ft": "0-2", "has_result": True}),
            club_match_row_to_input({"slug": "ManCity", "row_seq": 1, "match_date": "2026-03-29", "venue": "H", "opp_slug": "Chelsea", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "Liverpool", "row_seq": 1, "match_date": "2026-04-05", "venue": "H", "opp_slug": "ManCity", "ft": "2-2", "has_result": True}),
        ]
        base_matches = [m for m in base_matches if m is not None]
        res1 = run_clubelo_resolution(store, clubs, base_matches, run_id="ce_roll_1")
        assert res1.invariants["all_ok"] is True

        # Incremental run: m1 appears under shifted key cm:Arsenal:9 AND mirror key cm:Chelsea:12;
        # m2 appears twice in the same batch under cm:Liverpool:14 and cm:Arsenal:15.
        inc_matches = [
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 9, "match_date": "2026-03-01", "venue": "H", "opp_slug": "Chelsea", "ft": "2-1", "has_result": True}),
            club_match_row_to_input({"slug": "Chelsea", "row_seq": 12, "match_date": "2026-03-01", "venue": "A", "opp_slug": "Arsenal", "ft": "1-2", "has_result": True}),
            club_match_row_to_input({"slug": "Liverpool", "row_seq": 14, "match_date": "2026-03-08", "venue": "H", "opp_slug": "Arsenal", "ft": "1-3", "has_result": True}),
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 15, "match_date": "2026-03-08", "venue": "A", "opp_slug": "Liverpool", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "Arsenal", "row_seq": 3, "match_date": "2026-03-15", "venue": "H", "opp_slug": "ManCity", "ft": "1-0", "has_result": True}),
            club_match_row_to_input({"slug": "Chelsea", "row_seq": 1, "match_date": "2026-03-22", "venue": "H", "opp_slug": "Liverpool", "ft": "0-2", "has_result": True}),
            club_match_row_to_input({"slug": "ManCity", "row_seq": 1, "match_date": "2026-03-29", "venue": "H", "opp_slug": "Chelsea", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "Liverpool", "row_seq": 1, "match_date": "2026-04-05", "venue": "H", "opp_slug": "ManCity", "ft": "2-2", "has_result": True}),
        ]
        inc_matches = [m for m in inc_matches if m is not None]
        res2 = run_clubelo_resolution(store, clubs, inc_matches, run_id="ce_roll_2")
        assert res2.invariants["all_ok"] is True
        assert res2.invariants["same_source_duplicate_violations"] == 0
        assert verify_clubelo_invariants(store)["all_ok"] is True
        assert verify_backbone_invariants(store)["same_source_duplicate_violations"] == 0

        m1_keys = [
            r[0]
            for r in store.con.execute(
                "SELECT source_id FROM source_ref_current WHERE entity_id = ? AND source_system = 'clubelo' AND entity_type = 'match'",
                [ids["m1"]],
            ).fetchall()
        ]
        assert m1_keys == ["cm:Arsenal:8"]

        # Verify verify_clubelo_invariants catches injected duplicate match keys too
        store.con.execute(
            """
            INSERT INTO decision_log VALUES ('dec_bad_ce_m', 'add_xref', 'match', NULL, ?, 'clubelo', 'match_key', 'global', 'cm:dup:99', 'B', 'seed', NULL, '2026-12-26.1', 'seed', 'bad', 'system', TIMESTAMP '2026-01-02 00:00:00')
            """,
            [ids["m1"]],
        )
        store.con.execute(
            """
            INSERT INTO source_ref_assertion VALUES ('asr_bad_ce_m', 'clubelo', 'match_key', 'global', 'cm:dup:99', ?, 'match', 'active', 'B', 'seed', 0.995, 'dec_bad_ce_m', NULL, TIMESTAMP '2026-01-02 00:00:00', 'bad')
            """,
            [ids["m1"]],
        )
        bad_inv = verify_clubelo_invariants(store)
        assert bad_inv["all_ok"] is False
        assert bad_inv["same_source_duplicate_violations"] == 1


def test_incremental_clubelo_team_respects_persisted_link_when_old_club_in_batch():
    """If persisted ClubElo club `Arsenal` is present in the batch (unmatched in that batch)
    while another ClubElo club `ArsenalAlt` tries to claim the same canonical team, the
    second club must be blocked with `same_source_duplicate_id`.
    """
    from identity.clubelo import verify_clubelo_invariants

    with IdentityStore(":memory:") as store:
        ids = _seed_canonical_backbone(store)
        # Seed already-persisted clubelo:club_slug:global:Arsenal -> ids["arsenal"]
        store.con.execute(
            """
            INSERT INTO decision_log VALUES ('dec_ce_ars', 'add_xref', 'team', NULL, ?, 'clubelo', 'club_slug', 'global', 'Arsenal', 'A', 'clubelo_match_signatures', '{"match_signatures": 5}', '2026-12-26.1', 'p3', 'p3', 'system', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [ids["arsenal"]],
        )
        store.con.execute(
            """
            INSERT INTO evidence VALUES ('ev_ce_ars', 'dec_ce_ars', 'match_signature', 'clubelo_match_signatures', 5.0, TRUE, NULL, NULL, TIMESTAMP '2026-01-01 00:00:00')
            """
        )
        store.con.execute(
            """
            INSERT INTO source_ref_assertion VALUES ('asr_ce_ars', 'clubelo', 'club_slug', 'global', 'Arsenal', ?, 'team', 'active', 'A', 'clubelo_match_signatures', 0.998, 'dec_ce_ars', NULL, TIMESTAMP '2026-01-01 00:00:00', 'p3')
            """,
            [ids["arsenal"]],
        )
        clubs = [
            # Old persisted club IS present in batch, but has 0 matches in this slice
            ClubEloClubInput("Arsenal", "Arsenal", "Arsenal", country="ENG", level=1),
            # New rival club tries to claim Arsenal via 3 matches
            ClubEloClubInput("ArsenalAlt", "ArsenalAlt", "Arsenal", country="ENG", level=1),
            ClubEloClubInput("Chelsea", "Chelsea", "Chelsea", country="ENG", level=1),
            ClubEloClubInput("Liverpool", "Liverpool", "Liverpool", country="ENG", level=1),
            ClubEloClubInput("ManCity", "ManCity", "Manchester City", country="ENG", level=1),
        ]
        matches = [
            club_match_row_to_input({"slug": "ArsenalAlt", "row_seq": 1, "match_date": "2026-03-01", "venue": "H", "opp_slug": "Chelsea", "ft": "2-1", "has_result": True}),
            club_match_row_to_input({"slug": "ArsenalAlt", "row_seq": 2, "match_date": "2026-03-08", "venue": "A", "opp_slug": "Liverpool", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "ArsenalAlt", "row_seq": 3, "match_date": "2026-03-15", "venue": "H", "opp_slug": "ManCity", "ft": "1-0", "has_result": True}),
            club_match_row_to_input({"slug": "Chelsea", "row_seq": 1, "match_date": "2026-03-22", "venue": "H", "opp_slug": "Liverpool", "ft": "0-2", "has_result": True}),
            club_match_row_to_input({"slug": "ManCity", "row_seq": 1, "match_date": "2026-03-29", "venue": "H", "opp_slug": "Chelsea", "ft": "3-1", "has_result": True}),
            club_match_row_to_input({"slug": "Liverpool", "row_seq": 1, "match_date": "2026-04-05", "venue": "H", "opp_slug": "ManCity", "ft": "2-2", "has_result": True}),
        ]
        matches = [m for m in matches if m is not None]
        res = run_clubelo_resolution(store, clubs, matches, run_id="ce_team_guard")
        assert res.invariants["all_ok"] is True
        assert verify_clubelo_invariants(store)["all_ok"] is True
        ce_ids = [
            r[0]
            for r in store.con.execute(
                "SELECT source_id FROM source_ref_current WHERE entity_id = ? AND source_system = 'clubelo' AND entity_type = 'team'",
                [ids["arsenal"]],
            ).fetchall()
        ]
        assert ce_ids == ["Arsenal"]
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE reason_code = 'same_source_duplicate_id'"
        ).fetchone()[0] >= 1
