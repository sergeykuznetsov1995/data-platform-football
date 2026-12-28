"""Offline unit tests for P3 Transfermarkt intervals, Splink 5.0.0 scorer, and player resolution (#2886)."""

from __future__ import annotations

from datetime import date

from identity.ids import SourceRefKey, allocate_entity_id
from identity.player_models import ReepPlayerBridgeIndex
from identity.store import IdentityStore, compute_full_store_fingerprint
from identity.tm_intervals import (
    TMSquadMembershipInput,
    TMTransferEventInput,
    build_tm_membership_intervals,
    interval_overlaps_appearances,
)
from identity.tm_players import (
    CanonicalPlayerClusterInput,
    TMPlayerInput,
    run_tm_player_resolution,
)
from identity.tm_splink import (
    SPLINK_MODEL_VERSION,
    make_splink_record,
    score_tm_tail_with_splink,
)


def _seed_canon_player_in_store(
    store: IdentityStore,
    *,
    source_system: str,
    source_id: str,
    name: str,
    dob: str | None = None,
    gender: str = "male",
    age_group: str = "senior",
) -> tuple[str, SourceRefKey]:
    eid = allocate_entity_id("player")
    rk = SourceRefKey(source_system, "player_id", "global", source_id)
    dec_id = f"dec_p2_{eid}"
    store.con.execute(
        """
        INSERT INTO entity VALUES (?, 'player', 'active', NULL, ?, ?, ?, NULL, FALSE, 'p2', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')
        """,
        [eid, name, gender, age_group],
    )
    store.con.execute(
        """
        INSERT INTO decision_log VALUES (?, 'create_entity', 'player', ?, NULL, ?, 'player_id', 'global', ?, 'A', 'p2_seed', NULL, '2026-12-26.1', 'p2', 'p2', 'system', TIMESTAMP '2026-01-01 00:00:00')
        """,
        [dec_id, eid, source_system, source_id],
    )
    store.con.execute(
        """
        INSERT INTO evidence VALUES (?, ?, 'source_observation', 'p2_seed', 1.0, TRUE, NULL, NULL, TIMESTAMP '2026-01-01 00:00:00')
        """,
        [f"ev_p2_{eid}", dec_id],
    )
    store.con.execute(
        """
        INSERT INTO source_ref_assertion VALUES (?, ?, 'player_id', 'global', ?, ?, 'player', 'active', 'A', 'p2_seed', 1.0, ?, NULL, TIMESTAMP '2026-01-01 00:00:00', 'p2')
        """,
        [f"asr_p2_{eid}", source_system, source_id, eid, dec_id],
    )
    return eid, rk


def test_tm_intervals_preserve_loans_and_winter_transfers():
    # Player 100: on loan from parent club 10 to club 20 (loan MUST NOT erase parent club 10!)
    # Player 200: permanent winter transfer from club 10 to club 30 on 2026-01-20 (both clubs intact!)
    squads = [
        TMSquadMembershipInput(
            competition_id="NL1",
            edition_id="2025",
            season_slug="2526",
            club_id=20,
            player_id=100,
            shirt_number=9,
            joined_at=date(2025, 8, 1),
            is_on_loan=True,
            loan_from_club_id=10,
            loan_from_club_name="Parent FC",
            loan_until=date(2026, 6, 30),
        ),
        TMSquadMembershipInput(
            competition_id="GB1",
            edition_id="2025",
            season_slug="2526",
            club_id=10,
            player_id=200,
            shirt_number=14,
            joined_at=date(2025, 7, 1),
            is_on_loan=False,
        ),
    ]
    transfers = [
        TMTransferEventInput(
            transfer_id="tx1",
            player_id=100,
            transfer_date=date(2026, 6, 30),
            event_season="2526",
            from_club_id=20,
            to_club_id=10,
            fee_kind="loan_end",
            is_loan_end=True,
        ),
        TMTransferEventInput(
            transfer_id="tx2",
            player_id=200,
            transfer_date=date(2026, 1, 20),
            event_season="2526",
            from_club_id=10,
            to_club_id=30,
            fee_kind="paid",
            is_loan_end=False,
        ),
    ]
    ivs = build_tm_membership_intervals(
        squads,
        transfers,
        tm_club_to_team_eid={10: "tem_parent", 20: "tem_loan", 30: "tem_dest"},
        tm_club_to_club_eid={10: "clb_parent", 20: "clb_loan", 30: "clb_dest"},
    )

    p100_kinds = {(iv.club_id, iv.membership_kind) for iv in ivs[100]}
    assert (20, "loan") in p100_kinds
    assert (10, "parent_club_during_loan") in p100_kinds

    ov_parent = interval_overlaps_appearances(ivs[100], [("tem_parent", "clb_parent", date(2025, 11, 2))])
    assert ov_parent.has_parent_club_overlap is True
    ov_loan = interval_overlaps_appearances(ivs[100], [("tem_loan", "clb_loan", date(2025, 11, 2))])
    assert ov_loan.has_loan_overlap is True

    # Winter transfer player 200 has BOTH autumn club 10 and spring club 30!
    p200_old = [iv for iv in ivs[200] if iv.club_id == 10]
    p200_new = [iv for iv in ivs[200] if iv.club_id == 30]
    assert p200_old and p200_old[0].valid_to == date(2026, 1, 20)
    assert p200_new and p200_new[0].valid_from == date(2026, 1, 20)


def test_splink_tail_scorer_masks_jan1_and_returns_model_version():
    # Jan-1 placeholder must be masked to NULL in dob_confirmed
    rec_jan1 = make_splink_record(
        unique_id="tm:99",
        player_name="Test Player",
        dob="1999-01-01",
        dob_source_field="transfermarkt_players.dob",
        nationality_code="ENG",
    )
    assert rec_jan1.dob_confirmed is None
    assert rec_jan1.birth_year == 1999

    tm_recs = [
        make_splink_record(unique_id="tm:1", player_name="Lucas Hernandez", dob="1996-02-14", nationality_code="FRA", position_group="DEF", height_cm=184),
        make_splink_record(unique_id="tm:2", player_name="Marco Rossi", dob="1995-07-22", nationality_code="ITA", position_group="MID", height_cm=180),
        make_splink_record(unique_id="tm:3", player_name="Kevin De Bruyne", dob="1991-06-28", nationality_code="BEL", position_group="MID", height_cm=181),
    ] + [
        make_splink_record(
            unique_id=f"tm:d{i}",
            player_name=f"Player{i} Distractor{i}",
            dob=f"{1988 + (i % 12)}-{(i % 9) + 2:02d}-{(i % 20) + 5:02d}",
            nationality_code=("ENG", "ESP", "GER", "POR", "NED")[i % 5],
            position_group=("GK", "DEF", "MID", "FWD")[i % 4],
            height_cm=172 + (i % 20),
        )
        for i in range(25)
    ]
    canon_recs = [
        make_splink_record(unique_id="plr_1", player_name="Lucas Hernandez", dob="1996-02-14", nationality_code="FRA", position_group="DEF", height_cm=184),
        make_splink_record(unique_id="plr_2", player_name="Marco Rossi", dob="1995-07-22", nationality_code="ITA", position_group="MID", height_cm=179),
        make_splink_record(unique_id="plr_3", player_name="K. De Bruyne", dob="1991-06-28", nationality_code="BEL", position_group="MID", height_cm=181),
    ] + [
        make_splink_record(
            unique_id=f"plr_d{i}",
            player_name=f"Other{i} Unrelated{i}",
            dob=f"{1985 + (i % 12)}-{(i % 9) + 2:02d}-{(i % 20) + 3:02d}",
            nationality_code=("BRA", "ARG", "CRO", "POL", "SWE")[i % 5],
            position_group=("FWD", "MID", "DEF", "GK")[i % 4],
            height_cm=170 + (i % 22),
        )
        for i in range(25)
    ]
    res = score_tm_tail_with_splink(tm_recs, canon_recs, min_probability=0.50, memory_limit="512MB", threads=2)
    assert res.model_version == SPLINK_MODEL_VERSION
    assert res.candidates
    pairs = {(c.tm_unique_id, c.canon_unique_id): c for c in res.candidates}
    assert ("tm:1", "plr_1") in pairs
    assert pairs[("tm:1", "plr_1")].match_probability >= 0.995
    assert pairs[("tm:1", "plr_1")].margin_vs_second >= 0.15


def test_tm_players_policy_vetoes_duplicates_stale_reep_and_replay():
    with IdentityStore(":memory:") as store:
        # Seed canonical players in P2 store
        e1, r1 = _seed_canon_player_in_store(store, source_system="sofascore", source_id="1001", name="John Smith", dob="1998-05-12")
        e2, r2 = _seed_canon_player_in_store(store, source_system="sofascore", source_id="1002", name="Alex Mercer", dob="1997-04-10")
        e3, r3 = _seed_canon_player_in_store(store, source_system="sofascore", source_id="1003", name="Theo Hernandez", dob="1997-10-06")
        e4, r4 = _seed_canon_player_in_store(store, source_system="sofascore", source_id="1004", name="Jan Placeholder", dob="2000-01-01")
        e5, r5 = _seed_canon_player_in_store(store, source_system="sofascore", source_id="1005", name="Tail Star", dob="1994-09-18")
        e6, r6 = _seed_canon_player_in_store(store, source_system="fbref", source_id="fb_soft", name="Soft Year", dob=None)
        e7, r7 = _seed_canon_player_in_store(store, source_system="sofascore", source_id="1007", name="Dup Target", dob="1996-03-11")

        # Link TM club 10 to tem_a so Stage 1 runs in (tem_a, 2025-26)
        store.con.execute(
            "INSERT INTO entity VALUES ('tem_a', 'team', 'active', NULL, 'Alpha FC', 'male', 'senior', 'ENG', FALSE, 'p1', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')"
        )
        store.con.execute(
            "INSERT INTO decision_log VALUES ('dec_tma', 'create_entity', 'team', 'tem_a', NULL, 'transfermarkt', 'club_id', 'global', '10', 'A', 'seed', NULL, '2026-12-26.1', 'p1', 'p1', 'system', TIMESTAMP '2026-01-01 00:00:00')"
        )
        store.con.execute(
            "INSERT INTO source_ref_assertion VALUES ('asr_tma', 'transfermarkt', 'club_id', 'global', '10', 'tem_a', 'team', 'active', 'A', 'seed', 1.0, 'dec_tma', NULL, TIMESTAMP '2026-01-01 00:00:00', 'p1')"
        )

        canon_clusters = [
            CanonicalPlayerClusterInput(e1, r1, (r1,), ("John Smith",), "John Smith", ("1998-05-12",), (1998,), ("ENG",), ("MID",), (182,), "male", "senior", "top_leagues", (("tem_a", "2025-26"),), (), {("tem_a", "2025-26"): frozenset({8})}, (("tem_a", None, date(2025, 9, 1)),)),
            CanonicalPlayerClusterInput(e2, r2, (r2,), ("Alex Mercer",), "Alex Mercer", ("1997-04-10",), (1997,), ("ENG",), ("FWD",), (180,), "male", "senior", "top_leagues", (("tem_a", "2025-26"),), (), {}, (("tem_a", None, date(2025, 9, 1)),)),
            CanonicalPlayerClusterInput(e3, r3, (r3,), ("Theo Hernandez",), "Theo Hernandez", ("1997-10-06",), (1997,), ("FRA",), ("DEF",), (184,), "male", "senior", "top_leagues", (("tem_a", "2025-26"),), (), {}, (("tem_a", None, date(2025, 9, 1)),)),
            CanonicalPlayerClusterInput(e4, r4, (r4,), ("Jan Placeholder",), "Jan Placeholder", (), (2000,), ("ENG",), ("MID",), (178,), "male", "senior", "lower_leagues", (("tem_a", "2025-26"),), (), {}, (("tem_a", None, date(2025, 9, 1)),)),
            # e5 is ONLY matched in Splink tail (no shared team_season block!)
            CanonicalPlayerClusterInput(e5, r5, (r5,), ("Tail Star",), "Tail Star", ("1994-09-18",), (1994,), ("BRA",), ("FWD",), (177,), "male", "senior", "top_leagues", (), (), {}, ()),
            # e6 has ONLY soft fbref.birth_year -> MUST NOT auto-merge without confirmed DOB!
            CanonicalPlayerClusterInput(e6, r6, (r6,), ("Soft Year",), "Soft Year", (), (1999,), ("ESP",), ("DEF",), (), "male", "senior", "lower_leagues", (("tem_a", "2025-26"),), (), {}, (("tem_a", None, date(2025, 9, 1)),)),
            # e7 has TWO competing TM IDs (same-source duplicate guard!)
            CanonicalPlayerClusterInput(e7, r7, (r7,), ("Dup Target",), "Dup Target", ("1996-03-11",), (1996,), ("ITA",), ("MID",), (180,), "male", "senior", "lower_leagues", (("tem_a", "2025-26"),), (), {}, (("tem_a", None, date(2025, 9, 1)),)),
        ]

        tm_players = [
            TMPlayerInput(101, "John Smith", "1998-05-12", "ENG", position="MID", height_cm=182, latest_club_id=10),
            # Confirmed DOB conflict -> HARD VETO even with Reep agreement!
            TMPlayerInput(102, "Alex Mercer", "1995-11-22", "ENG", position="FWD", height_cm=180, latest_club_id=10),
            # Brother collision (Lucas vs Theo Hernandez) -> VETO to review!
            TMPlayerInput(103, "Lucas Hernandez", "1997-10-06", "FRA", position="DEF", height_cm=184, latest_club_id=10),
            # Jan-1 placeholder -> MUST NOT auto-merge!
            TMPlayerInput(104, "Jan Placeholder", "2000-01-01", "ENG", position="MID", height_cm=178, latest_club_id=10),
            # Tail player (no club overlap) -> Splink tail!
            TMPlayerInput(105, "Tail Star", "1994-09-18", "BRA", position="FWD", height_cm=177, latest_club_id=999),
            # Soft fbref.birth_year only -> MUST NOT auto-merge!
            TMPlayerInput(106, "Soft Year", "1999-06-15", "ESP", position="DEF", latest_club_id=10),
            # Two TM IDs competing for e7 -> same_source_duplicate_id, NEVER auto-merge both!
            TMPlayerInput(107, "Dup Target", "1996-03-11", "ITA", position="MID", height_cm=180, latest_club_id=10),
            TMPlayerInput(108, "Dup Target", "1996-03-11", "ITA", position="MID", height_cm=180, latest_club_id=10),
        ]
        squads = [
            TMSquadMembershipInput("GB1", "2025", "2526", 10, pid, shirt_number=8 if pid == 101 else None)
            for pid in (101, 102, 103, 104, 106, 107, 108)
        ]

        # Adversarial Reep trying to force conflicting DOB pair (102 <-> 1002)!
        reep = ReepPlayerBridgeIndex(
            release_id="2026-12-18.1",
            reep_ids_by_ref={
                ("transfermarkt", "102"): {"rp_bad"},
                ("sofascore", "1002"): {"rp_bad"},
            },
        )

        res1 = run_tm_player_resolution(
            store,
            tm_players,
            squads,
            [],
            canon_players=canon_clusters,
            reep=reep,
            use_reep_evidence=True,
            run_id="p3_tm_1",
            splink_memory_limit="512MB",
            splink_threads=2,
        )
        assert res1.invariants["all_ok"] is True
        assert res1.invariants["confirmed_dob_violations"] == 0
        assert res1.invariants["same_source_duplicate_violations"] == 0
        assert res1.within_source_dup_groups == 1

        active_tm = {
            r[0]: r[1]
            for r in store.con.execute(
                "SELECT source_id, entity_id FROM source_ref_current WHERE source_system='transfermarkt' AND entity_type='player'"
            ).fetchall()
        }
        assert active_tm["101"] == e1  # accepted Stage 1
        assert active_tm["102"] != e2  # hard veto confirmed DOB (even with Reep ON!)
        assert active_tm["103"] != e3  # brother guard
        assert active_tm["104"] != e4  # Jan-1 placeholder
        assert active_tm["106"] != e6  # fbref.birth_year soft-only
        assert not (active_tm["107"] == e7 and active_tm["108"] == e7)  # same-source dup guard

        # Verify Splink metadata persisted in candidate_pair
        splink_rows = store.con.execute(
            """
            SELECT calibrated_probability, margin_vs_second, features_json
            FROM candidate_pair
            WHERE left_source_system='transfermarkt' AND left_source_id='105'
            """
        ).fetchall()
        assert splink_rows
        assert SPLINK_MODEL_VERSION in str(splink_rows[0][2])

        # 2nd run replay must produce STRICTLY 0 changes across all 14 tables!
        fp1 = compute_full_store_fingerprint(store)
        res2 = run_tm_player_resolution(
            store,
            tm_players,
            squads,
            [],
            canon_players=canon_clusters,
            reep=reep,
            use_reep_evidence=True,
            run_id="p3_tm_2",
            splink_memory_limit="512MB",
            splink_threads=2,
        )
        fp2 = compute_full_store_fingerprint(store)
        assert fp1 == fp2
        assert res2.store_stats["created_entities"] == 0
        assert res2.store_stats["added_xrefs"] == 0
        assert res2.review_items_created == 0

        # Disappeared TM ID (remove 101) -> status='stale' without deleting e1!
        res3 = run_tm_player_resolution(
            store,
            [p for p in tm_players if p.player_id != 101],
            [s for s in squads if s.player_id != 101],
            [],
            canon_players=canon_clusters,
            run_id="p3_tm_3",
            mark_stale_missing=True,
            enable_splink_tail=False,
        )
        assert res3.marked_stale == 1
        ent_status = store.con.execute("SELECT status FROM entity WHERE entity_id = ?", [e1]).fetchone()[0]
        assert ent_status == "active"


def test_incremental_tm_player_respects_persisted_active_tm_id():
    """Incremental P3 TM run must NOT attach a second TM player_id to a canonical plr_
    entity that already holds a different active transfermarkt player_id in the store.
    """
    with IdentityStore(":memory:") as store:
        e1, rk1 = _seed_canon_player_in_store(
            store,
            source_system="sofascore",
            source_id="5001",
            name="Bukayo Saka",
            dob="2001-09-05",
        )
        # Seed TM club 11 -> tem_ars and already-persisted TM link 433177 on e1
        store.con.execute(
            "INSERT INTO entity VALUES ('tem_ars', 'team', 'active', NULL, 'Arsenal FC', 'male', 'senior', 'ENG', FALSE, 'p1', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')"
        )
        store.con.execute(
            "INSERT INTO decision_log VALUES ('dec_tma', 'create_entity', 'team', 'tem_ars', NULL, 'transfermarkt', 'club_id', 'global', '11', 'A', 'seed', NULL, '2026-12-26.1', 'p1', 'p1', 'system', TIMESTAMP '2026-01-01 00:00:00')"
        )
        store.con.execute(
            "INSERT INTO source_ref_assertion VALUES ('asr_tma', 'transfermarkt', 'club_id', 'global', '11', 'tem_ars', 'team', 'active', 'A', 'seed', 1.0, 'dec_tma', NULL, TIMESTAMP '2026-01-01 00:00:00', 'p1')"
        )
        store.con.execute(
            """
            INSERT INTO decision_log VALUES ('dec_tm_seed', 'add_xref', 'player', NULL, ?, 'transfermarkt', 'player_id', 'global', '433177', 'A', 'tm_squad_interval', NULL, '2026-12-26.1', 'p3', 'p3', 'system', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [e1],
        )
        store.con.execute(
            """
            INSERT INTO evidence VALUES ('ev_tm_seed', 'dec_tm_seed', 'tm_squad_interval', 'squad_bipartite', 1.0, TRUE, NULL, NULL, TIMESTAMP '2026-01-01 00:00:00')
            """
        )
        store.con.execute(
            """
            INSERT INTO source_ref_assertion VALUES ('asr_tm_seed', 'transfermarkt', 'player_id', 'global', '433177', ?, 'player', 'active', 'A', 'tm_squad_interval', 1.0, 'dec_tm_seed', NULL, TIMESTAMP '2026-01-01 00:00:00', 'p3')
            """,
            [e1],
        )
        canon = [
            CanonicalPlayerClusterInput(
                e1, rk1, (rk1,), ("Bukayo Saka",), "Bukayo Saka", ("2001-09-05",), (2001,),
                ("ENG",), ("FWD",), (178,), "male", "senior", "top_leagues",
                (("tem_ars", "2025-26"),), (), {("tem_ars", "2025-26"): frozenset({7})},
                (("tem_ars", None, date(2025, 9, 1)),),
            )
        ]
        # Incremental batch ONLY contains a new conflicting TM player 999999 (433177 absent)
        tm_p = TMPlayerInput(999999, "Bukayo Saka", "2001-09-05", "ENG", position="FWD", height_cm=178, latest_club_id=11)
        tm_sq = TMSquadMembershipInput("GB1", "2025", "2526", 11, 999999, shirt_number=7)
        run_tm_player_resolution(
            store,
            [tm_p],
            [tm_sq],
            [],
            canon_players=canon,
            run_id="inc_tm",
            enable_splink_tail=False,
        )
        tm_ids_on_e1 = [
            r[0]
            for r in store.con.execute(
                "SELECT source_id FROM source_ref_current WHERE entity_id = ? AND source_system = 'transfermarkt'",
                [e1],
            ).fetchall()
        ]
        assert tm_ids_on_e1 == ["433177"]
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE reason_code = 'same_source_duplicate_id'"
        ).fetchone()[0] >= 1


def test_incremental_tm_player_respects_persisted_tm_id_when_in_batch():
    """Even when persisted TM player 433177 IS included in the incremental batch
    (without matching evidence in that batch), TM player 999999 must NOT attach to e1.
    """
    from identity.tm_players import verify_tm_player_invariants

    with IdentityStore(":memory:") as store:
        e1, rk1 = _seed_canon_player_in_store(
            store,
            source_system="sofascore",
            source_id="5001",
            name="Bukayo Saka",
            dob="2001-09-05",
        )
        store.con.execute(
            "INSERT INTO entity VALUES ('tem_ars', 'team', 'active', NULL, 'Arsenal FC', 'male', 'senior', 'ENG', FALSE, 'p1', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')"
        )
        store.con.execute(
            "INSERT INTO decision_log VALUES ('dec_tma', 'create_entity', 'team', 'tem_ars', NULL, 'transfermarkt', 'club_id', 'global', '11', 'A', 'seed', NULL, '2026-12-26.1', 'p1', 'p1', 'system', TIMESTAMP '2026-01-01 00:00:00')"
        )
        store.con.execute(
            "INSERT INTO source_ref_assertion VALUES ('asr_tma', 'transfermarkt', 'club_id', 'global', '11', 'tem_ars', 'team', 'active', 'A', 'seed', 1.0, 'dec_tma', NULL, TIMESTAMP '2026-01-01 00:00:00', 'p1')"
        )
        store.con.execute(
            """
            INSERT INTO decision_log VALUES ('dec_tm_seed', 'add_xref', 'player', NULL, ?, 'transfermarkt', 'player_id', 'global', '433177', 'A', 'tm_squad_interval', NULL, '2026-12-26.1', 'p3', 'p3', 'system', TIMESTAMP '2026-01-01 00:00:00')
            """,
            [e1],
        )
        store.con.execute(
            """
            INSERT INTO evidence VALUES ('ev_tm_seed', 'dec_tm_seed', 'tm_squad_interval', 'squad_bipartite', 1.0, TRUE, NULL, NULL, TIMESTAMP '2026-01-01 00:00:00')
            """
        )
        store.con.execute(
            """
            INSERT INTO source_ref_assertion VALUES ('asr_tm_seed', 'transfermarkt', 'player_id', 'global', '433177', ?, 'player', 'active', 'A', 'tm_squad_interval', 1.0, 'dec_tm_seed', NULL, TIMESTAMP '2026-01-01 00:00:00', 'p3')
            """,
            [e1],
        )
        canon = [
            CanonicalPlayerClusterInput(
                e1, rk1, (rk1,), ("Bukayo Saka",), "Bukayo Saka", ("2001-09-05",), (2001,),
                ("ENG",), ("FWD",), (178,), "male", "senior", "top_leagues",
                (("tem_ars", "2025-26"),), (), {("tem_ars", "2025-26"): frozenset({7})},
                (("tem_ars", None, date(2025, 9, 1)),),
            )
        ]
        # Old TM player 433177 IS in the batch with no squad membership (unmatched in batch)
        tm_old = TMPlayerInput(433177, "Bukayo Saka", "2001-09-05", "ENG", position="FWD", height_cm=178, latest_club_id=999)
        tm_new = TMPlayerInput(999999, "Bukayo Saka", "2001-09-05", "ENG", position="FWD", height_cm=178, latest_club_id=11)
        tm_sq_new = TMSquadMembershipInput("GB1", "2025", "2526", 11, 999999, shirt_number=7)
        run_tm_player_resolution(
            store,
            [tm_old, tm_new],
            [tm_sq_new],
            [],
            canon_players=canon,
            run_id="inc_tm_in_batch",
            enable_splink_tail=False,
        )
        tm_ids_on_e1 = [
            r[0]
            for r in store.con.execute(
                "SELECT source_id FROM source_ref_current WHERE entity_id = ? AND source_system = 'transfermarkt'",
                [e1],
            ).fetchall()
        ]
        assert tm_ids_on_e1 == ["433177"]
        assert verify_tm_player_invariants(
            store,
            tm_players_by_ref={tm_old.ref_key: tm_old, tm_new.ref_key: tm_new},
            canon_clusters_by_eid={e1: canon[0]},
        )["all_ok"] is True
        assert store.con.execute(
            "SELECT COUNT(*) FROM review_item WHERE reason_code = 'same_source_duplicate_id'"
        ).fetchone()[0] >= 1
