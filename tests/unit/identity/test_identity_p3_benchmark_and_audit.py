"""Offline unit tests for P3 FPL-ID-Map benchmark & zero-Reep blind audit exporter (#2886)."""

from __future__ import annotations

import csv
from pathlib import Path

from identity.asymmetric_benchmark import (
    evaluate_tm_fpl_id_map_benchmark,
    export_p3_audit_samples,
)
from identity.ids import SourceRefKey, allocate_entity_id
from identity.store import IdentityStore
from identity.tm_players import CanonicalPlayerClusterInput, TMPlayerInput


def test_tm_fpl_id_map_benchmark_and_blind_audit_export(tmp_path: Path):
    with IdentityStore(":memory:") as store:
        e1 = allocate_entity_id("player")
        store.con.execute(
            "INSERT INTO entity VALUES (?, 'player', 'active', NULL, 'Sample Star', 'male', 'senior', 'ENG', FALSE, 'p2', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')",
            [e1],
        )
        for ss, sid in (("transfermarkt", "100"), ("whoscored", "200"), ("fbref", "abc12345")):
            dec_id = f"dec_{ss}_{sid}"
            store.con.execute(
                "INSERT INTO decision_log VALUES (?, 'add_xref', 'player', NULL, ?, ?, 'player_id', 'global', ?, 'A', 'test', NULL, '2026-12-26.1', 'p3', 'p3', 'system', TIMESTAMP '2026-01-01 00:00:00')",
                [dec_id, e1, ss, sid],
            )
            store.con.execute(
                "INSERT INTO source_ref_assertion VALUES (?, ?, 'player_id', 'global', ?, ?, 'player', 'active', 'A', 'test', 1.0, ?, NULL, TIMESTAMP '2026-01-01 00:00:00', 'p3')",
                [f"asr_{ss}_{sid}", ss, sid, e1, dec_id],
            )
        store.con.execute(
            """
            INSERT INTO candidate_pair VALUES (
                'cnd_tm_1', 'p3', 'player', 'top_leagues',
                'transfermarkt', 'player_id', 'global', '100',
                'whoscored', 'player_id', 'global', '200',
                0.98, 0.999, 0.4, 'A', NULL, 'accepted',
                '{"stage":"squad_bipartite","name_sim":1.0,"dob_relation":"exact_match","reep_match":true}',
                TIMESTAMP '2026-01-01 00:00:00'
            )
            """
        )

        # Synthetic local FPL-ID-Map CSV
        fpl_csv = tmp_path / "Master.csv"
        fpl_csv.write_text(
            "first_name,second_name,transfermarkt,whoscored,fbref\n"
            "Sample,Star,100,200,abc12345\n"
            "Other,Name,100,999,zzz99999\n",
            encoding="utf-8",
        )
        bench = evaluate_tm_fpl_id_map_benchmark(store, fpl_csv)
        assert bench["published_to_lake"] is False
        assert bench["opta_as_canonical_player_refs"] == 0
        assert bench["tm_ws"]["checked_pairs"] == 1
        assert bench["tm_ws"]["exact_agreements"] == 1
        assert bench["tm_fb"]["checked_pairs"] == 1
        assert bench["tm_fb"]["exact_agreements"] == 1

        # Blind audit export must contain ZERO Reep fields/hints
        out_dir = tmp_path / "audit"
        exports = export_p3_audit_samples(
            clubelo_store=store,
            tm_store_reep_off=store,
            tm_players_by_ref={
                SourceRefKey("transfermarkt", "player_id", "global", "100"): TMPlayerInput(
                    100, "Sample Star", "1999-05-05", "ENG", position="MID", height_cm=180
                )
            },
            canon_clusters_by_eid={
                e1: CanonicalPlayerClusterInput(
                    e1,
                    SourceRefKey("whoscored", "player_id", "global", "200"),
                    (SourceRefKey("whoscored", "player_id", "global", "200"),),
                    ("Sample Star",),
                    "Sample Star",
                    ("1999-05-05",),
                    (1999,),
                    ("ENG",),
                    ("MID",),
                    (180,),
                )
            },
            out_dir=out_dir,
        )
        assert "tm_player:top_leagues" in exports
        csv_text = (out_dir / "audit_tm_player_top_leagues.csv").read_text(encoding="utf-8")
        assert "reep_match" not in csv_text
        # Pass 2 stripped copy must not contain model_a_verdict
        with (out_dir / "blind_for_pass2" / "audit_tm_player_top_leagues.csv").open("r", encoding="utf-8") as fh:
            headers = csv.DictReader(fh).fieldnames or []
        assert "model_a_verdict" not in headers
        assert "human_verdict" not in headers


def test_p3_golden_fixture_slice_roundtrip():
    from identity.asymmetric_extract import load_clubelo_slice, load_tm_slice
    from identity.clubelo import deduplicate_clubelo_matches
    from identity.tm_intervals import build_tm_membership_intervals

    fixture_dir = Path(__file__).resolve().parents[2] / "fixtures" / "identity" / "p3_asymmetric_sample"
    clubs, ce_matches = load_clubelo_slice(fixture_dir)
    assert len(clubs) == 2
    assert any(c.is_tilde_quarantined for c in clubs)
    deduped = deduplicate_clubelo_matches(ce_matches)
    assert len(deduped) == 1
    assert (deduped[0].home_goals, deduped[0].away_goals) == (4, 1)

    editions, tm_players, squads, transfers, heights = load_tm_slice(fixture_dir)
    assert ("GB1", "2025") in editions
    assert len(tm_players) == 2
    assert heights[("sofascore", "1001")] == 182
    ivs = build_tm_membership_intervals(squads, transfers, editions=editions)
    p102_kinds = {(iv.club_id, iv.membership_kind) for iv in ivs[102]}
    assert (20, "loan") in p102_kinds
    assert (10, "parent_club_during_loan") in p102_kinds
