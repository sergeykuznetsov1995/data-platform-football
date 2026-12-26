"""End-to-end offline P4a fixture pipeline, invariant checks, replay 0-diff, and zero-Reep audit export."""

from __future__ import annotations

from pathlib import Path

from identity.audit import load_audit_csv, summarize_audit_rows
from identity.managers import PlayerCandidateForRoleLink, run_manager_resolution
from identity.p4a_benchmark import export_p4a_audit_samples
from identity.p4a_extract import load_p4a_slice
from identity.referees import run_referee_resolution
from identity.staff_models import verify_p4a_invariants
from identity.store import IdentityStore, compute_full_store_fingerprint
from identity.ids import SourceRefKey
from identity.venues import run_venue_resolution

FIXTURE_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "identity" / "p4a_sample"


def test_full_p4a_fixture_pipeline_replay_and_zero_reep_audit_export(tmp_path: Path):
    data = load_p4a_slice(FIXTURE_DIR)
    players = [
        PlayerCandidateForRoleLink(
            player_entity_id="plr_01000000000000000000006019",
            anchor_ref=SourceRefKey("sofascore", "player_id", "global", "6019"),
            player_name="Vincent Kompany",
            dob="1986-04-10",
            dob_source_field="sofascore.date_of_birth",
            gender="male",
            country_code="BEL",
            source_player_ids_by_src=(("sofascore", "6019"),),
        )
    ]

    with IdentityStore(db_path=tmp_path / "p4a.duckdb") as store:
        r1 = run_referee_resolution(
            store,
            data["match_referees"],
            profiles=data["referee_profiles"],
            tm_aggregates=data["tm_referee_aggregates"],
            use_reep_evidence=False,
            run_id="pipe_ref_1",
        )
        m1 = run_manager_resolution(
            store,
            data["match_managers"],
            tm_stints=data["tm_coach_stints"],
            player_candidates=players,
            source_role_hints=data["source_role_hints"],
            use_reep_evidence=False,
            run_id="pipe_mgr_1",
        )
        v1 = run_venue_resolution(
            store,
            data["match_venues"],
            team_home_venues=data["team_home_venues"],
            use_reep_evidence=False,
            run_id="pipe_ven_1",
        )

        assert r1.homonym_pairs_kept_separate == 1
        assert m1.player_manager_links_accepted == 1
        assert m1.tm_coaches_linked == 1
        assert v1.neutral_venue_matches == 1

        inv = verify_p4a_invariants(store)
        assert inv["all_ok"] is True
        assert inv["decision_coverage"] == 1.0
        assert inv["evidence_coverage"] == 1.0
        assert inv["unconfirmed_dob_player_manager_links"] == 0
        assert inv["cross_role_entity_contamination"] == 0
        assert inv["tm_coach_player_id_conflation"] == 0

        fp1 = compute_full_store_fingerprint(store)

        # Replay pass across ALL 3 resolvers must produce exact 0 changes across ALL 14 tables
        run_referee_resolution(
            store,
            data["match_referees"],
            profiles=data["referee_profiles"],
            tm_aggregates=data["tm_referee_aggregates"],
            use_reep_evidence=False,
            run_id="pipe_ref_2",
        )
        run_manager_resolution(
            store,
            data["match_managers"],
            tm_stints=data["tm_coach_stints"],
            player_candidates=players,
            source_role_hints=data["source_role_hints"],
            use_reep_evidence=False,
            run_id="pipe_mgr_2",
        )
        run_venue_resolution(
            store,
            data["match_venues"],
            team_home_venues=data["team_home_venues"],
            use_reep_evidence=False,
            run_id="pipe_ven_2",
        )
        fp2 = compute_full_store_fingerprint(store)
        assert fp1 == fp2

        audit_dir = tmp_path / "gold_audit"
        manifest = export_p4a_audit_samples(store_reep_off=store, out_dir=audit_dir)
        assert manifest["reep_disabled"] is True
        assert "player_manager_links" in manifest["files"]
        assert "tm_coach_stints" in manifest["files"]

        for bucket, csv_path_str in manifest["files"].items():
            csv_path = Path(csv_path_str)
            rows = load_audit_csv(csv_path)
            assert rows
            for row in rows:
                assert row["reep_disabled"] == "true"
                row["human_verdict"] = "match"
            summary = summarize_audit_rows(rows, auto_link_counts={bucket: len(rows)})
            assert summary[bucket].status == "REPORT_ONLY_SMALL_STRATUM"
            assert summary[bucket].errors == 0
