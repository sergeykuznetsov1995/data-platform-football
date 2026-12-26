"""Tests for review queue CLI, monitoring/Reep drift metrics, and Trino current_*/verification views."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from identity.ids import EntityType, SourceRefKey
from identity.monitoring import compute_monitoring_report
from identity.review_cli import export_review_queue_csv, import_review_decisions_csv, main as cli_main
from identity.store import (
    IdentityStore,
    SourceRefRecord,
    reconcile_cluster,
    upsert_canonical_match,
    upsert_club_team,
)
from identity.views import (
    ALL_TRINO_VIEWS,
    apply_trino_views_duckdb,
    render_trino_views_sql,
    verify_trino_views_invariants,
)


def test_review_queue_cli_export_import_idempotent_and_d_tier_non_blocking(tmp_path: Path):
    db = tmp_path / "review.duckdb"
    q_csv = tmp_path / "queue.csv"
    backup_dir = tmp_path / "backup"

    k1 = SourceRefKey("sofascore", "player_id", "global", "1")
    k2 = SourceRefKey("fotmob", "player_id", "global", "2")
    k3 = SourceRefKey("whoscored", "player_id", "global", "3")
    k4 = SourceRefKey("espn", "player_id", "global", "4")

    with IdentityStore(db, circuit_breaker_max_merge_share=1.0) as store:
        reconcile_cluster(store, "r1", EntityType.PLAYER, [SourceRefRecord(k1, EntityType.PLAYER, "A")])
        reconcile_cluster(store, "r1", EntityType.PLAYER, [SourceRefRecord(k2, EntityType.PLAYER, "A")])
        reconcile_cluster(store, "r1", EntityType.PLAYER, [SourceRefRecord(k3, EntityType.PLAYER, "B")])
        reconcile_cluster(store, "r1", EntityType.PLAYER, [SourceRefRecord(k4, EntityType.PLAYER, "C", confidence_tier="D", is_provisional=True)], is_provisional=True)

        rev_link = store.add_review_item(queue="player", entity_type=EntityType.PLAYER, reason_code="grey", run_id="r1", priority=90, left_ref=k1.as_token(), right_ref=k2.as_token())
        rev_unlink = store.add_review_item(queue="player", entity_type=EntityType.PLAYER, reason_code="homonym", run_id="r1", priority=80, left_ref=k1.as_token(), right_ref=k3.as_token())
        rev_d = store.add_review_item(queue="player", entity_type=EntityType.PLAYER, reason_code="tier_d", run_id="r1", priority=10, left_ref=k4.as_token(), right_ref=k3.as_token())

        assert export_review_queue_csv(store, q_csv) == 3

    # Fill link & unlink decisions, leave D-tier blank (non-blocking)
    with q_csv.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
        fieldnames = list(rows[0].keys())
    for r in rows:
        if r["review_item_id"] == rev_link:
            r["resolution_status"] = "resolved_link"
            r["reviewer"] = "owner"
            r["resolution_note"] = "same player"
        elif r["review_item_id"] == rev_unlink:
            r["resolution_status"] = "resolved_unlink"
            r["reviewer"] = "owner"
            r["resolution_note"] = "different"
    with q_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    with IdentityStore(db, circuit_breaker_max_merge_share=1.0) as store:
        imp1 = import_review_decisions_csv(store, q_csv, backup_dir=backup_dir)
        assert imp1.resolved_count == 2
        assert imp1.skipped_blank == 1
        assert imp1.overrides_applied == 2
        assert imp1.backup_manifest_path is not None

        # k1 and k2 now resolve to the same live ID; k4 (D-tier) stays separate
        e1 = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '1'").fetchone()[0]
        e2 = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '2'").fetchone()[0]
        e4 = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '4'").fetchone()[0]
        assert e1 == e2
        assert e4 != e1
        assert store.con.execute("SELECT status FROM review_item WHERE review_item_id = ?", [rev_d]).fetchone()[0] == "open"

        # Re-importing same CSV is idempotent (0 newly resolved, never overwrites)
        imp2 = import_review_decisions_csv(store, q_csv)
        assert imp2.resolved_count == 0
        assert imp2.skipped_already_resolved == 2
        assert imp2.skipped_blank == 1

    # Smoke-test CLI entrypoint
    assert cli_main(["export-queue", "--db", str(db), "--out", str(tmp_path / "cli_out.csv")]) == 0


def test_monitoring_report_alerts_source_health_and_reep_discrepancy():
    k_ss = SourceRefKey("sofascore", "player_id", "global", "10")
    k_fm = SourceRefKey("fotmob", "player_id", "global", "20")
    k_ws = SourceRefKey("whoscored", "player_id", "global", "30")

    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        reconcile_cluster(
            store, "run_mon", EntityType.PLAYER,
            [SourceRefRecord(k_ss, EntityType.PLAYER), SourceRefRecord(k_fm, EntityType.PLAYER)],
        )
        reconcile_cluster(
            store, "run_mon", EntityType.PLAYER,
            [SourceRefRecord(k_ws, EntityType.PLAYER, confidence_tier="D")],
        )
        # Reep agrees on (ss:10, fm:20) and disagrees on (fm:20, ws:30) -> 50% discrepancy on 2 comparable pairs
        store.con.execute(
            """
            INSERT INTO ref_reep_bridge (
                release_id, reep_id, provider, namespace, external_id,
                entity_type, canonical_name, gender, country, raw_sha256, loaded_at
            ) VALUES
                ('2026-12-18.1', 'rp_1', 'sofascore', 'id', '10', 'player', 'X', 'male', 'ENG', 'abc', TIMESTAMP '2026-12-26 00:00:00'),
                ('2026-12-18.1', 'rp_1', 'fotmob', 'id', '20', 'player', 'X', 'male', 'ENG', 'abc', TIMESTAMP '2026-12-26 00:00:00'),
                ('2026-12-18.1', 'rp_1', 'whoscored', 'id', '30', 'player', 'X', 'male', 'ENG', 'abc', TIMESTAMP '2026-12-26 00:00:00'),
                ('2026-12-10.1', 'rp_1', 'sofascore', 'id', '10', 'player', 'X', 'male', 'ENG', 'old', TIMESTAMP '2026-12-10 00:00:00'),
                ('2026-12-10.1', 'rp_1', 'fotmob', 'id', '20', 'player', 'X', 'male', 'ENG', 'old', TIMESTAMP '2026-12-10 00:00:00')
            """
        )
        for i in range(251):
            store.add_review_item(queue="player", entity_type=EntityType.PLAYER, reason_code="grey", run_id="run_mon", left_ref=f"l{i}")

        report = compute_monitoring_report(store, run_id="run_mon", pre_existing_active_entities=100)
        assert report["review_queue"]["growth_alert_triggered"] is True
        assert report["review_queue"]["new_in_run"] == 251
        assert report["source_health"]["sofascore"]["unresolved_share"] == 0.0
        assert report["source_health"]["whoscored"]["unresolved_share"] == 1.0
        assert report["source_health"]["whoscored"]["tier_d_refs"] == 1
        assert report["reep_discrepancy"]["release_id"] == "2026-12-18.1"
        assert report["reep_discrepancy"]["reep_comparable_pairs"] == 3
        assert report["reep_discrepancy"]["agreed_same_entity"] == 1
        assert report["reep_discrepancy"]["discrepant_different_entity"] == 2


def test_trino_views_render_cleanly_and_verify_current_and_cross_source_views():
    trino_sql = render_trino_views_sql(schema_prefix="iceberg.identity.")
    assert "iceberg.identity.current_source_ref" in trino_sql
    assert "iceberg.identity.v_player_cross_source" in trino_sql
    assert "iceberg.identity.v_match_cross_source" in trino_sql
    assert "silver.xref_" not in trino_sql.lower()
    assert "gold." not in trino_sql.lower()
    for view_name in ALL_TRINO_VIEWS:
        assert f"iceberg.identity.{view_name}" in trino_sql

    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        # Multi-source player (Tier A/B), Tier C player, Tier D player
        reconcile_cluster(
            store, "r1", EntityType.PLAYER,
            [
                SourceRefRecord(SourceRefKey("sofascore", "player_id", "global", "10"), EntityType.PLAYER, "Bukayo Saka", gender="male", country_code="ENG", confidence_tier="A"),
                SourceRefRecord(SourceRefKey("fotmob", "player_id", "global", "20"), EntityType.PLAYER, "Bukayo Saka", gender="male", country_code="ENG", confidence_tier="B"),
                SourceRefRecord(SourceRefKey("espn", "athlete_id", "global", "777"), EntityType.PLAYER, "Bukayo Saka", gender="male", country_code="ENG", confidence_tier="B"),
                SourceRefRecord(SourceRefKey("transfermarkt", "player_id", "global", "30"), EntityType.PLAYER, "Bukayo Saka", gender="male", country_code="ENG", confidence_tier="C"),
            ],
        )
        reconcile_cluster(
            store, "r1", EntityType.PLAYER,
            [SourceRefRecord(SourceRefKey("whoscored", "player_id", "global", "40"), EntityType.PLAYER, "Grey Player", confidence_tier="D", is_provisional=True)],
            is_provisional=True,
        )
        # Competition + teams + match across 2 sources
        c_eid, _ = reconcile_cluster(store, "r1", EntityType.COMPETITION, [SourceRefRecord(SourceRefKey("sofascore", "competition_id", "global", "17"), EntityType.COMPETITION, "Premier League")])
        h_eid, _ = reconcile_cluster(store, "r1", EntityType.TEAM, [SourceRefRecord(SourceRefKey("sofascore", "team_id", "global", "42"), EntityType.TEAM, "Arsenal")])
        a_eid, _ = reconcile_cluster(store, "r1", EntityType.TEAM, [SourceRefRecord(SourceRefKey("sofascore", "team_id", "global", "35"), EntityType.TEAM, "Liverpool")])
        upsert_club_team(store, team_entity_id=h_eid, club_entity_id=None, team_kind="first", gender="male", age_group="senior", country_code="ENG", display_name="Arsenal", confirmed_match_signatures=5)
        upsert_club_team(store, team_entity_id=a_eid, club_entity_id=None, team_kind="first", gender="male", age_group="senior", country_code="ENG", display_name="Liverpool", confirmed_match_signatures=5)
        m_eid, _ = reconcile_cluster(
            store, "r1", EntityType.MATCH,
            [
                SourceRefRecord(SourceRefKey("sofascore", "match_id", "global", "1001"), EntityType.MATCH, "Arsenal - Liverpool"),
                SourceRefRecord(SourceRefKey("fotmob", "match_id", "global", "2002"), EntityType.MATCH, "Arsenal - Liverpool"),
                SourceRefRecord(SourceRefKey("whoscored", "game_id", "global", "3003"), EntityType.MATCH, "Arsenal - Liverpool"),
                SourceRefRecord(SourceRefKey("espn", "event_id", "eng.1:2025", "4004"), EntityType.MATCH, "Arsenal - Liverpool"),
            ],
        )
        upsert_canonical_match(
            store, match_entity_id=m_eid, competition_entity_id=c_eid, season_entity_id=None, phase_entity_id=None,
            home_team_entity_id=h_eid, away_team_entity_id=a_eid, match_date_utc="2026-12-20", kickoff_utc="2026-12-20T16:30:00",
            home_score_regular=2, away_score_regular=2, home_score_extra_time=None, away_score_extra_time=None,
            home_score_penalties=None, away_score_penalties=None, match_status="completed", is_neutral_venue=False,
            stratum="top_leagues", edge_case_tags=[], confidence_tier="A", created_run_id="r1",
        )

        apply_trino_views_duckdb(store.con)
        inv = verify_trino_views_invariants(store.con)
        assert inv["all_ok"] is True
        assert inv["strict_leaks"] == 0

        # Strict view hides Tier C & D
        total_player_refs = store.con.execute("SELECT COUNT(*) FROM current_source_ref WHERE entity_type = 'player'").fetchone()[0]
        strict_player_refs = store.con.execute("SELECT COUNT(*) FROM current_source_ref_strict WHERE entity_type = 'player'").fetchone()[0]
        assert total_player_refs == 5
        assert strict_player_refs == 3

        # Cross-source verification views (including espn athlete_id/event_id and whoscored game_id)
        p_row = store.con.execute(
            """
            SELECT canonical_name, source_count, sofascore_player_id, fotmob_player_id, espn_player_id, transfermarkt_player_id
            FROM v_player_cross_source
            WHERE canonical_name = 'Bukayo Saka'
            """
        ).fetchone()
        assert p_row == ("Bukayo Saka", 4, "10", "20", "777", "30")

        m_row = store.con.execute(
            """
            SELECT competition_name, home_team_name, away_team_name, source_count,
                   sofascore_match_id, fotmob_match_id, whoscored_match_id, espn_match_id
            FROM v_match_cross_source
            """
        ).fetchone()
        assert m_row == ("Premier League", "Arsenal", "Liverpool", 4, "1001", "2002", "3003", "4004")
