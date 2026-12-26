"""Real SqlCatalog unit tests for IdentityIcebergWriter reusing PyIcebergBronzeWriter (P4b #2888)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from identity.ids import EntityType, SourceRefKey
from identity.lifecycle import merge_keep_older, split_off_keys
from identity.schemas import IDENTITY_TABLES
from identity.snapshot import InputSliceManifest, build_table_slice_entry
from identity.store import (
    IdentityStore,
    SourceRefRecord,
    reconcile_cluster,
    upsert_canonical_match,
    upsert_club_team,
    upsert_season_phase,
)
from identity.writer import IdentityIcebergWriter
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter


def _make_writer(tmp_path: Path) -> tuple[IdentityIcebergWriter, SqlCatalog]:
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "test_identity",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    bronze = PyIcebergBronzeWriter(catalog_factory=factory)
    return IdentityIcebergWriter(bronze, database="identity"), factory()


def _snapshot_ids(catalog: SqlCatalog) -> dict[str, int | None]:
    out: dict[str, int | None] = {}
    for t in IDENTITY_TABLES:
        tbl = catalog.load_table(f"identity.{t}")
        snap = tbl.current_snapshot()
        out[t] = int(snap.snapshot_id) if snap is not None else None
    return out


def _input_manifest(run_id: str, keys: list[str], snap: str = "100") -> InputSliceManifest:
    return InputSliceManifest(
        identity_version="v1",
        run_id=run_id,
        policy_version="2026-12-26.1",
        algorithm_version="identity-p4b-0.1.0",
        created_at=datetime.now(timezone.utc).isoformat(),
        tables={
            "sofascore_matches": build_table_slice_entry("sofascore_matches", keys, snapshot_id=snap),
        },
    )


def test_pyiceberg_publish_zero_snapshots_on_replay_and_hydrate_roundtrip(tmp_path: Path):
    writer, catalog = _make_writer(tmp_path)

    k_ss = SourceRefKey("sofascore", "player_id", "global", "1")
    k_fm = SourceRefKey("fotmob", "player_id", "global", "2")
    k_m = SourceRefKey("sofascore", "match_id", "global", "900")
    k_t = SourceRefKey("sofascore", "team_id", "global", "50")
    k_c = SourceRefKey("sofascore", "competition_id", "global", "17")
    k_s = SourceRefKey("sofascore", "season_id", "global", "2025")
    k_p = SourceRefKey("sofascore", "season_phase_id", "global", "2025:full")

    with IdentityStore(tmp_path / "state.duckdb", circuit_breaker_max_merge_share=1.0) as store:
        reconcile_cluster(
            store, "r1", EntityType.PLAYER,
            [SourceRefRecord(k_ss, EntityType.PLAYER, "Alice"), SourceRefRecord(k_fm, EntityType.PLAYER, "Alice")],
        )
        m_eid, _ = reconcile_cluster(store, "r1", EntityType.MATCH, [SourceRefRecord(k_m, EntityType.MATCH, "Match 1")])
        t_eid, _ = reconcile_cluster(store, "r1", EntityType.TEAM, [SourceRefRecord(k_t, EntityType.TEAM, "Team A")])
        c_eid, _ = reconcile_cluster(store, "r1", EntityType.COMPETITION, [SourceRefRecord(k_c, EntityType.COMPETITION, "League")])
        s_eid, _ = reconcile_cluster(store, "r1", EntityType.SEASON, [SourceRefRecord(k_s, EntityType.SEASON, "2025-26")])
        p_eid, _ = reconcile_cluster(store, "r1", EntityType.SEASON_PHASE, [SourceRefRecord(k_p, EntityType.SEASON_PHASE, "full")])

        upsert_club_team(
            store,
            team_entity_id=t_eid,
            club_entity_id=None,
            team_kind="first",
            gender="male",
            age_group="senior",
            country_code="ENG",
            display_name="Team A",
            confirmed_match_signatures=3,
        )
        upsert_season_phase(
            store,
            phase_entity_id=p_eid,
            season_entity_id=s_eid,
            competition_entity_id=c_eid,
            canonical_season_key="2025-26",
            season_format="split_year",
            phase_name="full",
        )
        upsert_canonical_match(
            store,
            match_entity_id=m_eid,
            competition_entity_id=c_eid,
            season_entity_id=s_eid,
            phase_entity_id=p_eid,
            home_team_entity_id=t_eid,
            away_team_entity_id=None,
            match_date_utc="2026-12-20",
            kickoff_utc="2026-12-20T15:00:00",
            home_score_regular=2,
            away_score_regular=1,
            home_score_extra_time=None,
            away_score_extra_time=None,
            home_score_penalties=None,
            away_score_penalties=None,
            match_status="completed",
            is_neutral_venue=False,
            stratum="top_leagues",
            edge_case_tags=[],
            confidence_tier="A",
            created_run_id="r1",
        )
        rev_id = store.add_review_item(queue="player", entity_type=EntityType.PLAYER, reason_code="grey", run_id="r1")
        store.con.execute(
            """
            INSERT INTO ref_reep_bridge (
                release_id, reep_id, provider, namespace, external_id,
                entity_type, canonical_name, gender, country, raw_sha256, loaded_at
            ) VALUES (
                '2026-12-18.1', 'rp_1', 'sofascore', 'id', '1',
                'player', 'Alice', 'female', 'ENG', 'sha1', TIMESTAMP '2026-12-26 00:00:00'
            )
            """
        )

        # Initial publish
        m1 = _input_manifest("r1", ["900"], snap="100")
        pub1 = writer.publish_store(store, run_id="r1", identity_version="v1", input_manifest=m1)
        assert pub1.manifest_published is True
        assert pub1.snapshots_created > 0
        snaps1 = _snapshot_ids(catalog)
        assert snaps1["identity_manifest"] is not None

        # Exact replay -> ZERO rows written and ZERO new Iceberg snapshots across ALL 14 tables
        pub2 = writer.publish_store(store, run_id="r2", identity_version="v2", input_manifest=m1)
        assert pub2.manifest_published is False
        assert pub2.snapshots_created == 0
        assert pub2.total_rows_written == 0
        assert _snapshot_ids(catalog) == snaps1

        # Incremental mutation: resolve review item + update match score + merge + split
        store.resolve_review_item(rev_id, resolution_status="dismissed", reviewer="owner", note="ok")
        upsert_canonical_match(
            store,
            match_entity_id=m_eid,
            competition_entity_id=c_eid,
            season_entity_id=s_eid,
            phase_entity_id=p_eid,
            home_team_entity_id=t_eid,
            away_team_entity_id=None,
            match_date_utc="2026-12-20",
            kickoff_utc="2026-12-20T15:00:00",
            home_score_regular=3,
            away_score_regular=1,
            home_score_extra_time=None,
            away_score_extra_time=None,
            home_score_penalties=None,
            away_score_penalties=None,
            match_status="completed",
            is_neutral_venue=False,
            stratum="top_leagues",
            edge_case_tags=[],
            confidence_tier="A",
            created_run_id="r1",
        )
        p_eid_orig = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '1'").fetchone()[0]
        split_off_keys(store, "r3", p_eid_orig, [k_fm], reason="distinct_people")
        e_a = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '1'").fetchone()[0]
        e_b, _ = reconcile_cluster(
            store, "r3", EntityType.PLAYER,
            [SourceRefRecord(SourceRefKey("espn", "player_id", "global", "99"), EntityType.PLAYER, "Alice")],
        )
        merge_keep_older(store, "r3", e_a, e_b, bypass_circuit_breaker=True)

        m3 = _input_manifest("r3", ["900", "901"], snap="101")
        pub3 = writer.publish_store(store, run_id="r3", identity_version="v3", input_manifest=m3)
        assert pub3.manifest_published is True
        assert pub3.table_results["review_item"].committed is True
        assert pub3.table_results["canonical_match"].committed is True
        assert pub3.table_results["redirect"].committed is True
        assert pub3.table_results["club_team"].skipped_idempotent is True
        assert pub3.table_results["season_phase"].skipped_idempotent is True
        assert pub3.table_results["ref_reep_bridge"].skipped_idempotent is True

        # New immutable Reep release -> appends strictly the new release partition
        store.con.execute(
            """
            INSERT INTO ref_reep_bridge (
                release_id, reep_id, provider, namespace, external_id,
                entity_type, canonical_name, gender, country, raw_sha256, loaded_at
            ) VALUES (
                '2026-12-26.1', 'rp_2', 'fotmob', 'id', '2',
                'player', 'Bob', 'male', 'ENG', 'sha2', TIMESTAMP '2026-12-26 12:00:00'
            )
            """
        )
        m4 = _input_manifest("r4", ["900", "901"], snap="101")
        pub4 = writer.publish_store(store, run_id="r4", identity_version="v4", input_manifest=m4)
        assert pub4.table_results["ref_reep_bridge"].committed is True
        assert pub4.table_results["ref_reep_bridge"].rows_written == 1

        # Partial/mismatched immutable partition count -> MUST fail closed (CompletenessGuardError)
        store.con.execute(
            """
            INSERT INTO ref_reep_bridge (
                release_id, reep_id, provider, namespace, external_id,
                entity_type, canonical_name, gender, country, raw_sha256, loaded_at
            ) VALUES (
                '2026-12-26.1', 'rp_3', 'espn', 'id', '3',
                'player', 'Carol', 'female', 'ENG', 'sha3', TIMESTAMP '2026-12-26 12:00:00'
            )
            """
        )
        from scrapers.base.pyiceberg_writer import CompletenessGuardError

        with pytest.raises(CompletenessGuardError, match="partial or mismatched"):
            writer.publish_store(store, run_id="r5_partial", identity_version="v5", input_manifest=m4)
        # Clean up the synthetic extra row so downstream hydrate assertion stays exact
        store.con.execute("DELETE FROM ref_reep_bridge WHERE reep_id = 'rp_3'")

        expected_counts = {
            t: int(store.con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
            for t in IDENTITY_TABLES
        }

    # Hydrate into a brand-new empty DuckDB store and verify exact parity
    with IdentityStore(tmp_path / "hydrated.duckdb") as hydrated:
        counts = writer.hydrate_store(hydrated)
        assert counts == expected_counts
        assert hydrated.con.execute("SELECT home_score_regular FROM canonical_match").fetchone()[0] == 3
        assert hydrated.con.execute("SELECT status FROM review_item WHERE review_item_id = ?", [rev_id]).fetchone()[0] == "dismissed"
        assert hydrated.con.execute("SELECT COUNT(*) FROM redirect").fetchone()[0] == 1

    # Empty DuckDB store must NOT silently publish over non-empty Iceberg tables.
    from scrapers.base.pyiceberg_writer import CompletenessGuardError

    with IdentityStore(tmp_path / "empty_bad.duckdb") as empty_st:
        with pytest.raises(CompletenessGuardError):
            writer.publish_store(empty_st, run_id="r_empty", identity_version="v_empty")
