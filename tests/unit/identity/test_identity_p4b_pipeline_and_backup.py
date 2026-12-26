"""End-to-end tests for incremental pipeline, guards, stale handling, lock, and full rebuild backup preservation."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from identity.ids import EntityType, SourceRefKey
from identity.lifecycle import apply_manual_override, merge_keep_older
from identity.pipeline import (
    ConcurrentWriterError,
    IncrementalPipelineConfig,
    MaintenanceWindowError,
    SingleWriterLock,
    check_maintenance_window,
    run_incremental_pipeline,
)
from identity.review_cli import (
    HumanBackupIntegrityError,
    export_human_decisions_archive,
    restore_human_decisions_archive,
    verify_human_decisions_archive,
)
from identity.snapshot import (
    InputCompletenessError,
    InputSliceManifest,
    SilverRebuildInProgressError,
    build_table_slice_entry,
)
from identity.store import (
    CircuitBreakerTripped,
    IdentityStore,
    SourceRefRecord,
    reconcile_cluster,
)
from identity.writer import IdentityIcebergWriter
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter


def _make_iceberg_writer(tmp_path: Path) -> IdentityIcebergWriter:
    warehouse = tmp_path / "ice_wh"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "ice_cat.db"

    def factory():
        return SqlCatalog(
            "test_pipe",
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    return IdentityIcebergWriter(PyIcebergBronzeWriter(catalog_factory=factory), database="identity")


def _make_manifest(run_id: str, ver: str, match_ids: list[str], snap: str) -> InputSliceManifest:
    return InputSliceManifest(
        identity_version=ver,
        run_id=run_id,
        policy_version="2026-12-26.1",
        algorithm_version="identity-p4b-0.1.0",
        created_at=datetime.now(timezone.utc).isoformat(),
        tables={
            "sofascore_matches": build_table_slice_entry("sofascore_matches", match_ids, snapshot_id=snap),
        },
    )


def _cfg(tmp_path: Path) -> IncrementalPipelineConfig:
    return IncrementalPipelineConfig(
        state_db_path=tmp_path / "state" / "identity.duckdb",
        spill_dir=tmp_path / "spill",
        human_backup_dir=tmp_path / "human_backup",
        monitoring_out_path=tmp_path / "monitoring.json",
        max_row_drop_share=0.05,
        max_existing_merge_share=0.005,
    )


def test_incremental_pipeline_zero_diff_replay_and_stale_reactivate(tmp_path: Path):
    cfg = _cfg(tmp_path)
    ice = _make_iceberg_writer(tmp_path)
    ids = [str(i) for i in range(1, 21)]
    m1 = _make_manifest("r1", "v1", ids, "10")

    def resolve_keys(keys_list):
        def _fn(store: IdentityStore, run_id: str):
            for sid in keys_list:
                reconcile_cluster(
                    store,
                    run_id,
                    EntityType.PLAYER,
                    [SourceRefRecord(SourceRefKey("sofascore", "player_id", "global", sid), EntityType.PLAYER, f"P{sid}")],
                )
        return _fn

    res1 = run_incremental_pipeline(
        cfg,
        run_id="r1",
        identity_version="v1",
        input_manifest=m1,
        resolve_fn=resolve_keys(ids),
        covered_namespaces_keys={("sofascore", "player_id", "global"): set(ids)},
        iceberg_writer=ice,
    )
    assert res1.zero_diff is False
    assert res1.publish_summary is not None and res1.publish_summary.snapshots_created > 0
    assert res1.view_invariants["all_ok"] is True

    # Identical 2nd run -> exact 0 DuckDB changes AND 0 Iceberg snapshots
    res2 = run_incremental_pipeline(
        cfg,
        run_id="r2",
        identity_version="v2",
        input_manifest=m1,
        resolve_fn=resolve_keys(ids),
        covered_namespaces_keys={("sofascore", "player_id", "global"): set(ids)},
        iceberg_writer=ice,
    )
    assert res2.zero_diff is True
    assert res2.store_diff == {}
    assert res2.publish_summary is not None
    assert res2.publish_summary.snapshots_created == 0
    assert res2.publish_summary.total_rows_written == 0
    assert res2.publish_summary.manifest_published is False

    # Drop 1 of 20 (5% <= threshold) -> marks source_id '20' stale without deleting entity
    ids_19 = ids[:-1]
    m3 = _make_manifest("r3", "v3", ids_19, "11")
    with IdentityStore(cfg.state_db_path) as st_before:
        orig_eid_20 = st_before.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = '20'"
        ).fetchone()[0]

    res3 = run_incremental_pipeline(
        cfg,
        run_id="r3",
        identity_version="v3",
        input_manifest=m3,
        resolve_fn=resolve_keys(ids_19),
        covered_namespaces_keys={("sofascore", "player_id", "global"): set(ids_19)},
        iceberg_writer=ice,
    )
    assert res3.staled_missing_refs == 1
    with IdentityStore(cfg.state_db_path) as st_after:
        assert st_after.con.execute("SELECT COUNT(*) FROM entity").fetchone()[0] == 20
        assert st_after.con.execute("SELECT COUNT(*) FROM source_ref_current WHERE source_id = '20'").fetchone()[0] == 0

    # Reappear '20' -> reactivates to the exact same entity_id
    m4 = _make_manifest("r4", "v4", ids, "12")
    run_incremental_pipeline(
        cfg,
        run_id="r4",
        identity_version="v4",
        input_manifest=m4,
        resolve_fn=resolve_keys(ids),
        covered_namespaces_keys={("sofascore", "player_id", "global"): set(ids)},
        iceberg_writer=ice,
    )
    with IdentityStore(cfg.state_db_path) as st_react:
        eid_20_now = st_react.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = '20'"
        ).fetchone()[0]
        assert eid_20_now == orig_eid_20


def test_pipeline_blocks_shrink_rebuild_lock_window_concurrent_lock_and_breaker(tmp_path: Path):
    cfg = _cfg(tmp_path)
    ice = _make_iceberg_writer(tmp_path)
    ids = [str(i) for i in range(1, 21)]

    def init_fn(store: IdentityStore, run_id: str):
        for sid in ids:
            src = "sofascore" if int(sid) % 2 == 0 else "fotmob"
            reconcile_cluster(store, run_id, EntityType.PLAYER, [SourceRefRecord(SourceRefKey(src, "player_id", "global", sid), EntityType.PLAYER)])

    run_incremental_pipeline(
        cfg, run_id="r1", identity_version="v1", input_manifest=_make_manifest("r1", "v1", ids, "1"),
        resolve_fn=init_fn, iceberg_writer=ice,
    )

    # 1. Input table shrank 20 -> 10 (50% > 5%) -> refused before any mutation
    with pytest.raises(InputCompletenessError):
        run_incremental_pipeline(
            cfg, run_id="r_shrink", identity_version="v_bad",
            input_manifest=_make_manifest("r_shrink", "v_bad", ids[:10], "2"),
            resolve_fn=lambda s, r: None, iceberg_writer=ice,
        )

    # 2. Active Silver rebuild lock -> refused
    with pytest.raises(SilverRebuildInProgressError, match="fotmob"):
        run_incremental_pipeline(
            cfg, run_id="r_busy", identity_version="v_busy",
            input_manifest=_make_manifest("r_busy", "v_busy", ids, "2"),
            resolve_fn=lambda s, r: None,
            covered_sources=("sofascore", "fotmob"),
            active_silver_rebuilds={"sofascore": False, "fotmob": True},
        )

    # 3. Maintenance window check
    with pytest.raises(MaintenanceWindowError):
        check_maintenance_window(datetime(2026, 12, 27, 3, 0, tzinfo=timezone.utc))
    check_maintenance_window(datetime(2026, 12, 27, 8, 0, tzinfo=timezone.utc))

    # 4. Concurrent SingleWriterLock -> refused
    lock_file = cfg.state_db_path.with_suffix(".writer.lock")
    with SingleWriterLock(lock_file):
        with pytest.raises(ConcurrentWriterError):
            run_incremental_pipeline(
                cfg, run_id="r_lock", identity_version="v_lock",
                input_manifest=_make_manifest("r_lock", "v_lock", ids, "2"),
                resolve_fn=lambda s, r: None,
            )

    # 5. Circuit breaker trip discards staging DB and leaves Iceberg/live DB untouched
    def bad_merge(store: IdentityStore, run_id: str):
        e_a = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '1'").fetchone()[0]
        e_b = store.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '2'").fetchone()[0]
        merge_keep_older(store, run_id, e_a, e_b, bypass_circuit_breaker=True)

    with pytest.raises(CircuitBreakerTripped):
        run_incremental_pipeline(
            cfg, run_id="r_cb", identity_version="v_cb",
            input_manifest=_make_manifest("r_cb", "v_cb", ids, "2"),
            resolve_fn=bad_merge, iceberg_writer=ice,
        )
    with IdentityStore(cfg.state_db_path) as st:
        assert st.con.execute("SELECT COUNT(*) FROM redirect").fetchone()[0] == 0
    assert ice.read_latest_input_manifest()["sofascore_matches"].snapshot_id == "1"


def test_full_rebuild_preserves_all_human_decisions_and_detects_tampering(tmp_path: Path):
    backup_dir = tmp_path / "human_archive"
    k1 = SourceRefKey("sofascore", "player_id", "global", "1")
    k2 = SourceRefKey("fotmob", "player_id", "global", "2")
    k3 = SourceRefKey("whoscored", "player_id", "global", "3")
    k4 = SourceRefKey("espn", "player_id", "global", "4")

    with IdentityStore(tmp_path / "orig.duckdb", circuit_breaker_max_merge_share=1.0) as orig:
        eid_12, _ = reconcile_cluster(
            orig, "init", EntityType.PLAYER,
            [SourceRefRecord(k1, EntityType.PLAYER), SourceRefRecord(k2, EntityType.PLAYER)],
            bypass_circuit_breaker=True,
        )
        eid_3, _ = reconcile_cluster(
            orig, "init", EntityType.PLAYER,
            [SourceRefRecord(k3, EntityType.PLAYER, confidence_tier="D", is_provisional=True)],
            is_provisional=True,
        )
        reconcile_cluster(
            orig, "init", EntityType.PLAYER,
            [SourceRefRecord(k4, EntityType.PLAYER)],
        )
        apply_manual_override(
            orig, action="unlink", entity_type=EntityType.PLAYER, key=k2,
            reason="distinct_brothers", reviewer="owner",
        )
        apply_manual_override(
            orig, action="promote_provisional", entity_type=EntityType.PLAYER,
            target_entity_id=eid_3, reason="confirmed", reviewer="owner",
        )
        rev_resolved = orig.add_review_item(
            queue="player", entity_type=EntityType.PLAYER, reason_code="grey", run_id="init",
            left_ref=k1.as_token(), right_ref=k2.as_token(),
        )
        orig.resolve_review_item(rev_resolved, resolution_status="resolved_unlink", reviewer="owner", note="confirmed")
        rev_open_d = orig.add_review_item(
            queue="player", entity_type=EntityType.PLAYER, reason_code="tier_d_pending", run_id="init",
            left_ref=k3.as_token(), right_ref=k4.as_token(),
        )
        export_human_decisions_archive(orig, backup_dir)

    # Full rebuild from scratch: model wrongly puts k1 & k2 back together!
    with IdentityStore(tmp_path / "rebuilt.duckdb", circuit_breaker_max_merge_share=1.0) as rebuilt:
        reconcile_cluster(
            rebuilt, "rebuild", EntityType.PLAYER,
            [SourceRefRecord(k1, EntityType.PLAYER), SourceRefRecord(k2, EntityType.PLAYER)],
            bypass_circuit_breaker=True,
        )
        reconcile_cluster(
            rebuilt, "rebuild", EntityType.PLAYER,
            [SourceRefRecord(k3, EntityType.PLAYER, confidence_tier="D", is_provisional=True)],
            is_provisional=True,
        )
        restored = restore_human_decisions_archive(rebuilt, backup_dir, apply_overrides=True, run_id="rebuild_restore")
        assert restored["manual_override"] == 2
        assert restored["review_item"] == 2
        assert restored["overrides_reapplied"] >= 1

        # k1 and k2 MUST be separated again after restore!
        e1 = rebuilt.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '1'").fetchone()[0]
        e2 = rebuilt.con.execute("SELECT entity_id FROM source_ref_current WHERE source_id = '2'").fetchone()[0]
        assert e1 != e2

        # Review statuses preserved (open D-tier remains open and blocks nothing).
        st_map = dict(rebuilt.con.execute("SELECT review_item_id, status FROM review_item").fetchall())
        assert st_map[rev_resolved] == "resolved_unlink"
        assert st_map[rev_open_d] == "open"

    # Tampered JSONL backup must fail checksum verification.
    ovr_file = backup_dir / "manual_override.jsonl"
    ovr_file.write_text(ovr_file.read_text(encoding="utf-8") + " \n", encoding="utf-8")
    with pytest.raises(HumanBackupIntegrityError, match="SHA-256 mismatch"):
        verify_human_decisions_archive(backup_dir)

    # Deleting manifest must NOT bypass integrity verification on restore.
    (backup_dir / "human_backup_manifest.json").unlink()
    with IdentityStore(tmp_path / "no_manifest.duckdb") as st_nm:
        with pytest.raises(HumanBackupIntegrityError, match="Missing backup manifest"):
            restore_human_decisions_archive(st_nm, backup_dir)
