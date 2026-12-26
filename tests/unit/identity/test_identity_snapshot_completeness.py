"""Tests for input slice manifest, completeness guard, and rebuild lock checks."""

from __future__ import annotations

from pathlib import Path

import pytest

from identity.snapshot import (
    InputCompletenessError,
    InputSliceManifest,
    SilverRebuildInProgressError,
    build_table_slice_entry,
    check_silver_rebuild_lock,
    record_manifest,
    save_manifest_json,
    verify_input_completeness,
)
from identity.store import IdentityStore


def test_shrunk_silver_table_stops_pipeline():
    prev = {
        "sofascore_matches": build_table_slice_entry(
            "sofascore_matches", [str(i) for i in range(100)], snapshot_id="snap1"
        ),
        "fotmob_matches": build_table_slice_entry(
            "fotmob_matches", [str(i) for i in range(50)], snapshot_id="snap2"
        ),
    }
    # 3% drop allowed
    ok_curr = {
        "sofascore_matches": build_table_slice_entry(
            "sofascore_matches", [str(i) for i in range(97)], snapshot_id="snap3"
        ),
        "fotmob_matches": build_table_slice_entry(
            "fotmob_matches", [str(i) for i in range(50)], snapshot_id="snap4"
        ),
    }
    verify_input_completeness(prev, ok_curr, max_drop_share=0.05)

    # 20% drop -> must stop!
    bad_curr = {
        "sofascore_matches": build_table_slice_entry(
            "sofascore_matches", [str(i) for i in range(80)], snapshot_id="snap5"
        ),
        "fotmob_matches": build_table_slice_entry(
            "fotmob_matches", [str(i) for i in range(50)], snapshot_id="snap4"
        ),
    }
    with pytest.raises(InputCompletenessError, match="sofascore_matches"):
        verify_input_completeness(prev, bad_curr, max_drop_share=0.05)

    # Dropped to 0 -> must stop!
    empty_curr = {
        "sofascore_matches": build_table_slice_entry("sofascore_matches", [], snapshot_id="snap6"),
        "fotmob_matches": ok_curr["fotmob_matches"],
    }
    with pytest.raises(InputCompletenessError, match="dropped to 0"):
        verify_input_completeness(prev, empty_curr, max_drop_share=0.05)


def test_silver_rebuild_lock_refuses_read():
    check_silver_rebuild_lock(["sofascore", "fotmob"], {"sofascore": False, "fotmob": False})
    with pytest.raises(SilverRebuildInProgressError, match="fotmob"):
        check_silver_rebuild_lock(["sofascore", "fotmob"], {"sofascore": False, "fotmob": True})


def test_manifest_recording_and_key_hash_determinism(tmp_path: Path):
    e1 = build_table_slice_entry("clubelo_club", ["b", "a", "c"], snapshot_id="100")
    e2 = build_table_slice_entry("clubelo_club", ["c", "b", "a"], snapshot_id="100")
    assert e1.key_hash == e2.key_hash
    manifest = InputSliceManifest(
        identity_version="v0.1",
        run_id="r1",
        policy_version="2026-12-26.1",
        algorithm_version="identity-p0-skeleton-0.1.0",
        created_at="2026-12-26T12:00:00Z",
        tables={"clubelo_club": e1},
    )
    save_manifest_json(manifest, tmp_path / "manifest.json")
    assert (tmp_path / "manifest.json").is_file()

    with IdentityStore(":memory:") as store:
        record_manifest(store.con, manifest)
        cnt = store.con.execute("SELECT COUNT(*) FROM identity_manifest").fetchone()[0]
        assert cnt == 1
