"""Golden-fixture test for Reep v1 CC0 raw manifest verification and replay."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from identity.reep import (
    ReepIntegrityError,
    replay_reep_raw_to_bridge,
    verify_reep_raw_release,
)
from identity.store import IdentityStore

FIXTURE_ROOT = Path(__file__).resolve().parents[2] / "fixtures" / "identity"


def test_reep_sample_replay_is_idempotent_and_never_canonical():
    manifest = verify_reep_raw_release(FIXTURE_ROOT, "reep_sample")
    assert manifest["license"] == "CC0-1.0"
    assert manifest["role"] == "evidence_and_benchmark_only"

    with IdentityStore(":memory:") as store:
        c1 = replay_reep_raw_to_bridge(FIXTURE_ROOT, "reep_sample", store.con)
        c2 = replay_reep_raw_to_bridge(FIXTURE_ROOT, "reep_sample", store.con)
        assert c1 > 0
        assert c1 == c2
        # Verify providers & namespace preserved
        providers = {
            r[0]
            for r in store.con.execute("SELECT DISTINCT provider FROM ref_reep_bridge").fetchall()
        }
        assert providers.issubset({"sofascore", "fotmob", "transfermarkt", "whoscored", "fbref"})
        assert len(providers) >= 4
        # Zero Reep IDs become canonical entity IDs
        assert store.con.execute("SELECT COUNT(*) FROM entity").fetchone()[0] == 0


def test_reep_replay_rejects_tampered_checksum(tmp_path: Path):
    dest = tmp_path / "reep_sample"
    shutil.copytree(FIXTURE_ROOT / "reep_sample", dest)
    # Tamper with bridges.parquet
    (dest / "bridges.parquet").write_bytes((dest / "bridges.parquet").read_bytes() + b"x")
    with IdentityStore(":memory:") as store:
        with pytest.raises(ReepIntegrityError, match="SHA-256 mismatch"):
            replay_reep_raw_to_bridge(tmp_path, "reep_sample", store.con)
