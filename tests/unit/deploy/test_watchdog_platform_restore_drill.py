"""Behavioral unit tests for deploy/watchdog platform restore drill helpers and script."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WATCHDOG_DIR = ROOT / "deploy" / "watchdog"
if str(WATCHDOG_DIR) not in sys.path:
    sys.path.insert(0, str(WATCHDOG_DIR))

import platform_restore_verify_table as prvt  # noqa: E402


class _FakeArrowTable:
    def __init__(self, num_rows):
        self.num_rows = num_rows


class _FakeScan:
    def __init__(self, num_rows):
        self._num_rows = num_rows

    def to_arrow(self):
        return _FakeArrowTable(self._num_rows)


class _FakeStaticTable:
    def __init__(self, snap_id, fields, num_rows):
        self._snap_id = snap_id
        self._fields = fields
        self._num_rows = num_rows
        self.io = None

    @classmethod
    def make_cls(cls, snap_id, fields, num_rows):
        class _Bound:
            @classmethod
            def from_metadata(klass, path, properties=None):
                assert path.endswith("saved.metadata.json")
                return cls(snap_id, fields, num_rows)

        return _Bound

    def current_snapshot(self):
        if self._snap_id is None:
            return None
        return SimpleNamespace(snapshot_id=self._snap_id)

    def schema(self):
        return SimpleNamespace(fields=self._fields)

    def scan(self, snapshot_id=None, limit=5):
        assert snapshot_id == self._snap_id
        assert limit == 5
        return _FakeScan(self._num_rows)


def _fake_io(props):
    return {"props": props}


def test_verify_metadata_passes() -> None:
    meta = json.dumps({"current-snapshot-id": 42, "snapshots": []})
    cls = _FakeStaticTable.make_cls(42, ["col_a", "col_b"], 5)
    out = prvt.verify_metadata(
        meta,
        42,
        "silver.test_tbl",
        props={"s3.endpoint": "http://seaweedfs:8333"},
        static_table_cls=cls,
        file_io_cls=_fake_io,
    )
    assert out == {
        "ok": True,
        "table": "silver.test_tbl",
        "snapshot_id": 42,
        "fields": 2,
        "sample_rows": 5,
    }


def test_verify_metadata_rejects_snapshot_mismatch_and_zero_rows() -> None:
    meta = json.dumps({"current-snapshot-id": 42, "snapshots": []})
    cls_bad_snap = _FakeStaticTable.make_cls(99, ["col_a"], 3)
    with pytest.raises(ValueError, match="loaded snapshot mismatch"):
        prvt.verify_metadata(
            meta,
            42,
            "silver.test_tbl",
            props={"s3.endpoint": "http://seaweedfs:8333"},
            static_table_cls=cls_bad_snap,
            file_io_cls=_fake_io,
        )

    cls_empty = _FakeStaticTable.make_cls(42, ["col_a"], 0)
    with pytest.raises(ValueError, match="zero rows"):
        prvt.verify_metadata(
            meta,
            42,
            "silver.test_tbl",
            props={"s3.endpoint": "http://seaweedfs:8333"},
            static_table_cls=cls_empty,
            file_io_cls=_fake_io,
        )


def test_restore_drill_dry_run(tmp_path) -> None:
    dest = tmp_path / "platform"
    key_dir = tmp_path / "keys"
    res = subprocess.run(
        [str(WATCHDOG_DIR / "platform_restore_drill.sh"), "--dry-run"],
        env={
            **os.environ,
            "PLATFORM_BACKUP_DEST": str(dest),
            "PLATFORM_BACKUP_KEY_DIR": str(key_dir),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0
    assert not dest.exists()
    for step in (
        "manifest_and_key",
        "pg_restore",
        "lakekeeper_boot",
        "iceberg_readback",
        "filer_unpack",
    ):
        assert step in res.stdout
