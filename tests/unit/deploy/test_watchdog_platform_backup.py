"""Behavioral unit tests for deploy/watchdog platform backup helpers and scripts."""

from __future__ import annotations

import gzip
import io
import json
import os
import subprocess
import sys
import tarfile
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WATCHDOG_DIR = ROOT / "deploy" / "watchdog"
if str(WATCHDOG_DIR) not in sys.path:
    sys.path.insert(0, str(WATCHDOG_DIR))

import platform_backup_metadata as pbm  # noqa: E402


class _NoSuchTableError(Exception):
    pass


_NoSuchTableError.__name__ = "NoSuchTableError"


class _FakeS3:
    def __init__(self, objects, fail_once=None):
        self.objects = dict(objects)
        self.fail_once = set(fail_once or ())
        self.calls = []

    def get_object(self, Bucket, Key):
        self.calls.append((Bucket, Key))
        if (Bucket, Key) in self.fail_once:
            self.fail_once.remove((Bucket, Key))
            err = Exception("missing")
            err.response = {"Error": {"Code": "NoSuchKey"}}
            raise err
        data = self.objects[(Bucket, Key)]
        return {"Body": io.BytesIO(data), "ContentLength": len(data)}


class _FakeCatalog:
    def __init__(self, tables_by_ns, metadata_locations):
        self.tables_by_ns = tables_by_ns
        self.metadata_locations = metadata_locations

    def list_tables(self, namespace):
        return list(self.tables_by_ns.get(namespace, []))

    def load_table(self, identifier):
        loc = self.metadata_locations[tuple(identifier)]
        if isinstance(loc, list):
            val = loc.pop(0) if len(loc) > 1 else loc[0]
        else:
            val = loc
        if val is None:
            raise _NoSuchTableError("gone")
        return SimpleNamespace(metadata_location=val)


def test_bounded_gunzip_round_trip_and_limit() -> None:
    payload = json.dumps({"ok": True, "items": list(range(20))}).encode("utf-8")
    compressed = gzip.compress(payload)
    assert pbm._bounded_gunzip(compressed, max_bytes=len(payload)) == payload
    with pytest.raises(ValueError, match="exceeds"):
        pbm._bounded_gunzip(compressed, max_bytes=len(payload) - 1)


def test_staging_filtering_and_max_snapshots(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(
        pbm,
        "manifest_paths",
        lambda p: [f"s3://football/warehouse/bronze/t1/metadata/{Path(p).name}_m.avro"],
    )
    meta = {
        "current-snapshot-id": 200,
        "snapshots": [
            {
                "snapshot-id": 100,
                "timestamp-ms": 1000,
                "manifest-list": "s3://football/warehouse/bronze/t1/metadata/snap-100.avro",
            },
            {
                "snapshot-id": 200,
                "timestamp-ms": 2000,
                "manifest-list": "s3://football/warehouse/bronze/t1/metadata/snap-200.avro",
            },
        ],
    }
    meta_gz = gzip.compress(json.dumps(meta).encode("utf-8"))
    objects = {
        ("football", "warehouse/bronze/t1/metadata/v2.gz.metadata.json"): meta_gz,
        ("football", "warehouse/bronze/t1/metadata/snap-200.avro"): b"ml-200",
        ("football", "warehouse/bronze/t1/metadata/1_m.avro"): b"manifest-200",
        ("football", "warehouse/bronze/t1/metadata/snap-100.avro"): b"ml-100",
    }
    s3 = _FakeS3(objects)
    catalog = _FakeCatalog(
        tables_by_ns={
            "bronze": [
                ("bronze", "t1"),
                ("bronze", "t1__stg_abc"),
                ("bronze", "t1_stage_1"),
                ("bronze", "t1_tmp_2"),
            ],
            "silver": [],
        },
        metadata_locations={
            ("bronze", "t1"): "s3://football/warehouse/bronze/t1/metadata/v2.gz.metadata.json",
        },
    )
    archive_path = tmp_path / "meta.tar.gz"
    pbm.backup(catalog, archive_path, s3, namespaces=("bronze", "silver"), max_snapshots=1)
    pbm.verify(archive_path)

    with tarfile.open(archive_path, "r:gz") as tf:
        inv = json.load(tf.extractfile("inventory.json"))
    assert [t["identifier"] for t in inv["tables"]] == [["bronze", "t1"]]
    saved_locs = {f["location"] for f in inv["files"]}
    assert "s3://football/warehouse/bronze/t1/metadata/snap-200.avro" in saved_locs
    assert "s3://football/warehouse/bronze/t1/metadata/snap-100.avro" not in saved_locs


def test_nosuchkey_retry_and_out_of_prefix_rejected(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(pbm, "manifest_paths", lambda p: [])
    meta1 = {
        "current-snapshot-id": 1,
        "snapshots": [
            {
                "snapshot-id": 1,
                "manifest-list": "s3://football/warehouse/bronze/t1/metadata/ml1.avro",
            }
        ],
    }
    objects = {
        ("football", "warehouse/bronze/t1/metadata/v2.metadata.json"): json.dumps(meta1).encode(),
        ("football", "warehouse/bronze/t1/metadata/ml1.avro"): b"ml1",
    }
    s3 = _FakeS3(
        objects,
        fail_once={("football", "warehouse/bronze/t1/metadata/v1.metadata.json")},
    )
    catalog = _FakeCatalog(
        tables_by_ns={"bronze": [("bronze", "t1")]},
        metadata_locations={
            ("bronze", "t1"): [
                "s3://football/warehouse/bronze/t1/metadata/v1.metadata.json",
                "s3://football/warehouse/bronze/t1/metadata/v2.metadata.json",
            ]
        },
    )
    archive_path = tmp_path / "retry.tar.gz"
    pbm.backup(catalog, archive_path, s3, namespaces=("bronze",), max_snapshots=1)
    pbm.verify(archive_path)

    bad_meta = {
        "current-snapshot-id": 1,
        "snapshots": [{"snapshot-id": 1, "manifest-list": "s3://football/other/ml.avro"}],
    }
    s3_bad = _FakeS3(
        {("football", "warehouse/bronze/t1/metadata/v1.metadata.json"): json.dumps(bad_meta).encode()}
    )
    stg = tmp_path / "stg"
    stg.mkdir()
    with pytest.raises(ValueError, match="outside metadata prefix"):
        pbm.copy_table(
            "s3://football/warehouse/bronze/t1/metadata/v1.metadata.json",
            s3_bad,
            stg,
            0,
        )


def test_verify_detects_tampering_and_truncation(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(pbm, "manifest_paths", lambda p: [])
    meta = {"current-snapshot-id": -1, "snapshots": []}
    s3 = _FakeS3(
        {("football", "warehouse/ops/t/metadata/v1.metadata.json"): json.dumps(meta).encode()}
    )
    catalog = _FakeCatalog(
        tables_by_ns={"ops": [("ops", "t")]},
        metadata_locations={("ops", "t"): "s3://football/warehouse/ops/t/metadata/v1.metadata.json"},
    )
    archive_path = tmp_path / "ok.tar.gz"
    pbm.backup(catalog, archive_path, s3, namespaces=("ops",))

    raw = archive_path.read_bytes()
    truncated = tmp_path / "trunc.tar.gz"
    truncated.write_bytes(raw[:-10])
    with pytest.raises(Exception):
        pbm.verify(truncated)


def test_offsite_sync_not_configured(tmp_path) -> None:
    res = subprocess.run(
        [str(WATCHDOG_DIR / "platform_offsite_sync.sh")],
        env={**os.environ, "PLATFORM_OFFSITE_CONF": str(tmp_path / "missing.conf")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 10
    assert "not configured" in res.stdout


def test_platform_backup_dry_run_creates_nothing(tmp_path) -> None:
    dest = tmp_path / "platform"
    key_dir = tmp_path / "keys"
    res = subprocess.run(
        [str(WATCHDOG_DIR / "platform_backup.sh"), "--dry-run"],
        env={
            **os.environ,
            "PLATFORM_BACKUP_DEST": str(dest),
            "PLATFORM_BACKUP_KEY_DIR": str(key_dir),
            "PLATFORM_OFFSITE_CONF": str(tmp_path / "missing.conf"),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0
    assert not dest.exists()
    assert not key_dir.exists()
    assert "not configured" in res.stdout
    assert "LevelDB hot-copy" in res.stdout
    assert "filerldb2.tar.gz" in res.stdout
