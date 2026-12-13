from __future__ import annotations

from datetime import datetime, timedelta, timezone
import gzip
import importlib.util
import io
import json
import os
from pathlib import Path
import struct
import subprocess
import tarfile
from types import SimpleNamespace

import pytest


REPO_ROOT = Path(__file__).resolve().parents[3]
WATCHDOG_DIR = REPO_ROOT / "deploy" / "watchdog"


def _load_watchdog_module(name: str):
    path = WATCHDOG_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"watchdog_{name}", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _encode_varint(val: int) -> bytes:
    out = bytearray()
    while True:
        byte = val & 0x7F
        val >>= 7
        if val:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _encode_slice(data: bytes) -> bytes:
    return _encode_varint(len(data)) + data


def _build_leveldb_manifest(added: list[tuple[int, int]], deleted: list[tuple[int, int]] = ()) -> bytes:
    rec = bytearray()
    # tag 1: comparator
    rec.extend(_encode_varint(1))
    rec.extend(_encode_slice(b"leveldb.BytewiseComparator"))
    for level, fnum in added:
        rec.extend(_encode_varint(7))
        rec.extend(_encode_varint(level))
        rec.extend(_encode_varint(fnum))
        rec.extend(_encode_varint(4096))
        rec.extend(_encode_slice(b"a"))
        rec.extend(_encode_slice(b"z"))
    for level, fnum in deleted:
        rec.extend(_encode_varint(6))
        rec.extend(_encode_varint(level))
        rec.extend(_encode_varint(fnum))
    header = struct.pack("<IHB", 0, len(rec), 1)
    return header + bytes(rec)


class _NoSuchTableError(Exception):
    pass


_NoSuchTableError.__name__ = "NoSuchTableError"


class _FakeS3:
    def __init__(self, objects, fail_once=None):
        self.objects = dict(objects)
        self.fail_once = set(fail_once or ())

    def get_object(self, Bucket, Key):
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
        val = loc.pop(0) if isinstance(loc, list) and len(loc) > 1 else (loc[0] if isinstance(loc, list) else loc)
        if val is None:
            raise _NoSuchTableError("gone")
        return SimpleNamespace(metadata_location=val)


def test_parallel_metadata_backup_filters_staging_and_selects_multi_namespace_samples(
    tmp_path, monkeypatch
):
    pbm = _load_watchdog_module("platform_backup_metadata")
    prvt = _load_watchdog_module("platform_restore_verify_table")
    monkeypatch.setattr(
        pbm,
        "manifest_paths",
        lambda p: [f"s3://football/warehouse/ns/tbl/metadata/{Path(p).name}_m.avro"],
    )

    objects = {}
    tables_by_ns = {}
    locations = {}
    for idx, ns in enumerate(("bronze", "silver", "gold", "ops"), start=1):
        prefix = f"warehouse/{ns}/t{idx}/metadata"
        monkeypatch.setattr(
            pbm,
            "manifest_paths",
            lambda _p: [],
        )
        meta = {
            "current-snapshot-id": 100 + idx,
            "snapshots": [
                {
                    "snapshot-id": 100 + idx,
                    "timestamp-ms": 2000 + idx,
                    "summary": {"total-records": str(10 * idx)},
                    "manifest-list": f"s3://football/{prefix}/snap-{100 + idx}.avro",
                }
            ],
        }
        objects[("football", f"{prefix}/v1.gz.metadata.json")] = gzip.compress(
            json.dumps(meta).encode("utf-8")
        )
        objects[("football", f"{prefix}/snap-{100 + idx}.avro")] = b"ml-bytes"
        tables_by_ns[ns] = [
            (ns, f"t{idx}"),
            (ns, f"t{idx}__stg_123"),
            (ns, f"t{idx}__publish_456"),
            (ns, f"t{idx}_stage"),
        ]
        locations[(ns, f"t{idx}")] = f"s3://football/{prefix}/v1.gz.metadata.json"

    s3 = _FakeS3(objects)
    catalog = _FakeCatalog(tables_by_ns, locations)
    archive = tmp_path / "iceberg-metadata.tar.gz"
    pbm.backup(
        catalog,
        archive,
        s3,
        namespaces=("bronze", "silver", "gold", "ops"),
        max_snapshots=1,
        workers=4,
    )
    pbm.verify(archive)

    samples = prvt.select_namespace_samples(
        archive,
        tmp_path / "samples",
        namespaces=("bronze", "silver", "gold", "ops"),
    )
    assert [s["namespace"] for s in samples] == ["bronze", "silver", "gold", "ops"]
    assert [s["table"] for s in samples] == [
        "bronze.t1",
        "silver.t2",
        "gold.t3",
        "ops.t4",
    ]


def test_leveldb_manifest_parser_verifies_active_ssts_and_catches_missing_file(tmp_path):
    prvt = _load_watchdog_module("platform_restore_verify_table")

    def _make_archive(path: Path, *, omit_live_sst: bool = False):
        with tarfile.open(path, "w:gz") as tf:
            for shard_idx in range(8):
                shard = f"{shard_idx:02d}"
                # File 11 added then compacted/deleted; file 12 remains active!
                manifest_bytes = _build_leveldb_manifest(
                    added=[(1, 11), (1, 12)],
                    deleted=[(1, 11)],
                )
                for fname, payload in (
                    ("CURRENT", b"MANIFEST-000005\n"),
                    ("MANIFEST-000005", manifest_bytes),
                ):
                    info = tarfile.TarInfo(f"{shard}/{fname}")
                    info.size = len(payload)
                    tf.addfile(info, io.BytesIO(payload))
                if not (omit_live_sst and shard_idx == 3):
                    sst = b"sst-content"
                    info = tarfile.TarInfo(f"{shard}/000012.ldb")
                    info.size = len(sst)
                    tf.addfile(info, io.BytesIO(sst))

    good_archive = tmp_path / "good_filerldb2.tar.gz"
    _make_archive(good_archive, omit_live_sst=False)
    res = prvt.verify_leveldb_archive(good_archive, min_shards=8)
    assert res == {
        "ok": True,
        "shards": 8,
        "total_files": 24,
        "active_referenced_ssts": 8,
    }

    bad_archive = tmp_path / "bad_filerldb2.tar.gz"
    _make_archive(bad_archive, omit_live_sst=True)
    with pytest.raises(ValueError, match="missing 1 active SST file.*000012"):
        prvt.verify_leveldb_archive(bad_archive, min_shards=8)


def test_offsite_sync_enforces_separate_key_vault_and_blocks_raw_live_seaweedfs_volume(
    tmp_path,
):
    script = str(WATCHDOG_DIR / "platform_offsite_sync.sh")

    # 1. Missing config -> rc=10
    res_missing = subprocess.run(
        [script],
        env={**os.environ, "PLATFORM_OFFSITE_CONF": str(tmp_path / "absent.conf")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_missing.returncode == 10

    # 2. Same target for keys and backups -> fail closed rc=2
    same_vault_conf = tmp_path / "same_vault.conf"
    same_vault_conf.write_text(
        'OFFSITE_BACKEND="rclone"\n'
        'OFFSITE_TARGET="remote:dpf-backups/"\n'
        "OFFSITE_SYNC_KEYS=1\n"
        'OFFSITE_KEYS_TARGET="remote:dpf-backups"\n',
        encoding="utf-8",
    )
    res_same = subprocess.run(
        [script, "--dry-run"],
        env={**os.environ, "PLATFORM_OFFSITE_CONF": str(same_vault_conf)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_same.returncode == 2
    assert "distinct non-overlapping vault" in res_same.stderr

    # 2b. Nested subpath overlap (rclone sync / rsync --delete would wipe nested keys or s3!) -> rc=2
    nested_conf = tmp_path / "nested_vault.conf"
    nested_conf.write_text(
        'OFFSITE_BACKEND="rclone"\n'
        'OFFSITE_TARGET="b2:dpf-backups///"\n'
        "OFFSITE_SYNC_KEYS=1\n"
        'OFFSITE_KEYS_TARGET="b2:dpf-backups/keys"\n',
        encoding="utf-8",
    )
    res_nested = subprocess.run(
        [script, "--dry-run"],
        env={**os.environ, "PLATFORM_OFFSITE_CONF": str(nested_conf)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_nested.returncode == 2
    assert "non-overlapping" in res_nested.stderr

    # 3. Raw live seaweedfs_data volume without s3_immutable/quiesced -> fail closed rc=2
    raw_vol_conf = tmp_path / "raw_vol.conf"
    raw_vol_conf.write_text(
        'OFFSITE_BACKEND="rsync_ssh"\n'
        'OFFSITE_TARGET="backup@box:/srv/backups"\n'
        "OFFSITE_INCLUDE_SEAWEEDFS_DATA=1\n"
        'OFFSITE_S3_DATA_TARGET="backup@box:/srv/s3raw"\n',
        encoding="utf-8",
    )
    res_raw = subprocess.run(
        [script, "--dry-run"],
        env={**os.environ, "PLATFORM_OFFSITE_CONF": str(raw_vol_conf)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_raw.returncode == 2
    assert "raw live seaweedfs_data sync is unsafe" in res_raw.stderr

    # 4. Safe s3_immutable + distinct key vault -> rc=0 in --dry-run
    safe_conf = tmp_path / "safe.conf"
    safe_conf.write_text(
        'OFFSITE_BACKEND="rclone"\n'
        'OFFSITE_TARGET="b2:dpf-backups"\n'
        "OFFSITE_SYNC_KEYS=1\n"
        'OFFSITE_KEYS_TARGET="aws-kms-vault:dpf-keys"\n'
        "OFFSITE_INCLUDE_SEAWEEDFS_DATA=1\n"
        'OFFSITE_S3_SYNC_MODE="s3_immutable"\n'
        'OFFSITE_S3_BUCKET_SOURCE="local-seaweed:football"\n'
        'OFFSITE_S3_DATA_TARGET="b2:dpf-iceberg-warehouse"\n',
        encoding="utf-8",
    )
    res_safe = subprocess.run(
        [script, "--dry-run"],
        env={**os.environ, "PLATFORM_OFFSITE_CONF": str(safe_conf)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_safe.returncode == 0
    assert "--immutable" in res_safe.stdout
    assert "rclone copy" in res_safe.stdout and "aws-kms-vault:dpf-keys" in res_safe.stdout


def test_backup_and_drill_dry_runs_and_fotmob_dedup(tmp_path):
    dest = tmp_path / "platform"
    key_dir = tmp_path / "keys"
    res_bkp = subprocess.run(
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
    assert res_bkp.returncode == 0
    assert not dest.exists()
    assert "hive_metastore" not in res_bkp.stdout
    assert "backup_meta.json" in res_bkp.stdout
    assert "lakekeeper-encryption-key-<sha8>.txt" in res_bkp.stdout

    res_drill = subprocess.run(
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
    assert res_drill.returncode == 0
    assert "--pids-limit=512" in res_drill.stdout
    assert "--verify-leveldb" in res_drill.stdout
    drill_src = (WATCHDOG_DIR / "platform_restore_drill.sh").read_text(encoding="utf-8")
    assert "chrislusf/seaweedfs:4.36" in drill_src
    assert 'docker rm -fv "$DRILL_PG"' in drill_src
    assert 'docker rm -fv "$DRILL_FILER"' in drill_src
    assert '-c fsync=off' in drill_src
    assert 'chmod 644 "$stage/filer.toml"' in drill_src
    assert '[ "$verified_ns" -lt 4 ]' in drill_src

    # FotMob dry-run skips duplicate Lakekeeper/S3 dump when fresh platform last.json exists
    fresh_last = tmp_path / "platform_last.json"
    fresh_last.write_text(
        json.dumps(
            {
                "date": "2026-12-13",
                "finished_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "rc": 0,
                "sections": {
                    "pg_main": {"ok": True},
                    "key_backup": {"ok": True},
                    "iceberg_metadata": {"ok": True},
                },
            }
        ),
        encoding="utf-8",
    )
    fm_dest = tmp_path / "fotmob"
    res_fm = subprocess.run(
        [str(WATCHDOG_DIR / "fotmob_backup.sh"), "--dry-run"],
        env={
            **os.environ,
            "FOTMOB_BACKUP_DEST": str(fm_dest),
            "FOTMOB_BACKUP_KEY_DIR": str(key_dir),
            "PLATFORM_BACKUP_LAST_JSON": str(fresh_last),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_fm.returncode == 0
    assert "covered_by_fresh_platform_backup" in res_fm.stdout
    assert not fm_dest.exists()


def test_stage_cleanup_flock_purge_and_localhost_discovery(tmp_path):
    import fcntl

    psc = _load_watchdog_module("platform_stage_cleanup")
    assert psc.discover_lakekeeper_url(probe_fn=lambda url: url == "http://127.0.0.1:8181") == (
        "http://127.0.0.1:8181"
    )

    seen_calls = []

    def fake_delete(lk_url, wid, ns, tbl, *, purge=False):
        seen_calls.append((lk_url, wid, ns, tbl, purge))
        return 204

    status_file = tmp_path / "stage_cleanup_last.json"
    lock_file = tmp_path / ".stage_cleanup.lock"
    summary = psc.run_cleanup(
        apply=True,
        purge=True,
        status_file=str(status_file),
        lock_file=str(lock_file),
        fetch_candidates=lambda _d: [
            {
                "namespace": "bronze",
                "name": "espn_match__stg_deadbeef",
                "created_at": "2026-11-01T00:00:00Z",
            }
        ],
        discover_lk=lambda: "http://127.0.0.1:8181",
        discover_wid=lambda _u: "wid-football",
        delete_fn=fake_delete,
    )
    assert summary["deleted"] == 1
    assert summary["purge"] is True
    assert seen_calls == [
        ("http://127.0.0.1:8181", "wid-football", "bronze", "espn_match__stg_deadbeef", True)
    ]

    # Contended lock fails closed immediately
    fd = os.open(str(lock_file), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(RuntimeError, match="already running"):
            psc.run_cleanup(
                apply=True,
                status_file=str(status_file),
                lock_file=str(lock_file),
                fetch_candidates=lambda _d: [],
            )
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def test_backup_health_marks_single_disk_without_offsite_yellow_not_green():
    bh = _load_watchdog_module("backup_health")
    now = datetime(2026, 12, 13, 6, 0, tzinfo=timezone.utc)
    base_sections = {
        name: {"ok": True}
        for name in (
            "pg_main",
            "key_backup",
            "pg_isolated",
            "seaweedfs_filer",
            "iceberg_metadata",
            "configs",
        )
    }

    # Single-disk backup with offsite_sync.status == "not_configured" MUST be yellow ("warn")!
    res_local_only = bh.evaluate_platform_backup_health(
        {
            "rc": 0,
            "finished_at": (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "sections": base_sections,
            "offsite_sync": {"status": "not_configured", "rc": 10},
        },
        now_utc=now,
    )
    assert res_local_only["level"] == "warn"
    assert "offsite_not_ok:not_configured" in res_local_only["reasons"]

    # Verified offsite sync -> green ("ok")
    res_full_ok = bh.evaluate_platform_backup_health(
        {
            "rc": 0,
            "finished_at": (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "sections": base_sections,
            "offsite_sync": {"status": "ok", "rc": 0},
        },
        now_utc=now,
    )
    assert res_full_ok["level"] == "ok"
    assert res_full_ok["reasons"] == []

    # Failed offsite or stale backup -> red ("crit")
    res_failed = bh.evaluate_platform_backup_health(
        {
            "rc": 2,
            "finished_at": (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "sections": base_sections,
            "offsite_sync": {"status": "failed", "rc": 2},
        },
        now_utc=now,
    )
    assert res_failed["level"] == "crit"
