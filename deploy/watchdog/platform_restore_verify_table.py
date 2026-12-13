#!/usr/bin/env python3
"""Read-only Iceberg table readback & LevelDB MANIFEST active-SST verification helpers."""
from __future__ import annotations

import argparse
import gzip
import io
import json
import os
from pathlib import Path
import struct
import sys
import tarfile
import tempfile


LEVELDB_BLOCK_SIZE = 32768
LEVELDB_HEADER_SIZE = 7
MAX_METADATA_JSON_BYTES = 128 * 1024 * 1024
_REC_FULL = 1


def _bounded_gzip_decompress(data: bytes, max_bytes: int = MAX_METADATA_JSON_BYTES) -> bytes:
    try:
        from scrapers.base.safe_raw import safe_gzip_decompress

        return safe_gzip_decompress(data, max_bytes=max_bytes)
    except ImportError:
        chunks: list[bytes] = []
        total = 0
        with gzip.GzipFile(fileobj=io.BytesIO(data), mode="rb") as stream:
            while True:
                chunk = stream.read(min(65536, max_bytes - total + 1))
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise ValueError(f"Decompressed gzip metadata exceeds {max_bytes} bytes")
                chunks.append(chunk)
        return b"".join(chunks)
_REC_FIRST = 2
_REC_MIDDLE = 3
_REC_LAST = 4


def s3_properties():
    endpoint = os.environ.get("S3_ENDPOINT", "seaweedfs:8333").strip()
    scheme = os.environ.get("S3_SCHEME", "http").strip().lower()
    if scheme not in {"http", "https"}:
        raise ValueError("invalid S3 scheme")
    if "://" not in endpoint:
        endpoint = f"{scheme}://{endpoint}"
    access = os.environ.get("S3_ACCESS_KEY", "")
    secret = os.environ.get("S3_SECRET_KEY", "")
    if not access or not secret:
        raise ValueError("S3 credentials required")
    return {
        "s3.endpoint": endpoint.rstrip("/"),
        "s3.region": os.environ.get("S3_REGION", "us-east-1"),
        "s3.access-key-id": access,
        "s3.secret-access-key": secret,
        "s3.path-style-access": "true",
    }


def verify_metadata(
    metadata_text,
    expected_snapshot,
    table_name,
    props=None,
    static_table_cls=None,
    file_io_cls=None,
):
    if static_table_cls is None or file_io_cls is None:
        from pyiceberg.io.pyarrow import PyArrowFileIO
        from pyiceberg.table import StaticTable

        static_table_cls = static_table_cls or StaticTable
        file_io_cls = file_io_cls or PyArrowFileIO
    if props is None:
        props = s3_properties()

    parsed = json.loads(metadata_text)
    if parsed.get("current-snapshot-id") != expected_snapshot:
        raise ValueError("metadata current-snapshot-id mismatch")

    with tempfile.TemporaryDirectory() as temporary:
        meta_file = Path(temporary) / "saved.metadata.json"
        meta_file.write_text(metadata_text, encoding="utf-8")
        table = static_table_cls.from_metadata(str(meta_file), properties=props)
        table.io = file_io_cls(props)
        current = table.current_snapshot()
        if current is None or current.snapshot_id != expected_snapshot:
            raise ValueError("loaded snapshot mismatch")
        fields = list(table.schema().fields)
        if not fields:
            raise ValueError("empty schema")
        arrow_table = table.scan(snapshot_id=expected_snapshot, limit=5).to_arrow()
        sample_rows = int(arrow_table.num_rows)
        if sample_rows <= 0:
            raise ValueError("zero rows read from snapshot")

    return {
        "ok": True,
        "table": table_name,
        "snapshot_id": int(expected_snapshot),
        "fields": len(fields),
        "sample_rows": sample_rows,
    }


def select_namespace_samples(
    archive_path,
    out_dir,
    namespaces=("bronze", "silver", "gold", "ops"),
):
    """Select one smallest non-empty table snapshot per present namespace from iceberg-metadata.tar.gz."""
    out_root = Path(out_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    selected = []
    with tarfile.open(archive_path, "r:gz") as tf:
        inv = json.load(tf.extractfile("inventory.json"))
        by_loc = {item["location"]: item for item in inv["files"]}
        by_ns: dict[str, list[tuple[int, str, str]]] = {ns: [] for ns in namespaces}
        for tbl in inv["tables"]:
            ident = tbl["identifier"]
            if not ident or ident[0] not in by_ns:
                continue
            item = by_loc.get(tbl["metadata_location"])
            if not item:
                continue
            by_ns[ident[0]].append((item["bytes"], ".".join(ident), item["file"]))

        for ns in namespaces:
            candidates = sorted(by_ns.get(ns, []))
            for _, tbl_name, member in candidates:
                raw = tf.extractfile(member).read()
                plain = _bounded_gzip_decompress(raw) if raw.startswith(b"\x1f\x8b") else raw
                meta = json.loads(plain)
                snap_id = meta.get("current-snapshot-id")
                if snap_id is None or snap_id < 0:
                    continue
                snaps = {s.get("snapshot-id"): s for s in meta.get("snapshots", [])}
                snap = snaps.get(snap_id, {})
                summary = snap.get("summary") or {}
                try:
                    total_rec = int(summary.get("total-records", "1"))
                    pos_del = int(summary.get("total-position-deletes", "0") or 0)
                    eq_del = int(summary.get("total-equality-deletes", "0") or 0)
                except (TypeError, ValueError):
                    total_rec, pos_del, eq_del = 0, 0, 0
                live_rec = total_rec - pos_del if eq_del == 0 else total_rec
                if total_rec <= 0 or live_rec <= 0:
                    continue
                target_file = out_root / f"{ns}.metadata.json"
                target_file.write_bytes(plain)
                selected.append(
                    {
                        "namespace": ns,
                        "table": tbl_name,
                        "snapshot_id": int(snap_id),
                        "metadata_file": str(target_file),
                    }
                )
                break
    if not selected:
        raise ValueError("no non-empty table snapshot found in archive")
    return selected


def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        if pos >= len(buf):
            raise ValueError("truncated varint in LevelDB MANIFEST")
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, pos
        shift += 7
        if shift > 63:
            raise ValueError("varint overflow in LevelDB MANIFEST")


def _read_slice(buf: bytes, pos: int) -> tuple[bytes, int]:
    length, pos = _read_varint(buf, pos)
    end = pos + length
    if end > len(buf):
        raise ValueError("truncated slice in LevelDB MANIFEST")
    return buf[pos:end], end


def _iter_leveldb_log_records(manifest_bytes: bytes):
    offset = 0
    total = len(manifest_bytes)
    frag: bytearray | None = None
    while offset < total:
        block_rem = LEVELDB_BLOCK_SIZE - (offset % LEVELDB_BLOCK_SIZE)
        if block_rem < LEVELDB_HEADER_SIZE:
            offset += block_rem
            continue
        header = manifest_bytes[offset : offset + LEVELDB_HEADER_SIZE]
        if header == b"\x00" * LEVELDB_HEADER_SIZE:
            offset += block_rem
            continue
        _crc, rec_len, rec_type = struct.unpack("<IHB", header)
        offset += LEVELDB_HEADER_SIZE
        if rec_len > block_rem - LEVELDB_HEADER_SIZE or offset + rec_len > total:
            raise ValueError("corrupt LevelDB MANIFEST record length")
        payload = manifest_bytes[offset : offset + rec_len]
        offset += rec_len
        if rec_type == 0 and rec_len == 0:
            offset += block_rem - LEVELDB_HEADER_SIZE
            continue
        if rec_type == _REC_FULL:
            if frag is not None:
                raise ValueError("unexpected FULL record inside fragmented MANIFEST record")
            yield bytes(payload)
        elif rec_type == _REC_FIRST:
            if frag is not None:
                raise ValueError("unexpected FIRST record inside fragmented MANIFEST record")
            frag = bytearray(payload)
        elif rec_type == _REC_MIDDLE:
            if frag is None:
                raise ValueError("unexpected MIDDLE record without FIRST in MANIFEST")
            frag.extend(payload)
        elif rec_type == _REC_LAST:
            if frag is None:
                raise ValueError("unexpected LAST record without FIRST in MANIFEST")
            frag.extend(payload)
            yield bytes(frag)
            frag = None
        else:
            raise ValueError(f"unknown LevelDB log record type: {rec_type}")
    if frag is not None:
        raise ValueError("unterminated fragmented LevelDB MANIFEST record")


def parse_leveldb_manifest_live_files(manifest_bytes: bytes) -> set[int]:
    """Replay LevelDB VersionEdit records and return active SST/LDB file numbers."""
    live_by_level: set[tuple[int, int]] = set()
    records_seen = 0
    for rec in _iter_leveldb_log_records(manifest_bytes):
        records_seen += 1
        pos = 0
        end = len(rec)
        while pos < end:
            tag, pos = _read_varint(rec, pos)
            if tag == 1:  # kComparator / recComparer
                _, pos = _read_slice(rec, pos)
            elif tag in (2, 3, 4, 8, 9):  # log, next_file, last_seq, prev_log
                _, pos = _read_varint(rec, pos)
            elif tag == 5:  # kCompactPointer
                _, pos = _read_varint(rec, pos)
                _, pos = _read_slice(rec, pos)
            elif tag == 6:  # kDeletedFile / recDelTable
                level, pos = _read_varint(rec, pos)
                fnum, pos = _read_varint(rec, pos)
                live_by_level.discard((level, fnum))
            elif tag == 7:  # kNewFile / recAddTable
                level, pos = _read_varint(rec, pos)
                fnum, pos = _read_varint(rec, pos)
                _fsize, pos = _read_varint(rec, pos)
                _, pos = _read_slice(rec, pos)
                _, pos = _read_slice(rec, pos)
                live_by_level.add((level, fnum))
            else:
                raise ValueError(f"unknown LevelDB VersionEdit tag: {tag}")
    if records_seen == 0:
        raise ValueError("empty LevelDB MANIFEST (0 VersionEdit records)")
    return {fnum for _lvl, fnum in live_by_level}


def verify_leveldb_archive(archive_path, *, min_shards: int = 8) -> dict:
    """Verify every shard's CURRENT -> MANIFEST-* active SST references exist in filerldb2.tar.gz."""
    shards: dict[str, dict] = {}
    cur_bytes: dict[str, bytes] = {}
    manifests: dict[tuple[str, str], bytes] = {}
    total_files = 0

    with tarfile.open(archive_path, "r:gz") as tf:
        for member in tf:
            if not member.isfile():
                continue
            total_files += 1
            name = member.name.lstrip("./")
            parts = name.split("/", 1)
            if len(parts) != 2:
                continue
            shard, fname = parts
            info = shards.setdefault(shard, {"sizes": {}, "sst_nums": set()})
            info["sizes"][fname] = member.size
            if fname.endswith((".ldb", ".sst")) and member.size > 0:
                stem = fname[:-4]
                if stem.isdigit():
                    info["sst_nums"].add(int(stem, 10))
            elif fname == "CURRENT":
                cur_bytes[shard] = tf.extractfile(member).read()
            elif fname.startswith("MANIFEST-"):
                manifests[(shard, fname)] = tf.extractfile(member).read()

    if len(shards) < min_shards:
        raise ValueError(f"expected >={min_shards} shards, got {len(shards)}")

    active_sst_total = 0
    for shard, info in sorted(shards.items()):
        if shard not in cur_bytes:
            raise ValueError(f"shard {shard} missing CURRENT")
        manifest_name = cur_bytes[shard].decode("utf-8", "replace").strip()
        if not manifest_name or manifest_name not in info["sizes"]:
            raise ValueError(f"shard {shard} missing manifest {manifest_name}")
        if info["sizes"][manifest_name] <= 0:
            raise ValueError(f"shard {shard} empty manifest {manifest_name}")
        manifest_raw = manifests.get((shard, manifest_name), b"")
        referenced_nums = parse_leveldb_manifest_live_files(manifest_raw)
        missing_nums = sorted(referenced_nums - info["sst_nums"])
        if missing_nums:
            preview = ",".join(f"{n:06d}" for n in missing_nums[:5])
            raise ValueError(
                f"shard {shard} missing {len(missing_nums)} active SST file(s) referenced by {manifest_name}: {preview}"
            )
        if not info["sst_nums"] and referenced_nums:
            raise ValueError(f"shard {shard} has 0 sst/ldb files")
        active_sst_total += len(referenced_nums)

    return {
        "ok": True,
        "shards": len(shards),
        "total_files": total_files,
        "active_referenced_ssts": active_sst_total,
    }


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description="Read-only StaticTable restore & LevelDB MANIFEST verification"
    )
    parser.add_argument("--expected-snapshot", type=int)
    parser.add_argument("--table-name")
    parser.add_argument("--select-samples", help="Path to iceberg-metadata.tar.gz")
    parser.add_argument("--out-dir", help="Directory to write per-namespace sample metadata JSONs")
    parser.add_argument(
        "--namespaces",
        default="bronze,silver,gold,ops",
        help="Comma-separated namespaces for --select-samples",
    )
    parser.add_argument("--verify-leveldb", help="Path to filerldb2.tar.gz")
    parser.add_argument("--min-shards", type=int, default=8)
    return parser.parse_args(argv)


if __name__ == "__main__":
    try:
        args = parse_args(sys.argv[1:])
        if args.verify_leveldb:
            res = verify_leveldb_archive(args.verify_leveldb, min_shards=args.min_shards)
            print(json.dumps(res))
        elif args.select_samples:
            if not args.out_dir:
                raise ValueError("--out-dir is required with --select-samples")
            ns = tuple(x.strip() for x in args.namespaces.split(",") if x.strip())
            samples = select_namespace_samples(args.select_samples, args.out_dir, namespaces=ns)
            print(json.dumps(samples))
        else:
            if args.expected_snapshot is None or not args.table_name:
                raise ValueError("--expected-snapshot and --table-name are required")
            raw = sys.stdin.read()
            if not raw.strip():
                raise ValueError("empty metadata JSON on stdin")
            result = verify_metadata(raw, args.expected_snapshot, args.table_name)
            print(json.dumps(result))
    except Exception as exc:
        if args and (getattr(args, "verify_leveldb", None) or getattr(args, "select_samples", None)):
            print(f"archive verification failed: {exc}", file=sys.stderr)
        else:
            print(
                "table readback verification failed (metadata, snapshot or S3 read)",
                file=sys.stderr,
            )
        sys.exit(1)
