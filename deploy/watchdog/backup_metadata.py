#!/usr/bin/env python3
"""Offline-testable FotMob Bronze metadata backup; bounded snapshots by default."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import sys
import tarfile
import tempfile
from urllib.parse import urlsplit


STAGING_MARKERS = ("__stg_", "__stage_", "__publish_", "_stage_", "_tmp_")
MAX_METADATA_JSON_BYTES = 128 * 1024 * 1024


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


def is_staging_table(table_name: str) -> bool:
    return any(marker in table_name for marker in STAGING_MARKERS) or table_name.endswith("_stage")


def clients():
    import boto3
    from botocore.config import Config
    from pyiceberg.catalog import load_catalog

    warehouse = os.environ.get("ICEBERG_REST_WAREHOUSE", "football").strip()
    if not warehouse:
        raise ValueError("warehouse required")
    endpoint = os.environ.get("S3_ENDPOINT", "seaweedfs:8333").strip()
    scheme = os.environ.get("S3_SCHEME", "http").strip().lower()
    if scheme not in {"http", "https"}:
        raise ValueError("invalid S3 scheme")
    if "://" not in endpoint:
        endpoint = f"{scheme}://{endpoint}"
    parsed = urlsplit(endpoint)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or parsed.username
        or parsed.password
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("invalid S3 endpoint")
    access = os.environ["S3_ACCESS_KEY"]
    secret = os.environ["S3_SECRET_KEY"]
    if not access or not secret:
        raise ValueError("S3 credentials required")
    catalog = load_catalog(
        "football_bulk_writer",
        type="rest",
        uri=os.environ.get("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog"),
        warehouse=warehouse,
    )
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint.rstrip("/"),
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        config=Config(
            s3={"addressing_style": "path"},
            connect_timeout=15,
            read_timeout=60,
            retries={"max_attempts": 3},
        ),
    )
    return catalog, s3


def manifest_paths(path):
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.manifest import read_manifest_list

    return [
        manifest.manifest_path
        for manifest in read_manifest_list(PyArrowFileIO().new_input(str(path)))
    ]


def select_snapshots(metadata, max_snapshots: int):
    snapshots = list(metadata.get("snapshots") or [])
    if max_snapshots <= 0 or not snapshots:
        return []
    current_id = metadata.get("current-snapshot-id")
    selected = []
    seen_ids = set()
    if current_id is not None and current_id >= 0:
        for snap in snapshots:
            if snap.get("snapshot-id") == current_id:
                selected.append(snap)
                seen_ids.add(current_id)
                break
    remaining = max_snapshots - len(selected)
    if remaining > 0:
        others = [s for s in snapshots if s.get("snapshot-id") not in seen_ids]
        others.sort(key=lambda s: s.get("timestamp-ms", 0), reverse=True)
        selected.extend(others[:remaining])
    return selected


def copy_table(location, s3, staging, index, max_snapshots: int = 3):
    """Copy the selected metadata graph, using only saved bytes to follow links."""
    parsed = urlsplit(location)
    if (
        parsed.scheme != "s3"
        or not parsed.netloc
        or "/metadata/" not in parsed.path
        or parsed.query
        or parsed.fragment
        or parsed.username
        or parsed.password
    ):
        raise ValueError("metadata location outside S3 metadata directory")
    prefix = parsed.path.lstrip("/").rsplit("/metadata/", 1)[0] + "/metadata/"
    copied, files = {}, []

    def save(reference):
        link = urlsplit(reference)
        key = link.path.lstrip("/")
        if (
            link.scheme != "s3"
            or link.netloc != parsed.netloc
            or not key.startswith(prefix)
            or link.query
            or link.fragment
        ):
            raise ValueError("object outside metadata prefix")
        if reference in copied:
            return copied[reference]
        target = staging / str(len(files))
        response = s3.get_object(Bucket=link.netloc, Key=key)
        with response["Body"] as body, target.open("wb") as destination:
            while chunk := body.read(1024 * 1024):
                destination.write(chunk)
        data = target.read_bytes()
        if not data or len(data) != response["ContentLength"]:
            raise ValueError("incomplete object")
        copied[reference] = target
        files.append(
            {
                "file": f"objects/{index}/{target.name}",
                "location": reference,
                "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
        return target

    data = save(location).read_bytes()
    metadata = json.loads(_bounded_gzip_decompress(data) if data.startswith(b"\x1f\x8b") else data)
    for snapshot in select_snapshots(metadata, max_snapshots=max_snapshots):
        manifest_list_loc = snapshot.get("manifest-list")
        if not manifest_list_loc:
            continue
        manifest_list = save(manifest_list_loc)
        for manifest in manifest_paths(manifest_list):
            save(manifest)
    return files


def backup(catalog, output, s3, max_snapshots: int = 3):
    tables = sorted(
        t
        for t in catalog.list_tables("bronze")
        if t[-1].startswith("fotmob_") and not is_staging_table(t[-1])
    )
    if not tables:
        raise ValueError("no FotMob Bronze tables")
    inventory = {"max_snapshots": max_snapshots, "tables": [], "files": []}
    with tempfile.TemporaryDirectory(dir=output.parent) as temporary:
        root = Path(temporary)
        (root / "objects").mkdir(mode=0o700)
        for index, identifier in enumerate(tables):
            for attempt in range(3):
                with tempfile.TemporaryDirectory(dir=root) as staging:
                    location = catalog.load_table(identifier).metadata_location
                    try:
                        files = copy_table(
                            location, s3, Path(staging), index, max_snapshots=max_snapshots
                        )
                    except Exception as error:
                        code = getattr(error, "response", {}).get("Error", {}).get("Code")
                        if code != "NoSuchKey" or attempt == 2:
                            raise
                        continue
                    Path(staging).rename(root / "objects" / str(index))
                inventory["tables"].append(
                    {"identifier": identifier, "metadata_location": location}
                )
                inventory["files"].extend(files)
                break
        remaining = {
            t
            for t in catalog.list_tables("bronze")
            if t[-1].startswith("fotmob_") and not is_staging_table(t[-1])
        }
        if not set(tables).issubset(remaining):
            raise ValueError("table disappeared during copy")
        (root / "inventory.json").write_text(json.dumps(inventory, indent=2))
        with tarfile.open(output, "w:gz") as archive:
            for path in sorted(root.rglob("*")):
                if path.is_file():
                    archive.add(path, arcname=str(path.relative_to(root)))
        verify(output)


def verify(path):
    with gzip.open(path, "rb") as compressed:
        while compressed.read(1024 * 1024):
            pass
    with tarfile.open(path, "r:gz") as archive:
        inventory = json.load(archive.extractfile("inventory.json"))
        if not inventory["tables"] or not inventory["files"]:
            raise ValueError("empty inventory")
        locations = set()
        for item in inventory["files"]:
            data = archive.extractfile(item["file"]).read()
            if len(data) != item["bytes"] or hashlib.sha256(data).hexdigest() != item["sha256"]:
                raise ValueError("checksum mismatch")
            locations.add(item["location"])
        if any(table["metadata_location"] not in locations for table in inventory["tables"]):
            raise ValueError("selected metadata absent")


def terminate(signum, frame):
    raise SystemExit(128 + signum)


def parse_args(argv):
    parser = argparse.ArgumentParser(description="FotMob Bronze metadata backup helper")
    sub = parser.add_subparsers(dest="command", required=True)
    p_stream = sub.add_parser("stream")
    p_stream.add_argument("--max-snapshots", type=int, default=3)
    p_verify = sub.add_parser("verify")
    p_verify.add_argument("archive")
    return parser.parse_args(argv)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    try:
        args = parse_args(sys.argv[1:])
        if args.command == "verify":
            verify(Path(args.archive))
        elif args.command == "stream":
            if args.max_snapshots < 1:
                raise ValueError("max-snapshots must be >= 1")
            os.umask(0o077)
            catalog, s3 = clients()
            with tempfile.TemporaryDirectory() as temporary:
                output = Path(temporary) / "metadata.tar.gz"
                backup(catalog, output, s3, max_snapshots=args.max_snapshots)
                with output.open("rb") as source:
                    while chunk := source.read(1024 * 1024):
                        sys.stdout.buffer.write(chunk)
        else:
            raise ValueError("unknown command")
    except Exception:
        print("metadata backup failed (catalog, inventory or object validation)", file=sys.stderr)
        sys.exit(1)
