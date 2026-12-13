#!/usr/bin/env python3
"""Offline-testable Iceberg metadata backup across namespaces; credentials come from env."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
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
import threading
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


def _validated_s3_endpoint() -> str:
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
    return endpoint.rstrip("/")


def make_s3_client():
    import boto3
    from botocore.config import Config

    endpoint = _validated_s3_endpoint()
    access = os.environ["S3_ACCESS_KEY"]
    secret = os.environ["S3_SECRET_KEY"]
    if not access or not secret:
        raise ValueError("S3 credentials required")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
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


def clients():
    from pyiceberg.catalog import load_catalog

    warehouse = os.environ.get("ICEBERG_REST_WAREHOUSE", "football").strip()
    if not warehouse:
        raise ValueError("warehouse required")
    _validated_s3_endpoint()
    s3 = make_s3_client()
    catalog = load_catalog(
        "football_bulk_writer",
        type="rest",
        uri=os.environ.get("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog"),
        warehouse=warehouse,
    )
    return catalog, s3


def manifest_paths(path):
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.manifest import read_manifest_list

    return [
        manifest.manifest_path
        for manifest in read_manifest_list(PyArrowFileIO().new_input(str(path)))
    ]


def select_snapshots(metadata, max_snapshots):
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


def copy_table(location, s3, staging, index, max_snapshots=1):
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
    # Decode for traversal only; the archived metadata retains its gzip bytes.
    metadata = json.loads(_bounded_gzip_decompress(data) if data.startswith(b"\x1f\x8b") else data)
    for snapshot in select_snapshots(metadata, max_snapshots=max_snapshots):
        manifest_list_loc = snapshot.get("manifest-list")
        if not manifest_list_loc:
            continue
        manifest_list = save(manifest_list_loc)
        for manifest in manifest_paths(manifest_list):
            save(manifest)
    return files


def _is_no_such_table(error):
    return error.__class__.__name__ == "NoSuchTableError"


def _is_no_such_namespace(error):
    return error.__class__.__name__ == "NoSuchNamespaceError"


def _list_tables_for_namespaces(catalog, namespaces):
    tables = []
    for ns in namespaces:
        try:
            ns_tables = catalog.list_tables(ns)
        except Exception as error:
            if _is_no_such_namespace(error):
                continue
            raise
        for ident in ns_tables:
            table_name = ident[-1]
            if is_staging_table(table_name):
                continue
            tables.append(tuple(ident))
    return sorted(tables)


def _copy_one_table(
    *,
    catalog,
    s3_getter,
    root: Path,
    index: int,
    identifier: tuple[str, ...],
    max_snapshots: int,
):
    s3 = s3_getter()
    for attempt in range(3):
        # Each failed attempt has private staging; never archive its leftovers.
        with tempfile.TemporaryDirectory(dir=root) as staging:
            try:
                location = catalog.load_table(identifier).metadata_location
            except Exception as error:
                if _is_no_such_table(error):
                    return (
                        "skipped",
                        {"identifier": list(identifier), "reason": "NoSuchTableError"},
                        [],
                    )
                raise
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
            return (
                "ok",
                {"identifier": list(identifier), "metadata_location": location},
                files,
            )
    raise RuntimeError("exhausted table metadata copy retries")


def backup(
    catalog,
    output,
    s3,
    namespaces=("bronze", "silver", "gold", "ops"),
    max_snapshots=1,
    workers=1,
    s3_factory=None,
):
    if workers < 1 or workers > 16:
        raise ValueError("workers must be between 1 and 16")
    tables = _list_tables_for_namespaces(catalog, namespaces)
    if not tables:
        raise ValueError("no Iceberg tables found in requested namespaces")
    inventory = {
        "namespaces": list(namespaces),
        "max_snapshots": max_snapshots,
        "tables": [],
        "skipped": [],
        "files": [],
    }
    tls = threading.local()

    def get_s3():
        if s3_factory is None:
            return s3
        client = getattr(tls, "client", None)
        if client is None:
            client = s3_factory()
            tls.client = client
        return client

    with tempfile.TemporaryDirectory(dir=output.parent) as temporary:
        root = Path(temporary)
        (root / "objects").mkdir(mode=0o700)
        if workers == 1:
            outcomes = [
                _copy_one_table(
                    catalog=catalog,
                    s3_getter=get_s3,
                    root=root,
                    index=index,
                    identifier=identifier,
                    max_snapshots=max_snapshots,
                )
                for index, identifier in enumerate(tables)
            ]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [
                    pool.submit(
                        _copy_one_table,
                        catalog=catalog,
                        s3_getter=get_s3,
                        root=root,
                        index=index,
                        identifier=identifier,
                        max_snapshots=max_snapshots,
                    )
                    for index, identifier in enumerate(tables)
                ]
                outcomes = [future.result() for future in futures]

        for status, entry, files in outcomes:
            if status == "skipped":
                inventory["skipped"].append(entry)
            else:
                inventory["tables"].append(entry)
                inventory["files"].extend(files)

        if not inventory["tables"]:
            raise ValueError("all candidate tables vanished during copy")
        (root / "inventory.json").write_text(json.dumps(inventory, indent=2))
        with tarfile.open(output, "w:gz") as archive:
            for path in sorted(root.rglob("*")):
                if path.is_file():
                    archive.add(path, arcname=str(path.relative_to(root)))
        verify(output)


def verify(path):
    # tarfile can stop at the tar end marker before gzip validates its trailer.
    # Drain the whole compressed stream, including any trailing gzip members.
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
    # SystemExit unwinds TemporaryDirectory contexts, unlike default SIGTERM.
    raise SystemExit(128 + signum)


def parse_args(argv):
    parser = argparse.ArgumentParser(description="Platform Iceberg metadata backup helper")
    sub = parser.add_subparsers(dest="command", required=True)

    p_stream = sub.add_parser("stream")
    p_stream.add_argument("--namespaces", default="bronze,silver,gold,ops")
    p_stream.add_argument("--max-snapshots", type=int, default=1)
    p_stream.add_argument("--workers", type=int, default=4)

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
            os.umask(0o077)
            namespaces = tuple(ns.strip() for ns in args.namespaces.split(",") if ns.strip())
            if not namespaces:
                raise ValueError("at least one namespace required")
            if args.max_snapshots < 1:
                raise ValueError("max-snapshots must be >= 1")
            if not 1 <= args.workers <= 16:
                raise ValueError("workers must be between 1 and 16")
            catalog, s3 = clients()
            with tempfile.TemporaryDirectory() as temporary:
                output = Path(temporary) / "iceberg-metadata.tar.gz"
                backup(
                    catalog,
                    output,
                    s3,
                    namespaces=namespaces,
                    max_snapshots=args.max_snapshots,
                    workers=args.workers,
                    s3_factory=make_s3_client if args.workers > 1 else None,
                )
                with output.open("rb") as source:
                    while chunk := source.read(1024 * 1024):
                        sys.stdout.buffer.write(chunk)
        else:
            raise ValueError("unknown command")
    except Exception:
        # Exceptions from SDKs may contain credentials/URLs. Never print them.
        print("metadata backup failed (catalog, inventory or object validation)", file=sys.stderr)
        sys.exit(1)
