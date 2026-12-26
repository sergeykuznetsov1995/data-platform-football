"""Reep v1 CC0 raw release archiving and verified replay into ref_reep_bridge."""

from __future__ import annotations

import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping

import duckdb

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.safe_raw import safe_join_under

REQUIRED_REEP_FILES: tuple[str, ...] = ("bridges.parquet", "entities.parquet")
OPTIONAL_REEP_FILES: tuple[str, ...] = ("redirects.parquet", "provider_aliases.parquet")


class ReepIntegrityError(RuntimeError):
    """Raised when a raw Reep release fails manifest or SHA-256 verification."""


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def save_reep_raw_release(
    raw_root: Path,
    release_id: str,
    file_sources: Mapping[str, Path],
    *,
    license_id: str = "CC0-1.0",
    source_url: str | None = None,
) -> dict:
    """Save Reep release Parquet files under raw_root/<release_id>/ with raw_manifest.json."""
    missing = [name for name in REQUIRED_REEP_FILES if name not in file_sources]
    if missing:
        raise ValueError(f"Missing required Reep files: {missing}")

    release_dir = safe_join_under(raw_root, release_id)
    release_dir.mkdir(parents=True, exist_ok=True)

    files_meta: dict[str, dict] = {}
    for fname, src_path in sorted(file_sources.items()):
        dest = safe_join_under(release_dir, fname)
        if src_path.resolve() != dest.resolve():
            shutil.copy2(src_path, dest)
        digest = _sha256_file(dest)
        files_meta[fname] = {
            "sha256": digest,
            "size_bytes": dest.stat().st_size,
        }

    manifest = {
        "source": "reep_v1",
        "release_id": release_id,
        "license": license_id,
        "source_url": source_url or f"https://reep.football/downloads (release {release_id})",
        "role": "evidence_and_benchmark_only",
        "saved_at_utc": datetime.now(timezone.utc).isoformat(),
        "files": files_meta,
    }
    manifest_path = safe_join_under(release_dir, "raw_manifest.json")
    atomic_write_json(manifest_path, manifest)
    return manifest


def verify_reep_raw_release(raw_root: Path, release_id: str) -> dict:
    """Verify raw_manifest.json and SHA-256 of every archived Reep file."""
    release_dir = safe_join_under(raw_root, release_id)
    manifest_path = safe_join_under(release_dir, "raw_manifest.json")
    if not manifest_path.is_file():
        raise ReepIntegrityError(f"Missing raw_manifest.json at {manifest_path}")
    with manifest_path.open("r", encoding="utf-8") as fh:
        manifest = json.load(fh)
    if manifest.get("release_id") != release_id:
        raise ReepIntegrityError(
            f"Manifest release_id {manifest.get('release_id')!r} != {release_id!r}"
        )
    files_meta = manifest.get("files") or {}
    for req in REQUIRED_REEP_FILES:
        if req not in files_meta:
            raise ReepIntegrityError(f"Required Reep file {req!r} missing from manifest")
    for fname, meta in sorted(files_meta.items()):
        fpath = safe_join_under(release_dir, fname)
        if not fpath.is_file():
            raise ReepIntegrityError(f"Archived Reep file missing: {fpath}")
        actual = _sha256_file(fpath)
        expected = meta.get("sha256")
        if actual != expected:
            raise ReepIntegrityError(
                f"SHA-256 mismatch for {fname}: expected {expected}, got {actual}"
            )
    return manifest


def replay_reep_raw_to_bridge(
    raw_root: Path,
    release_id: str,
    con: duckdb.DuckDBPyConnection,
    *,
    providers: tuple[str, ...] | None = None,
) -> int:
    """Verify raw release and replay it into ref_reep_bridge (evidence only, never canonical ID)."""
    manifest = verify_reep_raw_release(raw_root, release_id)
    release_dir = safe_join_under(raw_root, release_id)
    bridges_path = safe_join_under(release_dir, "bridges.parquet")
    entities_path = safe_join_under(release_dir, "entities.parquet")
    bridges_sha = manifest["files"]["bridges.parquet"]["sha256"]
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    # Atomic replace of this release_id slice so a read error never wipes prior rows.
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM ref_reep_bridge WHERE release_id = ?", [release_id])

        params: list = [release_id, bridges_sha, now, str(bridges_path), str(entities_path)]
        provider_filter = ""
        if providers:
            placeholders = ", ".join("?" for _ in providers)
            provider_filter = f"WHERE b.provider IN ({placeholders})"
            params.extend(providers)

        con.execute(
            f"""
            INSERT INTO ref_reep_bridge (
                release_id, reep_id, provider, namespace, external_id,
                entity_type, canonical_name, gender, country, raw_sha256, loaded_at
            )
            SELECT
                ? AS release_id,
                b.reep_id,
                b.provider,
                b.namespace,
                b.external_id,
                b.entity_type,
                e.canonical_name,
                e.gender,
                e.country,
                ? AS raw_sha256,
                ? AS loaded_at
            FROM read_parquet(?) AS b
            LEFT JOIN read_parquet(?) AS e
                ON e.reep_id = b.reep_id
            {provider_filter}
            """,
            params,
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    count = con.execute(
        "SELECT COUNT(*) FROM ref_reep_bridge WHERE release_id = ?",
        [release_id],
    ).fetchone()[0]
    return int(count)
