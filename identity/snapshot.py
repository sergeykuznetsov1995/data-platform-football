"""Input slice manifest, completeness guard, and Silver rebuild lock checks (R2)."""

from __future__ import annotations

import hashlib
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Mapping, Sequence

import duckdb
from ulid import ULID

from scrapers.base.atomic_state import atomic_write_json


class InputCompletenessError(RuntimeError):
    """Raised when an input Silver slice shrinks beyond the permitted threshold."""


class SilverRebuildInProgressError(RuntimeError):
    """Raised when attempting to read a Silver source currently being rebuilt."""


@dataclass(frozen=True)
class TableSliceEntry:
    table_name: str
    snapshot_id: str | None
    row_count: int
    key_hash: str
    parquet_path: str | None = None


@dataclass(frozen=True)
class InputSliceManifest:
    identity_version: str
    run_id: str
    policy_version: str
    algorithm_version: str
    created_at: str
    tables: dict[str, TableSliceEntry]

    def to_dict(self) -> dict:
        return {
            "identity_version": self.identity_version,
            "run_id": self.run_id,
            "policy_version": self.policy_version,
            "algorithm_version": self.algorithm_version,
            "created_at": self.created_at,
            "tables": {k: asdict(v) for k, v in sorted(self.tables.items())},
        }


def compute_key_hash(keys: Iterable[str]) -> str:
    """Deterministic SHA-256 hash over sorted key strings."""
    h = hashlib.sha256()
    for key in sorted(str(k) for k in keys):
        h.update(key.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def build_table_slice_entry(
    table_name: str,
    keys: Sequence[str],
    *,
    snapshot_id: str | None = None,
    parquet_path: str | None = None,
) -> TableSliceEntry:
    return TableSliceEntry(
        table_name=table_name,
        snapshot_id=str(snapshot_id) if snapshot_id is not None else None,
        row_count=len(keys),
        key_hash=compute_key_hash(keys),
        parquet_path=parquet_path,
    )


def verify_input_completeness(
    previous: Mapping[str, TableSliceEntry],
    current: Mapping[str, TableSliceEntry],
    *,
    max_drop_share: float = 0.05,
) -> None:
    """Stop run if any previously non-empty Silver table shrank past max_drop_share."""
    if not (0.0 <= max_drop_share < 1.0):
        raise ValueError(f"max_drop_share must be in [0, 1), got {max_drop_share}")
    violations: list[str] = []
    for table_name, prev in sorted(previous.items()):
        if prev.row_count == 0:
            continue
        curr = current.get(table_name)
        if curr is None:
            violations.append(f"{table_name}: missing in current slice (prev={prev.row_count})")
            continue
        if curr.row_count == 0:
            violations.append(f"{table_name}: dropped to 0 rows (prev={prev.row_count})")
            continue
        drop_share = (prev.row_count - curr.row_count) / prev.row_count
        if drop_share > max_drop_share:
            violations.append(
                f"{table_name}: shrank {prev.row_count} -> {curr.row_count} "
                f"({drop_share:.2%} > {max_drop_share:.2%})"
            )
    if violations:
        raise InputCompletenessError(
            "Input Silver completeness check failed: " + "; ".join(violations)
        )


def check_silver_rebuild_lock(
    sources: Iterable[str],
    active_rebuilds: Mapping[str, bool],
) -> None:
    """Refuse to read Silver tables while their source rebuild lock is active."""
    busy = sorted(src for src in sources if active_rebuilds.get(src, False))
    if busy:
        raise SilverRebuildInProgressError(
            f"Silver rebuild currently in progress for: {', '.join(busy)}"
        )


def record_manifest(con: duckdb.DuckDBPyConnection, manifest: InputSliceManifest) -> None:
    """Append input slice entries into identity_manifest."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    for table_name, entry in sorted(manifest.tables.items()):
        con.execute(
            """
            INSERT INTO identity_manifest (
                manifest_id, identity_version, run_id, table_name, table_role,
                snapshot_id, row_count, key_hash, parquet_path,
                policy_version, algorithm_version, created_at
            ) VALUES (?, ?, ?, ?, 'input_silver', ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                f"man_{str(ULID()).lower()}",
                manifest.identity_version,
                manifest.run_id,
                table_name,
                entry.snapshot_id,
                entry.row_count,
                entry.key_hash,
                entry.parquet_path,
                manifest.policy_version,
                manifest.algorithm_version,
                now,
            ],
        )


def save_manifest_json(manifest: InputSliceManifest, path: Path) -> None:
    atomic_write_json(path, manifest.to_dict())
