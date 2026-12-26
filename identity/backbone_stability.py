"""ID stability snapshot export and weekly measurement helpers (P1 #2885)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

import duckdb

from identity.store import IdentityStore
from scrapers.base.atomic_state import atomic_write_text


def export_active_ref_snapshot(
    store: IdentityStore,
    out_parquet_path: Path,
    *,
    entity_types: Sequence[str] | None = None,
) -> int:
    """Export active source_ref_current mappings to Parquet for stability comparison."""
    out_parquet_path.parent.mkdir(parents=True, exist_ok=True)
    where = ""
    params: list[Any] = []
    if entity_types:
        placeholders = ", ".join("?" for _ in entity_types)
        where = f"WHERE entity_type IN ({placeholders})"
        params.extend(entity_types)
    safe_path = str(out_parquet_path).replace("'", "''")
    store.con.execute(
        f"""
        COPY (
            SELECT source_system, source_id_type, source_scope, source_id,
                   entity_type, entity_id
            FROM source_ref_current
            {where}
            ORDER BY source_system, source_id_type, source_scope, source_id
        ) TO '{safe_path}' (FORMAT PARQUET)
        """,
        params,
    )
    count = int(
        store.con.execute(
            f"SELECT COUNT(*) FROM source_ref_current {where}",
            params,
        ).fetchone()[0]
    )
    return count


def measure_id_stability(
    prev_snapshot_path: Path,
    current_store: IdentityStore,
    *,
    entity_types: Sequence[str] | None = None,
    target_stability: float = 0.9999,
    label: str = "weekly_check",
) -> dict[str, Any]:
    """Compare current live identity store against a prior active ref snapshot."""
    safe_prev = str(prev_snapshot_path).replace("'", "''")
    where = ""
    params: list[Any] = []
    if entity_types:
        placeholders = ", ".join("?" for _ in entity_types)
        where = f"AND p.entity_type IN ({placeholders})"
        params.extend(entity_types)

    rows = current_store.con.execute(
        f"""
        SELECT p.source_system, p.source_id_type, p.source_scope, p.source_id,
               p.entity_type, p.entity_id AS prev_eid, c.entity_id AS curr_eid,
               r.current_entity_id AS redirected_to
        FROM read_parquet('{safe_prev}') AS p
        INNER JOIN source_ref_current AS c
            ON c.source_system = p.source_system
           AND c.source_id_type = p.source_id_type
           AND c.source_scope = p.source_scope
           AND c.source_id = p.source_id
        LEFT JOIN redirect AS r
            ON r.old_entity_id = p.entity_id
        WHERE 1 = 1 {where}
        """,
        params,
    ).fetchall()

    total = len(rows)
    stable = 0
    redirected = 0
    drifted = 0
    for r in rows:
        prev_eid, curr_eid, redir = str(r[5]), str(r[6]), (str(r[7]) if r[7] else None)
        if prev_eid == curr_eid:
            stable += 1
        elif redir == curr_eid:
            redirected += 1
        else:
            drifted += 1

    # Detect ID reuse across different entity_types or deleted/recreated duplicates
    reused_ids = int(
        current_store.con.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT entity_id
                FROM entity
                GROUP BY entity_id
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    )
    # Also check whether any previously merged old_entity_id was reassigned to a brand-new active ref
    reassigned_merged = int(
        current_store.con.execute(
            """
            SELECT COUNT(*)
            FROM source_ref_current AS c
            INNER JOIN redirect AS r
                ON r.old_entity_id = c.asserted_entity_id
            WHERE c.entity_id <> r.current_entity_id
            """
        ).fetchone()[0]
    )
    total_reused = reused_ids + reassigned_merged

    stability_rate = 1.0 if total == 0 else (stable + redirected) / total
    exact_same_rate = 1.0 if total == 0 else stable / total
    return {
        "label": label,
        "measured_at_utc": datetime.now(timezone.utc).isoformat(),
        "prev_snapshot_path": str(prev_snapshot_path),
        "unchanged_keys_total": total,
        "stable_id_keys": stable,
        "redirected_keys": redirected,
        "drifted_keys": drifted,
        "reused_ids": total_reused,
        "stability_rate": round(stability_rate, 6),
        "exact_same_id_rate": round(exact_same_rate, 6),
        "target_stability": target_stability,
        "meets_target": (stability_rate >= target_stability and drifted == 0 and total_reused == 0),
    }


def append_stability_measurement(log_path: Path, measurement: dict[str, Any]) -> None:
    """Append a stability measurement record atomically as JSONL."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    existing = log_path.read_text(encoding="utf-8") if log_path.is_file() else ""
    line = json.dumps(measurement, ensure_ascii=False, sort_keys=True) + "\n"
    atomic_write_text(log_path, existing + line)
