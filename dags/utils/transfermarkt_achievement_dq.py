"""Zero-Trino PyIceberg achievements coverage and physical reconciliation DQ."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from typing import Any

from scrapers.transfermarkt import core
from scrapers.transfermarkt.achievement_state import AchievementState
from scrapers.transfermarkt.achievements import AchievementUniverse
from scrapers.transfermarkt.writer import is_missing_iceberg_table_error

CONCLUSIVE = {"observed_present", "observed_empty"}
_REQUIRED_LINEAGE = (
    "recipient_type", "recipient_id", "source_capture_id", "source_row_id",
    "source_url", "source_body_hash", "raw_capture_id", "source_endpoint",
    "scope_id", "cycle_id", "captured_at", "observed_at", "extracted_at",
    "observation_status", "parser_revision", "schema_revision", "run_id",
    "universe_version", "_batch_id", "_ingested_at",
)
_ACHIEVEMENT_KEY = core.CORE_NATURAL_KEYS["achievement_observations"]


def build_achievement_dq(
    universe: AchievementUniverse,
    state: AchievementState,
    *,
    reconciliation_violations: int,
    evaluated_at: datetime,
) -> dict[str, Any]:
    if evaluated_at.tzinfo is None or evaluated_at.utcoffset() is None:
        raise ValueError("DQ evaluation time must be timezone-aware")
    manifest = universe.assessment_manifest_id
    assessment = state.assessment(manifest)
    if assessment is None:
        raise ValueError("assessment is not registered")
    counts = state.counts(manifest)
    verified = state.verified_recipients(manifest)
    per_type: dict[str, dict[str, Any]] = {}
    for kind in ("player", "club", "coach"):
        expected = sum(item.recipient_type == kind for item in universe.recipients)
        conclusive = sum(
            item.recipient_type == kind
            and (kind, item.recipient_id) in verified
            for item in universe.recipients
        )
        unresolved = expected - conclusive
        per_type[kind] = {
            "expected": expected,
            "conclusive": conclusive,
            "unresolved": unresolved,
            "conclusive_rate": conclusive / expected if expected else None,
            "unresolved_rate": unresolved / expected if expected else None,
            "status_counts": counts.get(kind, {}),
        }
    active_types = [item for item in per_type.values() if item["expected"] > 0]
    coverage_passed = bool(active_types) and all(
        item["conclusive_rate"] >= 0.95 and item["unresolved_rate"] <= 0.05
        for item in active_types
    )
    completed = assessment["completed_at"] is not None
    return {
        "version": "tm-achievement-dq-v2",
        "assessment_manifest_id": manifest,
        "universe_version": universe.universe_version,
        "evaluated_at": evaluated_at.astimezone(timezone.utc).isoformat(),
        "completed": completed,
        "per_type": per_type,
        "verified_recipients": len(verified),
        "reconciliation_violations": reconciliation_violations,
        "status": "GREEN" if completed and coverage_passed and reconciliation_violations == 0 else "RED",
    }


def _norm(value: Any) -> str:
    return "" if value is None else str(value)


def count_achievement_reconciliation_violations(
    py_writer: Any,
    universe: AchievementUniverse,
    state: AchievementState,
) -> int:
    """Reconcile SQLite verified recipients against Bronze & core receipts via PyIceberg."""
    manifest = universe.assessment_manifest_id
    try:
        bronze_arrow = py_writer.scan_keys(
            "bronze",
            "transfermarkt_achievement_observations",
            tuple(dict.fromkeys((*_ACHIEVEMENT_KEY, *_REQUIRED_LINEAGE))),
        )
        bronze_rows = bronze_arrow.to_pylist()
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        bronze_rows = []

    try:
        receipts_arrow = py_writer.scan_keys(
            "ops",
            "transfermarkt_core_receipts_v1",
            ("receipt_id", "entity", "source_capture_id", "row_count", "observation_status"),
            scope_filter={"entity": "achievement_observations"},
        )
        receipt_rows = receipts_arrow.to_pylist()
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        receipt_rows = []

    violations = 0
    seen_keys: set[tuple[str, ...]] = set()
    physical_counts: Counter[tuple[str, str, str]] = Counter()
    for row in bronze_rows:
        if any(row.get(col) is None or row.get(col) == "" for col in _REQUIRED_LINEAGE):
            violations += 1
        nk = tuple(_norm(row.get(col)) for col in _ACHIEVEMENT_KEY)
        if nk in seen_keys:
            violations += 1
        else:
            seen_keys.add(nk)
        capture_key = (
            _norm(row.get("recipient_type")),
            _norm(row.get("recipient_id")),
            _norm(row.get("source_capture_id")),
        )
        physical_counts[capture_key] += 1

    receipts_by_id = {str(r["receipt_id"]): r for r in receipt_rows if r.get("receipt_id")}
    state_rows = state.connection.execute(
        "SELECT recipient_type, recipient_id, status, source_capture_id, receipt_id "
        "FROM recipients WHERE manifest_id=? AND status IN ('observed_present','observed_empty')",
        (manifest,),
    ).fetchall()
    for r_type, r_id, r_status, capture_id, receipt_id in state_rows:
        receipt = receipts_by_id.get(str(receipt_id or ""))
        if receipt is None:
            violations += 1
            continue
        if str(receipt.get("source_capture_id") or "") != str(capture_id or ""):
            violations += 1
            continue
        if str(receipt.get("observation_status") or "") != str(r_status or ""):
            violations += 1
            continue
        expected_rows = int(receipt.get("row_count") or 0)
        actual_rows = physical_counts[(str(r_type), str(r_id), str(capture_id))]
        if r_status == "observed_empty":
            if expected_rows != 0 or actual_rows != 0:
                violations += 1
        else:
            if expected_rows <= 0 or actual_rows != expected_rows:
                violations += 1
    return violations


def run_achievement_dq(
    py_writer: Any,
    universe: AchievementUniverse,
    state: AchievementState,
    *,
    evaluated_at: datetime | None = None,
) -> dict[str, Any]:
    violations = count_achievement_reconciliation_violations(py_writer, universe, state)
    return build_achievement_dq(
        universe,
        state,
        reconciliation_violations=violations,
        evaluated_at=evaluated_at or datetime.now(timezone.utc),
    )
