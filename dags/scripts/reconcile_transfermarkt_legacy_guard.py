"""Audited, fail-closed reconciler for unacknowledged pre-upgrade Transfermarkt core guards.

When a pre-upgrade finished write-journal intent lost both its local receipt and
warehouse receipt (for example, an abandoned smoke write before the write-journal
upgrade), ``native_writer._finished_legacy_scopes`` fails closed for the entire
anchored Bronze table with ``finished pre-upgrade acknowledgement is still pending``.

This script proves the exact scopes touched by that legacy intent from Iceberg
snapshot history bounded by a verified succeeding intent's immutable pre-write
anchor, then (only with ``--apply`` under the approved shared writer lock) writes
the immutable ``guard-inventories/<intent>.json`` and publishes
``legacy-scopes/<table>/<intent>.json`` so those proven scopes remain permanently
fenced while unrelated scopes on the table can proceed cleanly.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
import re
import sys
from typing import Any

if __name__ == "__main__" and not __package__:
    _PROJECT = Path(__file__).resolve().parents[2]
    sys.path[:0] = [str(_PROJECT), str(_PROJECT / "dags")]

from dags.scripts import run_transfermarkt_core as core_cli
from scrapers.transfermarkt import core, native_writer, write_journal


MISSING_ACK_SENTINEL_PREFIX = "missing-pre-upgrade-acknowledgement:"
_SAFE_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")


def _require_safe_ident(name: str, kind: str) -> str:
    if not isinstance(name, str) or not _SAFE_IDENT_RE.fullmatch(name):
        raise ValueError(f"Unsafe {kind} identifier: {name!r}")
    return name


def _is_int_not_bool(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _contract_for_table(table: str) -> dict[str, Any]:
    """Resolve the unique replace-mode Transfermarkt core entity contract for a Bronze table."""
    _require_safe_ident(table, "table")
    matches = [
        entity for entity in core.CORE_ENTITIES if core.CORE_TABLES[entity] == table
    ]
    if not matches:
        raise ValueError(f"Unknown Transfermarkt core Bronze table: {table!r}")
    if len(matches) != 1:
        raise ValueError(f"Ambiguous Transfermarkt core Bronze table {table!r}: {matches}")
    entity = matches[0]
    write_mode = core.CORE_WRITE_MODES[entity]
    if write_mode not in {"replace", "merge"}:
        raise ValueError(
            f"Unsupported write_mode {write_mode!r} for {table!r}; only 'replace' or 'merge' tables can be reconciled"
        )
    scope_columns = tuple(core.CORE_SCOPE_COLUMNS[entity])
    if not scope_columns:
        raise ValueError(f"Entity {entity!r} has empty scope_columns")
    for column in scope_columns:
        _require_safe_ident(column, "scope column")
    return {
        "entity": entity,
        "table": table,
        "write_mode": write_mode,
        "scope_columns": scope_columns,
    }


def _canonical_scope_from_values(
    scope_columns: tuple[str, ...], values: Sequence[Any]
) -> str:
    if len(values) != len(scope_columns):
        raise ValueError(
            f"Expected {len(scope_columns)} scope values for {scope_columns}, got {len(values)}"
        )
    pairs: list[list[str]] = []
    for col, raw_val in zip(scope_columns, values, strict=True):
        if raw_val is None or isinstance(raw_val, bool):
            raise ValueError(f"Invalid scope value for {col!r}: {raw_val!r}")
        text = str(raw_val).strip()
        if not text:
            raise ValueError(f"Empty scope value for {col!r}")
        pairs.append([col, text])
    return write_journal._canonical(pairs).decode("utf-8")


def _validate_extra_scope(scope_json: str, scope_columns: tuple[str, ...]) -> str:
    """Validate and canonicalize an operator-supplied extra fenced scope JSON array."""
    try:
        parsed = json.loads(scope_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid --extra-scope JSON: {exc}") from exc
    if not isinstance(parsed, list) or len(parsed) != len(scope_columns):
        raise ValueError(
            f"--extra-scope must be a JSON list of {len(scope_columns)} [column, value] pairs"
        )
    cols: list[str] = []
    vals: list[str] = []
    for item in parsed:
        if (
            not isinstance(item, list)
            or len(item) != 2
            or not isinstance(item[0], str)
            or not isinstance(item[1], str)
            or not item[1].strip()
        ):
            raise ValueError(f"Malformed --extra-scope entry: {item!r}")
        cols.append(item[0])
        vals.append(item[1].strip())
    if tuple(cols) != scope_columns:
        raise ValueError(
            f"--extra-scope columns {tuple(cols)!r} do not match expected {scope_columns!r}"
        )
    return write_journal._canonical(
        [[c, v] for c, v in zip(cols, vals, strict=True)]
    ).decode("utf-8")


def _query(connection: Any, sql: str, params: Sequence[Any] | None = None) -> list[Any]:
    cursor = connection.cursor()
    try:
        return native_writer._query_rows(cursor, sql, params)
    finally:
        cursor.close()


def _find_corroborating_anchor(
    *,
    history: Sequence[Mapping[str, Any]],
    intent_digest: str,
    digest: str,
    table: str,
    window_candidate_ids: Sequence[int],
    corroborating_intent: str | None,
) -> tuple[str, int]:
    """Find the earliest verified succeeding intent whose immutable anchor bounds the window."""
    rank = {snap_id: idx for idx, snap_id in enumerate(window_candidate_ids)}
    matches: list[tuple[int, str, int]] = []
    for other in history:
        other_intent = other.get("digest")
        if not isinstance(other_intent, str) or other_intent == intent_digest:
            continue
        if corroborating_intent is not None and other_intent != corroborating_intent:
            continue
        if other.get("status") != "finished":
            continue
        other_identity = other.get("identity") or {}
        other_digest = other_identity.get("digest")
        if not isinstance(other_digest, str) or not other_digest or other_digest == digest:
            continue
        other_receipt = write_journal.read_receipt(other_digest)
        if other_receipt is None:
            continue
        other_completion = write_journal.completed_intent(other_intent)
        if not write_journal.acknowledgement_bound(
            other_digest, other_receipt, other_identity.get("run_id"), other_completion
        ):
            continue
        if not write_journal.acknowledgement_matches_inventory(other_digest, other_receipt):
            continue
        other_anchors = write_journal.read_snapshot_anchors(other_digest)
        anchored_snap = other_anchors.get(table)
        if _is_int_not_bool(anchored_snap) and anchored_snap in rank:
            matches.append((rank[anchored_snap], other_intent, anchored_snap))

    if not matches:
        detail = (
            f"corroborating intent {corroborating_intent!r}"
            if corroborating_intent is not None
            else "any verified intent"
        )
        raise ValueError(
            f"No verified corroborating intent anchor found for {table!r} snapshot window ({detail})"
        )
    matches.sort(key=lambda item: (item[0], item[1]))
    _, chosen_intent, chosen_snap = matches[0]
    return chosen_intent, chosen_snap


def discover_legacy_guard_plan(
    connection: Any,
    *,
    intent_digest: str,
    corroborating_intent: str | None = None,
    extra_scopes: Sequence[str] = (),
) -> dict[str, Any]:
    """Build and verify an immutable legacy guard-inventory plan without mutating disk."""
    if not isinstance(intent_digest, str) or not intent_digest.strip():
        raise ValueError("intent_digest must be a non-empty string")
    intent_digest = intent_digest.strip()

    history = list(write_journal.guard_history())
    matching = [entry for entry in history if entry.get("digest") == intent_digest]
    if not matching:
        raise ValueError(f"Intent {intent_digest!r} not found in write-journal guard history")
    entry = matching[-1]
    if entry.get("status") != "finished":
        raise ValueError(
            f"Intent {intent_digest!r} has status {entry.get('status')!r}; expected 'finished'"
        )
    identity = entry.get("identity") or {}
    digest = identity.get("digest")
    run_id = identity.get("run_id")
    if not isinstance(digest, str) or not digest:
        raise ValueError(f"Intent {intent_digest!r} is missing identity.digest")
    if not isinstance(run_id, str) or not run_id:
        raise ValueError(f"Intent {intent_digest!r} is missing identity.run_id")
    if write_journal.read_receipt(digest) is not None:
        raise ValueError(
            f"Local receipt already exists for {digest!r}; use normal native_writer recovery"
        )
    inventory_path = write_journal._record_path("guard-inventories", intent_digest)
    if inventory_path.exists():
        raise ValueError(
            f"Guard inventory already exists for {intent_digest!r}; refusing overwrite"
        )

    anchors = write_journal.read_snapshot_anchors(digest)
    target_tables = sorted(
        t
        for t in anchors
        if t not in {native_writer._RECEIPTS_ANCHOR_NAME, native_writer._PAGES_ANCHOR_NAME}
    )
    if len(target_tables) != 1:
        raise ValueError(
            f"Expected exactly 1 anchored Bronze table for {intent_digest!r}, found {target_tables!r}"
        )
    table = target_tables[0]
    before_snapshot = anchors[table]
    if before_snapshot is not None and not _is_int_not_bool(before_snapshot):
        raise ValueError(
            f"Invalid pre-write snapshot anchor for {table!r}: {before_snapshot!r}"
        )
    contract = _contract_for_table(table)
    scope_columns: tuple[str, ...] = contract["scope_columns"]
    full_table = f"iceberg.bronze.{table}"

    # Verify zero bound ops receipts exist for this intent identity.
    ops_rows = _query(
        connection,
        f"SELECT receipt_id, plan_sha256, run_id FROM {native_writer.CORE_RECEIPTS_TABLE} "
        "WHERE run_id = ? AND target_table = ?",
        (run_id, full_table),
    )
    bound_ops = [
        row
        for row in ops_rows
        if row[0] == native_writer._receipt_id(row[1], row[2], digest)
    ]
    if bound_ops:
        raise ValueError(
            f"Bound warehouse receipt already exists for {intent_digest!r}; use normal native_writer recovery"
        )

    # Read Iceberg snapshot history in chronological order.
    snap_rows = _query(
        connection,
        f'SELECT snapshot_id, committed_at, operation FROM iceberg.bronze."{table}$snapshots" '
        "ORDER BY committed_at ASC",
    )
    if not snap_rows:
        raise ValueError(f"No Iceberg snapshots found for {full_table!r}")
    snapshot_ids: list[int] = []
    for row in snap_rows:
        snap_val = row[0]
        if isinstance(snap_val, bool):
            raise ValueError(f"Invalid snapshot_id in {full_table!r}: {snap_val!r}")
        snapshot_ids.append(int(snap_val))

    if before_snapshot is not None:
        if before_snapshot not in snapshot_ids:
            raise ValueError(
                f"Pre-write anchor snapshot {before_snapshot} not found in {full_table!r} history"
            )
        start_idx = snapshot_ids.index(before_snapshot) + 1
        window_candidate_ids = snapshot_ids[start_idx:]
    else:
        window_candidate_ids = list(snapshot_ids)

    if not window_candidate_ids:
        raise ValueError(f"No post-anchor snapshots found for {full_table!r}")

    chosen_corroborating_intent, corroborated_snapshot = _find_corroborating_anchor(
        history=history,
        intent_digest=intent_digest,
        digest=digest,
        table=table,
        window_candidate_ids=window_candidate_ids,
        corroborating_intent=corroborating_intent,
    )
    end_idx = window_candidate_ids.index(corroborated_snapshot)
    window_snap_ids = window_candidate_ids[: end_idx + 1]

    cols_sql = ", ".join(scope_columns)
    observed_scopes: set[str] = set()
    scopes_by_snapshot: dict[str, list[str]] = {}
    for snap_id in window_snap_ids:
        rows = _query(
            connection,
            f"SELECT DISTINCT {cols_sql} FROM {full_table} FOR VERSION AS OF {int(snap_id)} "
            "WHERE run_id = ?",
            (run_id,),
        )
        snap_scopes = sorted(
            _canonical_scope_from_values(scope_columns, row) for row in rows
        )
        scopes_by_snapshot[str(snap_id)] = snap_scopes
        observed_scopes.update(snap_scopes)

    if not observed_scopes:
        raise ValueError(
            f"No scopes observed for run_id={run_id!r} in corroborated snapshot window {window_snap_ids}"
        )

    current_rows = _query(
        connection,
        f"SELECT DISTINCT {cols_sql} FROM {full_table} WHERE run_id = ?",
        (run_id,),
    )
    current_scopes = {
        _canonical_scope_from_values(scope_columns, row) for row in current_rows
    }
    uncorroborated = current_scopes - observed_scopes
    if uncorroborated:
        raise ValueError(
            f"Current table {full_table!r} contains uncorroborated scopes for run_id={run_id!r}: "
            f"{sorted(uncorroborated)}"
        )

    validated_extra = {
        _validate_extra_scope(item, scope_columns) for item in extra_scopes
    }
    fenced_scopes = sorted(observed_scopes | validated_extra)

    inventory_record = {
        "intent": intent_digest,
        "digest": digest,
        "acknowledgement": MISSING_ACK_SENTINEL_PREFIX + intent_digest,
        "guards": {
            table: {
                "table": table,
                "digest": digest,
                "warehouse": digest,
                "scopes": fenced_scopes,
            }
        },
    }

    return {
        "intent": intent_digest,
        "digest": digest,
        "run_id": run_id,
        "table": table,
        "entity": contract["entity"],
        "scope_columns": list(scope_columns),
        "before_snapshot": before_snapshot,
        "corroborating_intent": chosen_corroborating_intent,
        "corroborated_snapshot": corroborated_snapshot,
        "window_snapshots": [int(s) for s in window_snap_ids],
        "scopes_by_snapshot": scopes_by_snapshot,
        "observed_scopes": sorted(observed_scopes),
        "extra_scopes": sorted(validated_extra),
        "fenced_scopes": fenced_scopes,
        "current_scopes_for_run_id": sorted(current_scopes),
        "inventory_record": inventory_record,
    }


def apply_legacy_guard_plan(
    plan: Mapping[str, Any], *, require_shared_lock: bool = True
) -> dict[str, Any]:
    """Persist an audited legacy guard inventory and publish its scope guards."""
    intent_digest = str(plan.get("intent") or "").strip()
    digest = str(plan.get("digest") or "").strip()
    table = str(plan.get("table") or "").strip()
    inventory_record = plan.get("inventory_record")
    if not intent_digest or not digest or not table or not isinstance(inventory_record, Mapping):
        raise ValueError("Malformed legacy guard reconciliation plan")
    if inventory_record.get("intent") != intent_digest or inventory_record.get("digest") != digest:
        raise ValueError("Inventory record identity disagrees with plan")
    guards = inventory_record.get("guards")
    if not isinstance(guards, Mapping) or table not in guards or not guards[table].get("scopes"):
        raise ValueError("Inventory record guards must contain non-empty scopes for target table")
    if not isinstance(inventory_record.get("acknowledgement"), str) or not inventory_record[
        "acknowledgement"
    ].startswith(MISSING_ACK_SENTINEL_PREFIX):
        raise ValueError("Inventory record acknowledgement must carry missing-ack sentinel")

    if require_shared_lock and not native_writer.shared_writer_lock_ready():
        raise RuntimeError("Transfermarkt shared writer lock is not ready")

    with native_writer.writer_lock():
        if write_journal.read_receipt(digest) is not None:
            raise ValueError(
                f"Local receipt appeared for {digest!r}; aborting reconciliation"
            )
        inventory_path = write_journal._record_path("guard-inventories", intent_digest)
        if inventory_path.exists():
            raise ValueError(
                f"Guard inventory already exists for {intent_digest!r}; refusing overwrite"
            )
        write_journal._immutable_record(inventory_path, dict(inventory_record))
        migration = {"digest": digest, "intent": intent_digest}
        native_writer._publish_scope_guards(migration, dict(guards))

        readback_inventory = write_journal._read_record(inventory_path)
        if write_journal._canonical(readback_inventory) != write_journal._canonical(
            dict(inventory_record)
        ):
            raise RuntimeError("Guard inventory readback differs")

        legacy_scope_path = write_journal._record_path(
            f"legacy-scopes/{table}", intent_digest
        )
        readback_guard = write_journal._read_record(legacy_scope_path)
        if write_journal._canonical(readback_guard) != write_journal._canonical(
            dict(guards[table])
        ):
            raise RuntimeError("Published legacy-scope guard readback differs")

    return {
        "applied": True,
        "intent": intent_digest,
        "digest": digest,
        "table": table,
        "inventory_path": str(inventory_path),
        "legacy_scope_path": str(legacy_scope_path),
        "fenced_scopes": list(guards[table]["scopes"]),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Audit and optionally narrow an unacknowledged pre-upgrade Transfermarkt "
            "core write-journal guard using Iceberg snapshot history."
        )
    )
    parser.add_argument(
        "--intent",
        required=True,
        help="Finished pre-upgrade intent digest in write-journal/index.jsonl",
    )
    parser.add_argument(
        "--corroborating-intent",
        default=None,
        help="Optional verified succeeding intent digest whose anchor bounds the snapshot window",
    )
    parser.add_argument(
        "--extra-scope",
        action="append",
        default=[],
        help="Optional extra canonical scope JSON array (e.g. '[[\"player_id\",\"262749\"]]') to fence conservatively",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write immutable guard-inventories and legacy-scopes records (default: dry-run only)",
    )
    parser.add_argument("--trino-host", default=None)
    parser.add_argument("--trino-port", type=int, default=None)
    parser.add_argument("--trino-user", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    connection = None
    try:
        write_opts = core_cli._write_options(
            argparse.Namespace(
                trino_host=args.trino_host,
                trino_port=args.trino_port,
                trino_user=args.trino_user,
            )
        )
        connection = write_opts["connection_factory"]()
        plan = discover_legacy_guard_plan(
            connection,
            intent_digest=args.intent,
            corroborating_intent=args.corroborating_intent,
            extra_scopes=args.extra_scope,
        )
        output: dict[str, Any] = {"mode": "apply" if args.apply else "dry_run", "plan": plan}
        if args.apply:
            output["result"] = apply_legacy_guard_plan(plan, require_shared_lock=True)
        print(json.dumps(output, ensure_ascii=False, sort_keys=True))
        return 0
    except (OSError, KeyError, TypeError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")
    finally:
        if connection is not None and hasattr(connection, "close"):
            try:
                connection.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
