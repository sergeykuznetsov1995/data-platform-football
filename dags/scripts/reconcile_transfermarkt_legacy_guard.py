"""Audited, fail-closed reconciler for unacknowledged pre-upgrade Transfermarkt core guards.

When a pre-upgrade finished write-journal intent on a merge-mode table lost both
its local receipt and warehouse receipt (for example, an abandoned smoke write
before the write-journal upgrade), ``native_writer._finished_legacy_scopes`` fails
closed for the entire anchored Bronze table with
``finished pre-upgrade acknowledgement is still pending``.

This script proves the exact scopes touched by that legacy intent from an unbroken
Iceberg ``parent_id`` lineage of append-only snapshots bounded by a verified
succeeding intent whose ``index.jsonl`` start strictly follows the legacy intent's
finish, then (only with ``--apply`` under the approved shared writer lock) writes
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
    """Resolve the unique merge-mode Transfermarkt core entity contract for a Bronze table."""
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
    if write_mode != "merge":
        raise ValueError(
            f"Unsupported write_mode {write_mode!r} for {table!r}; only 'merge' tables can be reconciled safely"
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


def _read_index_history_readonly() -> dict[str, dict[str, Any]]:
    """Read write-journal/index.jsonl without performing any disk writes.

    Preserves exact 1-based line indices of ``pending`` and ``finished`` records
    so callers can prove strict causal ordering between intents.
    """
    index_path = write_journal._index_path()
    if not index_path.exists():
        raise ValueError(f"Write-journal index not found: {index_path}")
    records: dict[str, dict[str, Any]] = {}
    with index_path.open("r", encoding="utf-8") as fh:
        for line_no, raw in enumerate(fh, 1):
            text = raw.strip()
            if not text:
                continue
            row = json.loads(text)
            if not isinstance(row, dict):
                raise ValueError(f"Malformed index.jsonl line {line_no}")
            intent = row.get("digest")
            status = row.get("status")
            if not isinstance(intent, str) or not intent:
                raise ValueError(f"Missing intent digest at index.jsonl line {line_no}")
            entry = records.setdefault(
                intent,
                {
                    "digest": intent,
                    "status": None,
                    "identity": {},
                    "pending_line": None,
                    "finished_line": None,
                },
            )
            if isinstance(row.get("identity"), dict) and row["identity"]:
                if entry["identity"] and entry["identity"] != row["identity"]:
                    raise ValueError(
                        f"Conflicting identity for intent {intent!r} in index.jsonl"
                    )
                entry["identity"] = dict(row["identity"])
            if status == "pending" and entry["pending_line"] is None:
                entry["pending_line"] = line_no
            if status == "finished":
                entry["finished_line"] = line_no
            if isinstance(status, str):
                entry["status"] = status

    # Cross-check any persisted finished-identities record read-only.
    fin_dir = write_journal._root() / "finished-identities"
    if fin_dir.exists():
        for path in fin_dir.glob("*.json"):
            saved = write_journal._read_record(path)
            intent = saved.get("digest")
            if intent in records and isinstance(saved.get("identity"), dict):
                if not records[intent]["identity"]:
                    records[intent]["identity"] = dict(saved["identity"])
                elif records[intent]["identity"] != saved["identity"]:
                    raise ValueError(
                        f"finished-identities differs from index.jsonl for {intent!r}"
                    )
    return records


def _walk_parent_chain(
    *,
    by_id: Mapping[int, tuple[int | None, Any, str]],
    start_snapshot: int,
    before_snapshot: int | None,
    table: str,
) -> list[int]:
    """Walk Iceberg parent_id links strictly backwards from start_snapshot to before_snapshot.

    Fails closed on any cycle, missing/expired parent, or non-append operation.
    """
    chain_rev: list[int] = []
    seen: set[int] = set()
    curr: int | None = start_snapshot
    while curr is not None and curr != before_snapshot:
        if curr in seen:
            raise ValueError(f"Cycle detected in {table!r} Iceberg snapshot lineage at {curr}")
        if curr not in by_id:
            raise ValueError(
                f"Broken or expired Iceberg snapshot lineage in {table!r}: missing snapshot {curr}"
            )
        seen.add(curr)
        parent_id, _committed_at, operation = by_id[curr]
        op_norm = str(operation or "").strip().lower()
        if op_norm != "append":
            raise ValueError(
                f"Snapshot {curr} in {table!r} window has operation {operation!r}; "
                "only 'append' snapshots are provably lossless for reconciliation"
            )
        chain_rev.append(curr)
        curr = parent_id

    if before_snapshot is None:
        if curr is not None:
            raise ValueError(
                f"Expected root snapshot (parent_id IS NULL) for {table!r} with before_snapshot=None"
            )
    else:
        if curr != before_snapshot:
            raise ValueError(
                f"Snapshot {start_snapshot} in {table!r} does not descend from before_snapshot={before_snapshot}"
            )

    if not chain_rev:
        raise ValueError(f"Empty snapshot window between {before_snapshot} and {start_snapshot}")
    chain_rev.reverse()
    return chain_rev


def _find_corroborating_anchor(
    *,
    index_records: Mapping[str, Mapping[str, Any]],
    intent_digest: str,
    target_finished_line: int,
    digest: str,
    table: str,
    by_id: Mapping[int, tuple[int | None, Any, str]],
    before_snapshot: int | None,
    corroborating_intent: str | None,
) -> tuple[str, int, list[int]]:
    """Find the earliest verified succeeding intent that started strictly after intent_digest finished."""
    matches: list[tuple[int, str, int, list[int]]] = []
    for other_intent, other in index_records.items():
        if other_intent == intent_digest:
            continue
        if corroborating_intent is not None and other_intent != corroborating_intent:
            continue
        if other.get("status") != "finished":
            continue
        other_pending_line = other.get("pending_line")
        if not isinstance(other_pending_line, int) or other_pending_line <= target_finished_line:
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
        if not _is_int_not_bool(anchored_snap) or anchored_snap not in by_id:
            continue
        try:
            chain = _walk_parent_chain(
                by_id=by_id,
                start_snapshot=anchored_snap,
                before_snapshot=before_snapshot,
                table=table,
            )
        except ValueError:
            if corroborating_intent is not None:
                raise
            continue
        matches.append((len(chain), other_intent, anchored_snap, chain))

    if not matches:
        detail = (
            f"corroborating intent {corroborating_intent!r}"
            if corroborating_intent is not None
            else "any verified succeeding intent"
        )
        raise ValueError(
            f"No verified corroborating intent anchor found for {table!r} snapshot window ({detail})"
        )
    matches.sort(key=lambda item: (item[0], item[1]))
    _, chosen_intent, chosen_snap, chosen_chain = matches[0]
    return chosen_intent, chosen_snap, chosen_chain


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

    index_records = _read_index_history_readonly()
    entry = index_records.get(intent_digest)
    if entry is None:
        raise ValueError(f"Intent {intent_digest!r} not found in write-journal index.jsonl")
    if entry.get("status") != "finished" or entry.get("finished_line") is None:
        raise ValueError(
            f"Intent {intent_digest!r} has status {entry.get('status')!r}; expected 'finished'"
        )
    if (write_journal._root() / f"{intent_digest}.json").exists():
        raise ValueError(
            f"Pending intent file still exists for {intent_digest!r}; refusing reconciliation"
        )
    if write_journal.completed_intent(intent_digest) is not None:
        raise ValueError(
            f"Completed-intent record already exists for {intent_digest!r}; use normal native_writer recovery"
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

    # Read Iceberg snapshot history with parent_id lineage.
    snap_rows = _query(
        connection,
        f'SELECT snapshot_id, parent_id, committed_at, operation FROM iceberg.bronze."{table}$snapshots" '
        "ORDER BY committed_at ASC, snapshot_id ASC",
    )
    if not snap_rows:
        raise ValueError(f"No Iceberg snapshots found for {full_table!r}")

    by_id: dict[int, tuple[int | None, Any, str]] = {}
    ordered_snapshot_ids: list[int] = []
    for row in snap_rows:
        snap_val, parent_val, committed_at, operation = row
        if isinstance(snap_val, bool):
            raise ValueError(f"Invalid snapshot_id in {full_table!r}: {snap_val!r}")
        snap_id = int(snap_val)
        if parent_val is None:
            parent_id: int | None = None
        elif isinstance(parent_val, bool):
            raise ValueError(f"Invalid parent_id in {full_table!r}: {parent_val!r}")
        else:
            parent_id = int(parent_val)
        if snap_id in by_id:
            raise ValueError(f"Duplicate snapshot_id {snap_id} in {full_table!r} history")
        by_id[snap_id] = (parent_id, committed_at, str(operation or ""))
        ordered_snapshot_ids.append(snap_id)

    if before_snapshot is not None and before_snapshot not in by_id:
        raise ValueError(
            f"Pre-write anchor snapshot {before_snapshot} not found in {full_table!r} history"
        )

    chosen_corroborating_intent, corroborated_snapshot, window_snap_ids = (
        _find_corroborating_anchor(
            index_records=index_records,
            intent_digest=intent_digest,
            target_finished_line=int(entry["finished_line"]),
            digest=digest,
            table=table,
            by_id=by_id,
            before_snapshot=before_snapshot,
            corroborating_intent=corroborating_intent,
        )
    )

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

    # Verify no later surviving snapshot (after corroborated_snapshot) introduces uncorroborated scopes.
    window_and_before = set(window_snap_ids)
    if before_snapshot is not None:
        window_and_before.add(before_snapshot)
    corrob_idx = ordered_snapshot_ids.index(corroborated_snapshot)
    for later_snap_id in ordered_snapshot_ids[corrob_idx + 1 :]:
        later_rows = _query(
            connection,
            f"SELECT DISTINCT {cols_sql} FROM {full_table} FOR VERSION AS OF {int(later_snap_id)} "
            "WHERE run_id = ?",
            (run_id,),
        )
        later_scopes = {
            _canonical_scope_from_values(scope_columns, row) for row in later_rows
        }
        leaked = later_scopes - observed_scopes
        if leaked:
            raise ValueError(
                f"Later snapshot {later_snap_id} in {full_table!r} contains uncorroborated scopes "
                f"for run_id={run_id!r}: {sorted(leaked)}"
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
    contract = _contract_for_table(table)
    if inventory_record.get("intent") != intent_digest or inventory_record.get("digest") != digest:
        raise ValueError("Inventory record identity disagrees with plan")
    guards = inventory_record.get("guards")
    if not isinstance(guards, Mapping) or set(guards.keys()) != {table}:
        raise ValueError(f"Inventory record guards must target exactly {{{table!r}}}")
    guard = guards[table]
    if (
        not isinstance(guard, Mapping)
        or guard.get("table") != table
        or guard.get("digest") != digest
        or guard.get("warehouse") != digest
        or not isinstance(guard.get("scopes"), list)
        or not guard["scopes"]
    ):
        raise ValueError("Inventory record guard payload is malformed")
    canonical_scopes = [
        _validate_extra_scope(s, contract["scope_columns"]) for s in guard["scopes"]
    ]
    if canonical_scopes != sorted(set(canonical_scopes)):
        raise ValueError("Inventory record guard scopes must be canonical, unique, and sorted")
    if inventory_record.get("acknowledgement") != MISSING_ACK_SENTINEL_PREFIX + intent_digest:
        raise ValueError("Inventory record acknowledgement must match missing-ack sentinel")

    if require_shared_lock and not native_writer.shared_writer_lock_ready():
        raise RuntimeError("Transfermarkt shared writer lock is not ready")

    with native_writer.writer_lock():
        if write_journal.read_receipt(digest) is not None:
            raise ValueError(
                f"Local receipt appeared for {digest!r}; aborting reconciliation"
            )
        if (write_journal._root() / f"{intent_digest}.json").exists():
            raise ValueError(
                f"Pending intent file exists for {intent_digest!r}; aborting reconciliation"
            )
        if write_journal.completed_intent(intent_digest) is not None:
            raise ValueError(
                f"Completed-intent record exists for {intent_digest!r}; aborting reconciliation"
            )

        inventory_path = write_journal._record_path("guard-inventories", intent_digest)
        legacy_scope_path = write_journal._record_path(
            f"legacy-scopes/{table}", intent_digest
        )
        migrated_path = write_journal._record_path("migrated-scopes", intent_digest)
        for label, existing_path in (
            ("guard-inventories", inventory_path),
            (f"legacy-scopes/{table}", legacy_scope_path),
            ("migrated-scopes", migrated_path),
        ):
            if existing_path.exists():
                raise ValueError(
                    f"{label} record already exists for {intent_digest!r}; refusing overwrite"
                )

        write_journal._immutable_record(inventory_path, dict(inventory_record))
        migration = {"digest": digest, "intent": intent_digest}
        native_writer._publish_scope_guards(migration, {table: dict(guard)})

        readback_inventory = write_journal._read_record(inventory_path)
        if write_journal._canonical(readback_inventory) != write_journal._canonical(
            dict(inventory_record)
        ):
            raise RuntimeError("Guard inventory readback differs")

        readback_guard = write_journal._read_record(legacy_scope_path)
        if write_journal._canonical(readback_guard) != write_journal._canonical(dict(guard)):
            raise RuntimeError("Published legacy-scope guard readback differs")

        readback_migration = write_journal._read_record(migrated_path)
        if write_journal._canonical(readback_migration) != write_journal._canonical(migration):
            raise RuntimeError("Published migrated-scopes record readback differs")

    return {
        "applied": True,
        "intent": intent_digest,
        "digest": digest,
        "table": table,
        "inventory_path": str(inventory_path),
        "legacy_scope_path": str(legacy_scope_path),
        "migrated_path": str(migrated_path),
        "fenced_scopes": list(guard["scopes"]),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Audit and optionally narrow an unacknowledged pre-upgrade Transfermarkt "
            "core write-journal guard using Iceberg snapshot lineage."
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
        help="Write immutable guard-inventories and legacy-scopes records under shared writer lock (default: dry-run only)",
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
        if args.apply:
            if not native_writer.shared_writer_lock_ready():
                raise RuntimeError("Transfermarkt shared writer lock is not ready")
            with native_writer.writer_lock():
                plan = discover_legacy_guard_plan(
                    connection,
                    intent_digest=args.intent,
                    corroborating_intent=args.corroborating_intent,
                    extra_scopes=args.extra_scope,
                )
                result = apply_legacy_guard_plan(plan, require_shared_lock=False)
            output: dict[str, Any] = {"mode": "apply", "plan": plan, "result": result}
        else:
            plan = discover_legacy_guard_plan(
                connection,
                intent_digest=args.intent,
                corroborating_intent=args.corroborating_intent,
                extra_scopes=args.extra_scope,
            )
            output = {"mode": "dry_run", "plan": plan}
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
