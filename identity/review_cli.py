"""Raw human-decision archive backup/restore and review_item queue triage CLI (P4b #2888).

Treats manual_override, resolved review_item entries, and human decision_log rows as
append-only raw truth:
- Exports atomic JSONL archives with SHA-256 manifest (human_backup_manifest.json).
- Verifies checksums before restore and refuses tampered backups.
- Exports open review_item rows to CSV for human triage (D-tier stays standalone and never blocks).
- Imports reviewed CSV decisions idempotently through decision_log + manual_override,
  never overwriting already-resolved rows.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from identity.ids import SourceRefKey
from identity.lifecycle import (
    apply_manual_override,
    enforce_manual_overrides,
    parse_source_ref_token,
)
from identity.store import IdentityStore
from scrapers.base.atomic_state import atomic_write_json, atomic_write_text
from scrapers.base.safe_raw import safe_join_under

VALID_RESOLUTION_STATUSES: tuple[str, ...] = (
    "resolved_link",
    "resolved_unlink",
    "resolved_split",
    "dismissed",
)

REVIEW_CSV_COLUMNS: tuple[str, ...] = (
    "review_item_id",
    "queue",
    "entity_type",
    "stratum",
    "reason_code",
    "priority",
    "status",
    "left_ref",
    "right_ref",
    "candidate_pair_id",
    "details_json",
    "resolution_status",
    "reviewer",
    "resolution_note",
    "override_action",
    "target_entity_id",
    "secondary_entity_id",
    "evidence_ref",
)

BACKUP_MANIFEST_NAME = "human_backup_manifest.json"
HUMAN_DECISION_LOG_NAME = "decision_log_human.jsonl"


class HumanBackupIntegrityError(RuntimeError):
    """Raised when a human-decision backup archive fails SHA-256 integrity checks."""


@dataclass(frozen=True)
class ReviewImportResult:
    rows_total: int
    skipped_blank: int
    skipped_already_resolved: int
    resolved_count: int
    overrides_applied: int
    backup_manifest_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "rows_total": self.rows_total,
            "skipped_blank": self.skipped_blank,
            "skipped_already_resolved": self.skipped_already_resolved,
            "resolved_count": self.resolved_count,
            "overrides_applied": self.overrides_applied,
            "backup_manifest_path": self.backup_manifest_path,
        }


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _serialize_row_dict(cols: list[str], row: tuple[Any, ...]) -> dict[str, Any]:
    rec: dict[str, Any] = {}
    for k, v in zip(cols, row):
        if isinstance(v, (datetime, date)):
            rec[k] = v.isoformat()
        else:
            rec[k] = v
    return rec


def _count_jsonl_lines(path: Path) -> int:
    if not path.is_file():
        return 0
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines() if line.strip())


def export_human_decisions_archive(store: IdentityStore, backup_dir: Path) -> dict[str, Any]:
    """Export manual_override, review_item, and human decision_log rows with SHA-256 manifest."""
    backup_dir.mkdir(parents=True, exist_ok=True)
    exported = store.export_human_decisions(backup_dir)

    cur = store.con.execute(
        """
        SELECT * FROM decision_log
        WHERE actor <> 'system' OR action = 'override'
        ORDER BY decided_at ASC, decision_id ASC
        """
    )
    cols = [d[0] for d in cur.description]
    lines = [
        json.dumps(_serialize_row_dict(cols, r), ensure_ascii=False, sort_keys=True)
        for r in cur.fetchall()
    ]
    dl_path = safe_join_under(backup_dir, HUMAN_DECISION_LOG_NAME)
    atomic_write_text(dl_path, ("\n".join(lines) + "\n") if lines else "")

    files: dict[str, dict[str, Any]] = {}
    for fname, path in (
        ("manual_override.jsonl", exported["manual_override"]),
        ("review_item.jsonl", exported["review_item"]),
        (HUMAN_DECISION_LOG_NAME, dl_path),
    ):
        files[fname] = {
            "sha256": _sha256_file(path),
            "size_bytes": path.stat().st_size,
            "row_count": _count_jsonl_lines(path),
        }

    manifest = {
        "schema": "identity_human_decisions_backup_v1",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "files": files,
    }
    manifest_path = safe_join_under(backup_dir, BACKUP_MANIFEST_NAME)
    atomic_write_json(manifest_path, manifest)
    manifest["manifest_path"] = str(manifest_path)
    return manifest


def verify_human_decisions_archive(backup_dir: Path) -> dict[str, Any]:
    """Verify SHA-256 checksums of every file listed in human_backup_manifest.json."""
    manifest_path = safe_join_under(backup_dir, BACKUP_MANIFEST_NAME)
    if not manifest_path.is_file():
        raise HumanBackupIntegrityError(f"Missing backup manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files_meta = manifest.get("files") or {}
    if not files_meta:
        raise HumanBackupIntegrityError(f"Empty files section in {manifest_path}")
    for fname, meta in sorted(files_meta.items()):
        fpath = safe_join_under(backup_dir, fname)
        if not fpath.is_file():
            raise HumanBackupIntegrityError(f"Missing backup file: {fpath}")
        actual = _sha256_file(fpath)
        expected = meta.get("sha256")
        if actual != expected:
            raise HumanBackupIntegrityError(
                f"SHA-256 mismatch for {fname}: expected {expected}, got {actual}"
            )
    return manifest


def restore_human_decisions_archive(
    store: IdentityStore,
    backup_dir: Path,
    *,
    apply_overrides: bool = True,
    require_manifest: bool = True,
    run_id: str = "restore_rebuild",
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.1.0",
) -> dict[str, int]:
    """Verify archive checksums, restore append-only human tables, and re-apply manual overrides."""
    manifest_path = safe_join_under(backup_dir, BACKUP_MANIFEST_NAME)
    if require_manifest or manifest_path.is_file():
        verify_human_decisions_archive(backup_dir)

    # Restore human decision_log rows first so manual_override guards can read details_json.
    dl_restored = 0
    dl_path = safe_join_under(backup_dir, HUMAN_DECISION_LOG_NAME)
    if dl_path.is_file():
        allowed_cols = tuple(r[0] for r in store.con.execute("DESCRIBE decision_log").fetchall())
        allowed_set = set(allowed_cols)
        for line in dl_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            unexpected = set(rec.keys()) - allowed_set
            if unexpected:
                raise ValueError(
                    f"Unexpected column(s) in {HUMAN_DECISION_LOG_NAME}: {sorted(unexpected)}"
                )
            exists = store.con.execute(
                "SELECT 1 FROM decision_log WHERE decision_id = ?",
                [rec["decision_id"]],
            ).fetchone()
            if exists is not None:
                continue
            cols = [c for c in allowed_cols if c in rec]
            placeholders = ", ".join("?" for _ in cols)
            store.con.execute(
                f"INSERT INTO decision_log ({', '.join(cols)}) VALUES ({placeholders})",
                [rec[c] for c in cols],
            )
            dl_restored += 1

    base_counts = store.restore_human_decisions(backup_dir)
    reapplied = 0
    if apply_overrides:
        eff = enforce_manual_overrides(
            store,
            run_id=run_id,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
        )
        reapplied = eff["reapplied"]

    return {
        "decision_log_human": dl_restored,
        "manual_override": base_counts.get("manual_override", 0),
        "review_item": base_counts.get("review_item", 0),
        "overrides_reapplied": reapplied,
    }


def _resolve_ref_entity_hint(store: IdentityStore, ref_token: str | None) -> str:
    if not ref_token:
        return ""
    try:
        key = parse_source_ref_token(ref_token)
    except ValueError:
        return ""
    row = store.con.execute(
        """
        SELECT entity_id
        FROM source_ref_current
        WHERE source_system = ?
          AND source_id_type = ?
          AND source_scope = ?
          AND source_id = ?
        LIMIT 1
        """,
        [key.source_system, key.source_id_type, key.source_scope, key.source_id],
    ).fetchone()
    return str(row[0]) if row else ""


def export_review_queue_csv(
    store: IdentityStore,
    out_csv: Path,
    *,
    queue: str | None = None,
    entity_type: str | None = None,
    stratum: str | None = None,
    include_resolved: bool = False,
    limit: int | None = None,
) -> int:
    """Export review_item rows to a triage CSV enriched with live entity_id hints."""
    clauses: list[str] = []
    params: list[Any] = []
    if not include_resolved:
        clauses.append("status = 'open'")
    if queue:
        clauses.append("queue = ?")
        params.append(queue)
    if entity_type:
        clauses.append("entity_type = ?")
        params.append(entity_type)
    if stratum:
        clauses.append("stratum = ?")
        params.append(stratum)

    sql = """
        SELECT review_item_id, queue, entity_type, stratum, reason_code,
               priority, status, left_ref, right_ref, candidate_pair_id,
               details_json, reviewer, resolution_note
        FROM review_item
    """
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY priority DESC, created_at ASC, review_item_id ASC"
    if limit is not None and limit > 0:
        sql += f" LIMIT {int(limit)}"

    rows = store.con.execute(sql, params).fetchall()
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    with out_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(REVIEW_CSV_COLUMNS))
        writer.writeheader()
        for r in rows:
            left_ref = str(r[7]) if r[7] is not None else ""
            right_ref = str(r[8]) if r[8] is not None else ""
            writer.writerow(
                {
                    "review_item_id": str(r[0]),
                    "queue": str(r[1]),
                    "entity_type": str(r[2]),
                    "stratum": str(r[3]) if r[3] is not None else "",
                    "reason_code": str(r[4]),
                    "priority": int(r[5]),
                    "status": str(r[6]),
                    "left_ref": left_ref,
                    "right_ref": right_ref,
                    "candidate_pair_id": str(r[9]) if r[9] is not None else "",
                    "details_json": str(r[10]) if r[10] is not None else "",
                    "resolution_status": "",
                    "reviewer": str(r[11]) if r[11] is not None else "",
                    "resolution_note": str(r[12]) if r[12] is not None else "",
                    "override_action": "",
                    "target_entity_id": _resolve_ref_entity_hint(store, left_ref),
                    "secondary_entity_id": _resolve_ref_entity_hint(store, right_ref),
                    "evidence_ref": "",
                }
            )
    return len(rows)


def import_review_decisions_csv(
    store: IdentityStore,
    decisions_csv: Path,
    *,
    run_id: str = "manual_review",
    backup_dir: Path | None = None,
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.1.0",
) -> ReviewImportResult:
    """Import human review decisions from CSV into decision_log and manual_override idempotently."""
    with decisions_csv.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        rows = list(reader)

    skipped_blank = 0
    skipped_already = 0
    resolved_count = 0
    overrides_applied = 0

    for row in rows:
        res_status = (row.get("resolution_status") or "").strip()
        if not res_status:
            skipped_blank += 1
            continue
        if res_status not in VALID_RESOLUTION_STATUSES:
            raise ValueError(
                f"Invalid resolution_status {res_status!r} for {row.get('review_item_id')!r}; "
                f"expected one of {VALID_RESOLUTION_STATUSES}"
            )
        reviewer = (row.get("reviewer") or "").strip()
        if not reviewer:
            raise ValueError(
                f"Missing reviewer for resolved review_item {row.get('review_item_id')!r}"
            )
        rev_id = (row.get("review_item_id") or "").strip()
        note = (row.get("resolution_note") or "").strip()

        db_row = store.con.execute(
            "SELECT entity_type, reason_code, status, left_ref, right_ref FROM review_item WHERE review_item_id = ?",
            [rev_id],
        ).fetchone()
        if db_row is None:
            raise KeyError(f"Unknown review_item_id: {rev_id!r}")
        if str(db_row[2]) != "open":
            skipped_already += 1
            continue

        entity_type = str(db_row[0])
        orig_reason = str(db_row[1])
        left_ref = (row.get("left_ref") or db_row[3] or "").strip() or None
        right_ref = (row.get("right_ref") or db_row[4] or "").strip() or None
        override_action = (row.get("override_action") or "").strip()
        target_eid = (row.get("target_entity_id") or "").strip() or None
        secondary_eid = (row.get("secondary_entity_id") or "").strip() or None
        evidence_ref = (row.get("evidence_ref") or "").strip() or f"review_item:{rev_id}"

        store.resolve_review_item(
            rev_id,
            resolution_status=res_status,
            reviewer=reviewer,
            note=note,
            run_id=run_id,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
        )
        resolved_count += 1

        # Determine whether to also record an active manual_override
        eff_action = override_action
        if not eff_action and res_status == "resolved_link":
            eff_action = "link"
        elif not eff_action and res_status == "resolved_unlink":
            eff_action = "unlink"

        if eff_action:
            ov_key: SourceRefKey | None = None
            if eff_action == "link":
                if not target_eid and left_ref:
                    target_eid = _resolve_ref_entity_hint(store, left_ref) or None
                if not secondary_eid and right_ref:
                    secondary_eid = _resolve_ref_entity_hint(store, right_ref) or None
                if target_eid and not secondary_eid and right_ref:
                    try:
                        ov_key = parse_source_ref_token(right_ref)
                    except ValueError:
                        ov_key = None
            elif eff_action == "unlink":
                candidate_ref = right_ref or left_ref
                if candidate_ref:
                    try:
                        ov_key = parse_source_ref_token(candidate_ref)
                    except ValueError:
                        ov_key = None
                if left_ref and right_ref and candidate_ref == right_ref and not (row.get("evidence_ref") or "").strip():
                    evidence_ref = f"pair_block:{left_ref}"

            if (eff_action == "link" and target_eid and (secondary_eid or ov_key)) or (
                eff_action == "unlink" and ov_key is not None
            ) or (eff_action == "promote_provisional" and target_eid is not None):
                apply_manual_override(
                    store,
                    action=eff_action,
                    entity_type=entity_type,
                    reason=note or f"review_{res_status}:{orig_reason}",
                    reviewer=reviewer,
                    key=ov_key,
                    target_entity_id=target_eid,
                    secondary_entity_id=secondary_eid,
                    evidence_ref=evidence_ref,
                    run_id=run_id,
                    policy_version=policy_version,
                    algorithm_version=algorithm_version,
                )
                overrides_applied += 1

    backup_manifest_path: str | None = None
    if backup_dir is not None:
        bm = export_human_decisions_archive(store, backup_dir)
        backup_manifest_path = bm.get("manifest_path")

    return ReviewImportResult(
        rows_total=len(rows),
        skipped_blank=skipped_blank,
        skipped_already_resolved=skipped_already,
        resolved_count=resolved_count,
        overrides_applied=overrides_applied,
        backup_manifest_path=backup_manifest_path,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Identity review queue & human-decision backup CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_exp = sub.add_parser("export-queue", help="Export open review_item rows to CSV")
    p_exp.add_argument("--db", type=Path, required=True)
    p_exp.add_argument("--out", type=Path, required=True)
    p_exp.add_argument("--queue", default=None)
    p_exp.add_argument("--entity-type", default=None)
    p_exp.add_argument("--stratum", default=None)
    p_exp.add_argument("--include-resolved", action="store_true")
    p_exp.add_argument("--limit", type=int, default=None)

    p_imp = sub.add_parser("import-decisions", help="Import human decisions CSV into identity store")
    p_imp.add_argument("--db", type=Path, required=True)
    p_imp.add_argument("--csv", type=Path, required=True)
    p_imp.add_argument("--run-id", default="manual_review")
    p_imp.add_argument("--backup-dir", type=Path, default=None)

    p_ovr = sub.add_parser("override", help="Record and apply one manual_override")
    p_ovr.add_argument("--db", type=Path, required=True)
    p_ovr.add_argument("--action", choices=("link", "unlink", "promote_provisional"), required=True)
    p_ovr.add_argument("--entity-type", required=True)
    p_ovr.add_argument("--reviewer", required=True)
    p_ovr.add_argument("--reason", required=True)
    p_ovr.add_argument("--key", default=None, help="source_system:source_id_type:source_scope:source_id")
    p_ovr.add_argument("--target-entity-id", default=None)
    p_ovr.add_argument("--secondary-entity-id", default=None)
    p_ovr.add_argument("--evidence-ref", default=None)
    p_ovr.add_argument("--backup-dir", type=Path, default=None)

    p_bkp = sub.add_parser("backup-human", help="Export raw human-decision JSONL archive")
    p_bkp.add_argument("--db", type=Path, required=True)
    p_bkp.add_argument("--backup-dir", type=Path, required=True)

    p_rst = sub.add_parser("restore-human", help="Verify and restore human-decision JSONL archive")
    p_rst.add_argument("--db", type=Path, required=True)
    p_rst.add_argument("--backup-dir", type=Path, required=True)
    p_rst.add_argument("--no-apply", action="store_true")

    args = parser.parse_args(argv)

    with IdentityStore(args.db) as store:
        if args.command == "export-queue":
            count = export_review_queue_csv(
                store,
                args.out,
                queue=args.queue,
                entity_type=args.entity_type,
                stratum=args.stratum,
                include_resolved=args.include_resolved,
                limit=args.limit,
            )
            print(json.dumps({"exported": count, "out": str(args.out)}))
        elif args.command == "import-decisions":
            res = import_review_decisions_csv(
                store,
                args.csv,
                run_id=args.run_id,
                backup_dir=args.backup_dir,
            )
            print(json.dumps(res.to_dict(), ensure_ascii=False, indent=2))
        elif args.command == "override":
            key = parse_source_ref_token(args.key) if args.key else None
            res = apply_manual_override(
                store,
                action=args.action,
                entity_type=args.entity_type,
                reason=args.reason,
                reviewer=args.reviewer,
                key=key,
                target_entity_id=args.target_entity_id,
                secondary_entity_id=args.secondary_entity_id,
                evidence_ref=args.evidence_ref,
            )
            if args.backup_dir:
                export_human_decisions_archive(store, args.backup_dir)
            print(json.dumps({
                "override_id": res.override_id,
                "decision_id": res.decision_id,
                "action": res.action,
                "mutated": res.mutated,
                "result_entity_ids": list(res.result_entity_ids),
            }, ensure_ascii=False, indent=2))
        elif args.command == "backup-human":
            manifest = export_human_decisions_archive(store, args.backup_dir)
            print(json.dumps(manifest, ensure_ascii=False, indent=2))
        elif args.command == "restore-human":
            counts = restore_human_decisions_archive(
                store,
                args.backup_dir,
                apply_overrides=not args.no_apply,
            )
            print(json.dumps(counts, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
