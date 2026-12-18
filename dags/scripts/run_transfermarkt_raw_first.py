"""CLI runner for the Transfermarkt attendance_observations raw-first PyIceberg pilot."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import (
    PyIcebergBronzeWriter,
    _normalize_key_tuple,
    deduplicate_rows,
)
from scrapers.base.raw_pipeline import (
    PlanItem,
    ReplayEntry,
    run_collect,
    run_replay,
)
from scrapers.transfermarkt.raw_first_pilot import (
    ATTENDANCE_FULL_TABLE,
    ATTENDANCE_NATURAL_KEY,
    ATTENDANCE_TABLE,
    BRONZE_DB,
    CORE_PAGES_TABLE,
    CORE_RECEIPTS_TABLE,
    OPS_DB,
    TransfermarktAttendanceParser,
    TransfermarktAttendanceTransport,
    TransfermarktRawStoreAdapter,
    build_live_client,
    canonical_scope_values_json,
    parse_covered_editions_from_core_pages,
    plan_attendance_editions,
    transfermarkt_write_lock_context,
)
from scrapers.transfermarkt.raw_store import RawResponseStore


def _git_sha() -> str | None:
    try:
        return (
            subprocess.run(
                ["git", "-C", str(Path(__file__).resolve().parents[2]), "rev-parse", "--short=12", "HEAD"],
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            ).stdout.strip()
            or None
        )
    except (OSError, subprocess.SubprocessError):
        return None


def _parse_editions(raw: str | None) -> list[tuple[str, str]] | None:
    if not raw:
        return None
    pairs: list[tuple[str, str]] = []
    for token in raw.split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        if ":" not in cleaned:
            raise ValueError(f"Invalid edition token {cleaned!r}; expected COMP:YEAR")
        comp, year = cleaned.split(":", 1)
        pairs.append((comp.strip(), year.strip()))
    if not pairs:
        raise ValueError("No valid editions provided")
    return pairs


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    collect = sub.add_parser("collect", help="Fetch bounded editions, save raw, parse, and write via PyIceberg")
    collect.add_argument("--editions", help="Comma-separated COMP:YEAR list, e.g. GB1:2026,DE1:2026")
    collect.add_argument("--limit", type=int, default=5, help="Max editions when --editions is omitted (default 5)")
    collect.add_argument("--cycle-id", default=f"tm-raw-first-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}")
    collect.add_argument("--universe-version", default="pyiceberg-pilot-v1")
    collect.add_argument("--receipt-out", type=Path, required=True, help="Output receipt JSON path")
    collect.add_argument("--report-out", type=Path, help="Optional PipelineReport JSON path")
    collect.add_argument("--dry-run", action="store_true", help="Print planned editions and exit without source network requests or Bronze writes")
    collect.add_argument("--i-have-transport-permission", action="store_true")

    replay = sub.add_parser("replay", help="Replay saved raw captures into PyIceberg (0 network requests)")
    replay.add_argument("--receipt", type=Path, required=True, help="Receipt JSON produced by collect")
    replay.add_argument("--report-out", type=Path, help="Optional PipelineReport JSON path")
    replay.add_argument("--skip-parity-check", action="store_true")

    verify = sub.add_parser("verify-readback", help="Verify PyIceberg readback for editions in a receipt")
    verify.add_argument("--receipt", type=Path, required=True, help="Receipt JSON produced by collect")
    return parser


def _receipt_payload(
    *,
    plan_items: list[PlanItem],
    report,
    cycle_id: str,
    universe_version: str,
    extracted_at: str,
) -> dict[str, Any]:
    return {
        "git_sha": _git_sha(),
        "cycle_id": cycle_id,
        "universe_version": universe_version,
        "extracted_at": extracted_at,
        "items": [
            {
                "item": {
                    "item_id": item.item_id,
                    "endpoint": item.endpoint,
                    "url": item.url,
                    "scope": dict(item.scope),
                    "metadata": dict(item.metadata),
                },
                "capture_ids": list(outcome.capture_ids),
                "status": outcome.status,
                "error": outcome.error,
                "write_results": [
                    {
                        "table_fqn": wr.table_fqn,
                        "mode": wr.mode,
                        "rows_written": wr.rows_written,
                        "rows_deduped": wr.rows_deduped,
                        "skipped_idempotent": wr.skipped_idempotent,
                        "snapshot_id": wr.snapshot_id,
                        "batch_id": wr.batch_id,
                    }
                    for wr in outcome.write_results
                ],
            }
            for item, outcome in zip(plan_items, report.items, strict=True)
        ],
    }


def _cmd_collect(args: argparse.Namespace) -> int:
    writer = PyIcebergBronzeWriter()
    editions = _parse_editions(args.editions)
    if args.limit is not None and args.limit < 1:
        raise ValueError("--limit must be >= 1")
    plan_items = plan_attendance_editions(
        editions=editions,
        limit=None if editions is not None else args.limit,
        writer=None if args.dry_run and editions is not None else writer,
    )
    if args.dry_run:
        print(json.dumps([{"item_id": p.item_id, "url": p.url, "scope": dict(p.scope)} for p in plan_items], indent=2))
        return 0
    if not args.i_have_transport_permission:
        raise SystemExit("collect requires --i-have-transport-permission")
    if not plan_items:
        raise SystemExit("No uncovered editions matched the collect plan")

    raw_store = TransfermarktRawStoreAdapter(RawResponseStore.from_env(), cycle_id=args.cycle_id)
    extracted_at = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    parser = TransfermarktAttendanceParser(
        cycle_id=args.cycle_id,
        universe_version=args.universe_version,
        extracted_at=extracted_at,
    )

    with build_live_client(cycle_id=args.cycle_id) as client:
        transport = TransfermarktAttendanceTransport(client.fetch)
        report = run_collect(
            plan_items,
            transport=transport,
            raw_store=raw_store,
            parser=parser,
            writer=writer,
            write_lock=transfermarkt_write_lock_context(),
            report_path=args.report_out,
        )

    receipt = _receipt_payload(
        plan_items=plan_items,
        report=report,
        cycle_id=args.cycle_id,
        universe_version=args.universe_version,
        extracted_at=extracted_at,
    )
    atomic_write_json(args.receipt_out, receipt)
    print(json.dumps({"planned": report.planned, "committed_tables": report.committed_tables, "failed": report.failed}))
    return 0 if report.failed == 0 else 1


def _cmd_replay(args: argparse.Namespace) -> int:
    receipt = json.loads(args.receipt.read_text(encoding="utf-8"))
    raw_store = TransfermarktRawStoreAdapter(RawResponseStore.from_env(), cycle_id=receipt["cycle_id"])
    writer = PyIcebergBronzeWriter()
    parser = TransfermarktAttendanceParser(
        cycle_id=receipt["cycle_id"],
        universe_version=receipt["universe_version"],
        extracted_at=receipt["extracted_at"],
    )

    entries: list[ReplayEntry] = []
    for entry in receipt["items"]:
        item_doc = entry["item"]
        item = PlanItem(
            item_id=item_doc["item_id"],
            endpoint=item_doc["endpoint"],
            url=item_doc["url"],
            scope=item_doc["scope"],
            metadata=item_doc.get("metadata", {}),
        )
        entries.append(ReplayEntry(item=item, capture_ids=tuple(entry["capture_ids"])))

    if not args.skip_parity_check:
        for entry in entries:
            records = tuple(raw_store.load(cid) for cid in entry.capture_ids)
            batches = parser.parse(entry.item, records)
            replay_counts = {
                f"iceberg.{b.spec.database}.{b.spec.table}": len(
                    deduplicate_rows(b.rows, b.spec.natural_key)
                )
                for b in batches
            }
            receipt_item = next(
                r for r in receipt["items"] if r["item"]["item_id"] == entry.item.item_id
            )
            if receipt_item["status"] not in {"committed", "skipped_idempotent"}:
                raise AssertionError(
                    f"Cannot verify replay parity against failed live item {entry.item.item_id}: {receipt_item['status']}"
                )
            live_counts = {
                wr["table_fqn"]: int(wr["rows_deduped"])
                for wr in receipt_item["write_results"]
            }
            if replay_counts != live_counts:
                raise AssertionError(
                    f"Replay count mismatch vs live receipt for {entry.item.item_id}: "
                    f"replay={replay_counts}, live={live_counts}"
                )
            for batch in batches:
                if batch.spec.table == ATTENDANCE_TABLE and batch.rows:
                    existing_bronze = writer.scan_table(
                        BRONZE_DB,
                        ATTENDANCE_TABLE,
                        row_filter=batch.spec.scope_filter,
                    ).to_pylist()
                    live_keys = {_normalize_key_tuple(r, ATTENDANCE_NATURAL_KEY) for r in existing_bronze}
                    replay_keys = {_normalize_key_tuple(r, ATTENDANCE_NATURAL_KEY) for r in batch.rows}
                    if live_keys != replay_keys:
                        raise AssertionError(
                            f"Replay natural_key mismatch vs Bronze for {entry.item.item_id}: "
                            f"missing={len(live_keys - replay_keys)}, extra={len(replay_keys - live_keys)}"
                        )

    report = run_replay(
        entries,
        raw_store=raw_store,
        parser=parser,
        writer=writer,
        write_lock=transfermarkt_write_lock_context(),
        report_path=args.report_out,
    )
    print(
        json.dumps(
            {
                "planned": report.planned,
                "committed_tables": report.committed_tables,
                "skipped_idempotent_tables": report.skipped_idempotent_tables,
                "failed": report.failed,
            }
        )
    )
    return 0 if report.failed == 0 else 1


def _cmd_verify_readback(args: argparse.Namespace) -> int:
    receipt = json.loads(args.receipt.read_text(encoding="utf-8"))
    writer = PyIcebergBronzeWriter()
    pages_tbl = writer.scan_table(
        OPS_DB,
        CORE_PAGES_TABLE,
        selected_fields=("target_table", "scope_values_json", "source_capture_id", "acknowledged_at", "row_count"),
    )
    covered = parse_covered_editions_from_core_pages(
        pages_tbl, target_table=ATTENDANCE_FULL_TABLE
    )

    summary: list[dict[str, Any]] = []
    for entry in receipt["items"]:
        if entry.get("status") not in {"committed", "skipped_idempotent"}:
            raise AssertionError(
                f"Receipt item {entry['item']['item_id']} is not committed: {entry.get('status')}"
            )
        scope = entry["item"]["scope"]
        comp_id = str(scope["competition_id"])
        edition_id = str(scope["edition_id"])
        if (comp_id, edition_id) not in covered:
            raise AssertionError(f"Edition {(comp_id, edition_id)} missing from {OPS_DB}.{CORE_PAGES_TABLE}")

        bronze_tbl = writer.scan_table(
            BRONZE_DB,
            ATTENDANCE_TABLE,
            row_filter={"competition_id": comp_id, "edition_id": edition_id},
        )
        rows = bronze_tbl.to_pylist()
        deduped = deduplicate_rows(rows, ATTENDANCE_NATURAL_KEY, policy="fail_on_conflict")
        if len(deduped) != len(rows):
            raise AssertionError(f"Duplicate natural keys found for {(comp_id, edition_id)}")

        attendance_wr = next(
            (
                wr
                for wr in entry.get("write_results", [])
                if wr["table_fqn"].endswith(ATTENDANCE_TABLE)
            ),
            None,
        )
        expected_rows = int(attendance_wr["rows_deduped"]) if attendance_wr else 0
        if len(rows) != expected_rows:
            raise AssertionError(
                f"Readback count mismatch for {(comp_id, edition_id)}: "
                f"readback={len(rows)}, expected={expected_rows}"
            )

        receipt_id = next(
            (
                wr["batch_id"]
                for wr in entry.get("write_results", [])
                if wr["table_fqn"].endswith(CORE_RECEIPTS_TABLE)
            ),
            None,
        )
        if receipt_id:
            rec_tbl = writer.scan_table(
                OPS_DB,
                CORE_RECEIPTS_TABLE,
                row_filter={"receipt_id": receipt_id},
            )
            if rec_tbl.num_rows != 1:
                raise AssertionError(f"Expected 1 receipt row for {receipt_id}, got {rec_tbl.num_rows}")

        summary.append(
            {
                "edition": f"{comp_id}:{edition_id}",
                "scope_values_json": canonical_scope_values_json(comp_id, edition_id),
                "bronze_rows": len(rows),
                "unique_keys": len({_normalize_key_tuple(r, ATTENDANCE_NATURAL_KEY) for r in rows}),
            }
        )

    print(json.dumps({"verified": summary}, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "collect":
        return _cmd_collect(args)
    if args.command == "replay":
        return _cmd_replay(args)
    if args.command == "verify-readback":
        return _cmd_verify_readback(args)
    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
