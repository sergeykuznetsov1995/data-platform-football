"""CLI runner for SoFIFA v2 raw-first PyIceberg ingestion (Epic #2868, zero Trino)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.sofifa_v2.planner import plan_rosters_bootstrap
from scrapers.sofifa_v2.raw_store import SoFIFARawStore
from scrapers.sofifa_v2.transport import SoFIFATransport
from scrapers.sofifa_v2.writer import (
    SoFIFARunReceipt,
    load_replay_entries_from_receipt,
    run_sofifa_collect,
    run_sofifa_replay,
    verify_bronze_replay_parity,
)

DEFAULT_RAW_ROOT = "/var/lib/dpf/sofifa-v2/raw"
DEFAULT_CHECKPOINT_ROOT = "/var/lib/dpf/sofifa-v2/checkpoints"


def _parse_bool_arg(raw: str | bool) -> bool:
    if isinstance(raw, bool):
        return raw
    text = str(raw).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    raise argparse.ArgumentTypeError(f"Expected boolean string, got {raw!r}")


def _parse_csv_strings(raw: str | None) -> tuple[str, ...] | None:
    if raw is None or not raw.strip():
        return None
    parts = tuple(p.strip() for p in raw.split(",") if p.strip())
    return parts or None


def _parse_csv_ints(raw: str | None) -> tuple[int, ...] | None:
    parts = _parse_csv_strings(raw)
    if parts is None:
        return None
    return tuple(int(p) for p in parts)


def _default_run_id() -> str:
    return datetime.now(timezone.utc).strftime("manual_%Y%m%dT%H%M%SZ")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--action",
        choices=("collect", "replay", "verify-parity"),
        default="collect",
        help="Pipeline action to execute (default: collect).",
    )
    parser.add_argument(
        "--cadence",
        choices=("list", "deep", "full"),
        default="list",
        help="Collection cadence: list (players+changelogs), deep (teams+cards), or full.",
    )
    parser.add_argument(
        "--roster-mode",
        choices=("current", "history", "all"),
        default="current",
        help="Roster selection mode per W0.2 contract.",
    )
    parser.add_argument("--roster-id", default="", help="Optional explicit roster_id (e.g. 270012 or 070002).")
    parser.add_argument("--editions", default="", help="Optional comma-separated edition codes (e.g. FC27,FC26).")
    parser.add_argument("--league-ids", default="", help="Optional comma-separated male league_id ints.")
    parser.add_argument(
        "--include-changelogs",
        type=_parse_bool_arg,
        default=True,
        help="Include player changeLog pages on list/full cadence (true/false).",
    )
    parser.add_argument(
        "--include-player-cards",
        type=_parse_bool_arg,
        default=False,
        help="Include deep player card pages on deep/full cadence (true/false).",
    )
    parser.add_argument(
        "--verify-parity",
        type=_parse_bool_arg,
        default=True,
        help="Verify 100%% raw-to-Bronze parity after collect/replay (true/false).",
    )
    parser.add_argument(
        "--replace-roster-scope",
        type=_parse_bool_arg,
        default=False,
        help="For replay with --roster-id: use completeness-guarded replace_scope.",
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=None,
        help="Optional receipt JSON supplying exact ReplayEntry list for replay/verify-parity.",
    )
    parser.add_argument(
        "--raw-root",
        type=Path,
        default=Path(os.environ.get("SOFIFA_V2_RAW_ROOT", DEFAULT_RAW_ROOT)),
        help="Root directory for immutable SoFIFA v2 raw store.",
    )
    parser.add_argument(
        "--checkpoint-root",
        type=Path,
        default=Path(os.environ.get("SOFIFA_V2_CHECKPOINT_ROOT", DEFAULT_CHECKPOINT_ROOT)),
        help="Root directory for SoFIFA v2 atomic checkpoints.",
    )
    parser.add_argument("--run-id", default="", help="Stable run identifier for checkpoints and batch_id.")
    parser.add_argument("--min-interval", type=float, default=6.0, help="Polite minimum interval between requests (s).")
    parser.add_argument("--jitter", type=float, default=2.0, help="Random jitter added to pacing interval (s).")
    parser.add_argument("--timeout", type=float, default=30.0, help="HTTP request timeout (s).")
    parser.add_argument("--max-pages", type=int, default=400, help="Safety ceiling for paginated listings.")
    parser.add_argument("--flush-every", type=int, default=50, help="Checkpoint flush interval in completed items.")
    parser.add_argument("--chunk-size", type=int, default=100, help="Changelog commit chunk size.")
    parser.add_argument(
        "--min-replace-ratio",
        type=float,
        default=0.9,
        help="Completeness guard threshold for replace_scope writes.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Emit bootstrap plan preview without HTTP requests or Iceberg writes.",
    )
    parser.add_argument("--output", type=Path, default=None, help="Optional JSON receipt output path.")
    return parser


def _write_receipt(output_path: Path | None, receipt: SoFIFARunReceipt) -> None:
    payload = receipt.to_dict()
    if output_path is not None:
        atomic_write_json(output_path, payload)
    print(
        json.dumps(
            {
                "action": payload["action"],
                "status": payload["status"],
                "run_id": payload["run_id"],
                "planned": payload["planned"],
                "raw_saved": payload["raw_saved"],
                "failed": payload["failed"],
                "replay_parity_verified": payload["replay_parity_verified"],
            },
            ensure_ascii=False,
        )
    )


def main(
    argv: Sequence[str] | None = None,
    *,
    writer: PyIcebergBronzeWriter | None = None,
    transport: SoFIFATransport | None = None,
) -> int:
    """CLI entrypoint with optional injected writer/transport for offline tests."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    run_id = (args.run_id or "").strip() or _default_run_id()
    roster_id = (args.roster_id or "").strip() or None
    editions = _parse_csv_strings(args.editions)
    league_ids = _parse_csv_ints(args.league_ids)

    if args.dry_run:
        boot = plan_rosters_bootstrap()
        receipt = SoFIFARunReceipt(
            action=args.action,
            status="dry_run",
            run_id=run_id,
            cadence=args.cadence,
            roster_mode=args.roster_mode,
            target_rosters=[roster_id] if roster_id else [],
            planned=len(boot),
            verify_parity_requested=False,
            entries=[
                {
                    "item": {
                        "item_id": item.item_id,
                        "endpoint": item.endpoint,
                        "url": item.url,
                        "scope": dict(item.scope),
                        "metadata": dict(item.metadata),
                    },
                    "capture_ids": [],
                }
                for item in boot
            ],
        )
        _write_receipt(args.output, receipt)
        return 0

    raw_store = SoFIFARawStore(args.raw_root)
    active_writer = writer or PyIcebergBronzeWriter(catalog_name="sofifa_v2_pyiceberg_writer")

    if args.action == "collect":
        receipt = run_sofifa_collect(
            raw_store=raw_store,
            writer=active_writer,
            checkpoint_root=args.checkpoint_root,
            run_id=run_id,
            transport=transport,
            cadence=args.cadence,
            roster_mode=args.roster_mode,
            roster_id=roster_id,
            editions=editions,
            league_ids=league_ids,
            include_changelogs=args.include_changelogs,
            include_player_cards=args.include_player_cards,
            min_interval_s=args.min_interval,
            jitter_s=args.jitter,
            timeout_s=args.timeout,
            max_pages=args.max_pages,
            flush_every=args.flush_every,
            chunk_size=args.chunk_size,
            min_replace_ratio=args.min_replace_ratio,
            verify_parity=args.verify_parity,
        )
        _write_receipt(args.output, receipt)
        return 0 if receipt.status == "success" else 1

    receipt_entries = None
    if args.receipt is not None:
        receipt_doc = json.loads(args.receipt.read_text(encoding="utf-8"))
        receipt_entries = load_replay_entries_from_receipt(receipt_doc)

    if args.action == "replay":
        receipt = run_sofifa_replay(
            raw_store=raw_store,
            writer=active_writer,
            run_id=run_id,
            cadence=args.cadence,
            entries=receipt_entries,
            roster_id=roster_id,
            replace_roster_scope=args.replace_roster_scope,
            min_replace_ratio=args.min_replace_ratio,
            verify_parity=args.verify_parity,
        )
        _write_receipt(args.output, receipt)
        return 0 if receipt.status == "success" else 1

    if args.action == "verify-parity":
        receipt = SoFIFARunReceipt(
            action="verify-parity",
            status="running",
            run_id=run_id,
            target_rosters=[roster_id] if roster_id else [],
            verify_parity_requested=True,
        )
        try:
            parity = verify_bronze_replay_parity(
                raw_store=raw_store,
                writer=active_writer,
                entries=receipt_entries,
                roster_id=roster_id,
                batch_id=f"sofifa-v2-parity-{run_id}",
            )
            receipt.replay_parity = parity
            receipt.replay_parity_verified = True
            receipt.tables_rows = {
                fqn.rsplit(".", 1)[-1]: stats["count"] for fqn, stats in parity.items()
            }
            receipt.status = "success"
        except Exception as exc:
            receipt.failed = 1
            receipt.errors.append(f"verify-parity failed: {type(exc).__name__}: {exc}")
            receipt.status = "failed"
        _write_receipt(args.output, receipt)
        return 0 if receipt.status == "success" else 1

    parser.error(f"Unsupported action: {args.action}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
