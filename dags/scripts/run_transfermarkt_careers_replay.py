"""Zero-Trino PyIceberg CLI for Transfermarkt Wave 2 careers replay."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.transfermarkt.careers_replay import (
    DEFAULT_WAVE2_CAREERS_CYCLE_ID,
    DEFAULT_WAVE2_SNAPSHOT_ID,
    replay_wave2_careers,
    verify_careers_readback,
    wave2_careers_status,
)
from scrapers.transfermarkt.raw_store import RawResponseStore

DEFAULT_WAVE2_DIR = Path("/opt/airflow/logs/transfermarkt-core/wave2-build-20261210")


def _parse_csv_tokens(raw: str | None) -> tuple[str, ...] | None:
    if not raw:
        return None
    items = tuple(tok.strip() for tok in raw.split(",") if tok.strip())
    if not items:
        raise ValueError("No valid comma-separated IDs provided")
    return items


def _resolve_paths(args: argparse.Namespace) -> tuple[Path, Path]:
    wave_dir = Path(args.wave_dir)
    checkpoint_path = (
        Path(args.checkpoint_path)
        if getattr(args, "checkpoint_path", None)
        else wave_dir / "wave2-careers-raw-checkpoint.json"
    )
    progress_path = (
        Path(args.progress_path)
        if getattr(args, "progress_path", None)
        else wave_dir / "wave2-careers-bronze-progress.json"
    )
    return checkpoint_path, progress_path


def _add_path_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--wave-dir",
        type=Path,
        default=DEFAULT_WAVE2_DIR,
        help=f"Wave 2 checkpoint directory (default: {DEFAULT_WAVE2_DIR})",
    )
    parser.add_argument(
        "--checkpoint-path",
        type=Path,
        help="Override wave2-careers-raw-checkpoint.json path",
    )
    parser.add_argument(
        "--progress-path",
        type=Path,
        help="Override wave2-careers-bronze-progress.json path",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    replay = sub.add_parser(
        "replay",
        help="Replay archived Wave 2 player career captures into Bronze + receipts via PyIceberg (0 network, 0 Trino)",
    )
    _add_path_args(replay)
    replay.add_argument("--players", help="Comma-separated player_id filter")
    replay.add_argument("--leagues", help="Comma-separated competition_id filter")
    replay.add_argument("--limit", type=int, help="Max complete players to replay")
    replay.add_argument(
        "--players-per-commit",
        type=int,
        default=500,
        help="Number of players batched into one PyIceberg commit (default: 500)",
    )
    replay.add_argument(
        "--io-workers",
        type=int,
        default=16,
        help="Parallel threads for reading raw captures from object storage (default: 16)",
    )
    replay.add_argument(
        "--parse-workers",
        type=int,
        default=4,
        help="Parallel processes for CPU parsing of loaded player captures (default: 4)",
    )
    replay.add_argument("--cycle-id", default=DEFAULT_WAVE2_CAREERS_CYCLE_ID)
    replay.add_argument("--universe-version", default=DEFAULT_WAVE2_SNAPSHOT_ID)
    replay.add_argument(
        "--ignore-progress",
        action="store_true",
        help="Re-check even players already marked verified in progress",
    )
    replay.add_argument(
        "--upsert-existing",
        action="store_true",
        help="Upsert per-player scopes via PyIceberg upsert_scope instead of chunked append",
    )
    replay.add_argument(
        "--verify-parity",
        action="store_true",
        help="Verify 100%% parity between CoreRun and raw_pipeline ReplayParserProtocol",
    )
    replay.add_argument("--summary-out", type=Path, help="Optional JSON summary output path")

    verify = sub.add_parser(
        "verify-readback",
        help="Verify via PyIceberg scan_keys that verified Wave 2 career players exist in Bronze & ops receipts",
    )
    _add_path_args(verify)
    verify.add_argument("--players", help="Comma-separated player_id filter")
    verify.add_argument("--leagues", help="Comma-separated competition_id filter")
    verify.add_argument("--cycle-id", help="Optional cycle_id filter for receipt verification")

    status = sub.add_parser(
        "status",
        help="Print Wave 2 careers raw checkpoint vs Bronze PyIceberg progress",
    )
    _add_path_args(status)
    status.add_argument(
        "--skip-iceberg",
        action="store_true",
        help="Skip scanning Iceberg tables and report checkpoint/progress JSON counts only",
    )
    return parser


def _cmd_replay(
    args: argparse.Namespace,
    *,
    writer: PyIcebergBronzeWriter | None = None,
    raw_store: RawResponseStore | None = None,
) -> int:
    checkpoint_path, progress_path = _resolve_paths(args)
    careers_checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))

    summary = replay_wave2_careers(
        careers_checkpoint=careers_checkpoint,
        raw_store=raw_store or RawResponseStore.from_env(),
        writer=writer or PyIcebergBronzeWriter(),
        progress_path=progress_path,
        cycle_id=args.cycle_id,
        universe_version=args.universe_version,
        players=_parse_csv_tokens(args.players),
        leagues=_parse_csv_tokens(args.leagues),
        limit=args.limit,
        players_per_commit=args.players_per_commit,
        ignore_progress=args.ignore_progress,
        upsert_existing=args.upsert_existing,
        verify_parity=args.verify_parity,
        io_workers=args.io_workers,
        parse_workers=args.parse_workers,
    )
    payload: dict[str, Any] = {
        "players_planned": summary.players_planned,
        "players_committed": summary.players_committed,
        "players_skipped": summary.players_skipped,
        "players_failed": summary.players_failed,
        "players_invalid_complete": summary.players_invalid_complete,
        "rows_written_by_entity": dict(summary.rows_written_by_entity),
        "receipts_written": summary.receipts_written,
        "commits_executed": summary.commits_executed,
        "parity_checked": summary.parity_checked,
        "failed_players": [
            {"player_id": r.player_id, "league": r.league, "error": r.error}
            for r in summary.results
            if r.status == "parse_error"
        ],
    }
    if args.summary_out is not None:
        atomic_write_json(args.summary_out, payload)
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0 if summary.players_failed == 0 else 1


def _cmd_verify_readback(
    args: argparse.Namespace,
    *,
    writer: PyIcebergBronzeWriter | None = None,
) -> int:
    _, progress_path = _resolve_paths(args)
    progress = (
        json.loads(progress_path.read_text(encoding="utf-8"))
        if progress_path.exists()
        else {}
    )
    result = verify_careers_readback(
        writer or PyIcebergBronzeWriter(),
        progress=progress,
        players=_parse_csv_tokens(args.players),
        leagues=_parse_csv_tokens(args.leagues),
        cycle_id=args.cycle_id,
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if result["passed"] else 1


def _cmd_status(
    args: argparse.Namespace,
    *,
    writer: PyIcebergBronzeWriter | None = None,
) -> int:
    checkpoint_path, progress_path = _resolve_paths(args)
    careers_checkpoint = (
        json.loads(checkpoint_path.read_text(encoding="utf-8"))
        if checkpoint_path.exists()
        else {}
    )
    progress = (
        json.loads(progress_path.read_text(encoding="utf-8"))
        if progress_path.exists()
        else {}
    )
    active_writer = None if args.skip_iceberg else (writer or PyIcebergBronzeWriter())
    report = wave2_careers_status(
        careers_checkpoint=careers_checkpoint,
        progress=progress,
        writer=active_writer,
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


def main(
    argv: list[str] | None = None,
    *,
    writer: PyIcebergBronzeWriter | None = None,
    raw_store: RawResponseStore | None = None,
) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == "replay":
        return _cmd_replay(args, writer=writer, raw_store=raw_store)
    if args.command == "verify-readback":
        return _cmd_verify_readback(args, writer=writer)
    if args.command == "status":
        return _cmd_status(args, writer=writer)
    raise ValueError(f"Unknown command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())
