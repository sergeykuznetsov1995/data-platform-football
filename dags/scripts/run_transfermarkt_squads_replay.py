"""Zero-Trino PyIceberg CLI for Transfermarkt Wave 3 squads replay."""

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
from scrapers.transfermarkt.raw_store import RawResponseStore
from scrapers.transfermarkt.squads_replay import (
    DEFAULT_CYCLE_ID,
    DEFAULT_SNAPSHOT_ID,
    replay_wave3_squads,
    verify_squads_readback,
    wave3_replay_status,
)

DEFAULT_WAVE_DIR = Path("/opt/airflow/logs/transfermarkt-core/wave3-build-20261214")


def _parse_leagues(raw: str | None) -> tuple[str, ...] | None:
    if not raw:
        return None
    items = tuple(tok.strip() for tok in raw.split(",") if tok.strip())
    if not items:
        raise ValueError("No valid league IDs provided")
    return items


def _resolve_paths(args: argparse.Namespace) -> tuple[Path, Path, Path, Path]:
    wave_dir = Path(args.wave_dir)
    plan_path = Path(args.plan_path) if args.plan_path else wave_dir / "wave3-plan.json"
    clubs_path = Path(args.clubs_path) if args.clubs_path else wave_dir / "wave3-clubs.json"
    squads_path = (
        Path(args.squads_path)
        if args.squads_path
        else wave_dir / "wave3-squads-checkpoint.json"
    )
    progress_path = (
        Path(args.progress_path)
        if args.progress_path
        else wave_dir / "wave3-squads-bronze-progress.json"
    )
    return plan_path, clubs_path, squads_path, progress_path


def _add_path_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--wave-dir",
        type=Path,
        default=DEFAULT_WAVE_DIR,
        help=f"Wave 3 checkpoint directory (default: {DEFAULT_WAVE_DIR})",
    )
    parser.add_argument("--plan-path", type=Path, help="Override wave3-plan.json path")
    parser.add_argument("--clubs-path", type=Path, help="Override wave3-clubs.json path")
    parser.add_argument(
        "--squads-path", type=Path, help="Override wave3-squads-checkpoint.json path"
    )
    parser.add_argument(
        "--progress-path",
        type=Path,
        help="Override wave3-squads-bronze-progress.json path",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    replay = sub.add_parser(
        "replay",
        help="Replay archived Wave 3 squad captures into Bronze + receipts via PyIceberg (0 network requests)",
    )
    _add_path_args(replay)
    replay.add_argument("--leagues", help="Comma-separated competition_id filter")
    replay.add_argument("--limit", type=int, help="Max actionable competitions to process")
    replay.add_argument(
        "--leagues-per-commit",
        type=int,
        default=10,
        help="Number of competitions batched into one PyIceberg commit (default: 10)",
    )
    replay.add_argument(
        "--io-workers",
        type=int,
        default=16,
        help="Parallel threads for loading and parsing club squad captures (default: 16)",
    )
    replay.add_argument("--cycle-id", default=DEFAULT_CYCLE_ID)
    replay.add_argument("--universe-version", default=DEFAULT_SNAPSHOT_ID)
    replay.add_argument(
        "--ignore-progress",
        action="store_true",
        help="Re-check even competitions already marked verified in progress",
    )
    replay.add_argument(
        "--replace-existing",
        action="store_true",
        help="Replace already committed club scopes in squad_memberships via replace_scope",
    )
    replay.add_argument(
        "--min-replace-ratio",
        type=float,
        default=0.9,
        help="Completeness guard floor when --replace-existing is set (default: 0.9)",
    )
    replay.add_argument("--summary-out", type=Path, help="Optional JSON summary output path")

    verify = sub.add_parser(
        "verify-readback",
        help="Verify via PyIceberg that verified Wave 3 leagues exist in Bronze tables",
    )
    _add_path_args(verify)
    verify.add_argument("--leagues", help="Comma-separated competition_id filter")

    status = sub.add_parser(
        "status",
        help="Print Wave 3 replay progress and Iceberg Bronze club counts",
    )
    _add_path_args(status)
    status.add_argument(
        "--skip-iceberg",
        action="store_true",
        help="Skip scanning Lakekeeper/Iceberg and report checkpoint progress only",
    )
    return parser


def _cmd_replay(
    args: argparse.Namespace,
    *,
    writer: PyIcebergBronzeWriter | None = None,
    raw_store: RawResponseStore | None = None,
) -> int:
    plan_path, clubs_path, squads_path, progress_path = _resolve_paths(args)
    plan_doc = json.loads(plan_path.read_text(encoding="utf-8"))
    clubs_doc = json.loads(clubs_path.read_text(encoding="utf-8"))
    squads_checkpoint = json.loads(squads_path.read_text(encoding="utf-8"))

    summary = replay_wave3_squads(
        plan_doc=plan_doc,
        clubs_doc=clubs_doc,
        squads_checkpoint=squads_checkpoint,
        raw_store=raw_store or RawResponseStore.from_env(),
        writer=writer or PyIcebergBronzeWriter(),
        progress_path=progress_path,
        cycle_id=args.cycle_id,
        universe_version=args.universe_version,
        leagues=_parse_leagues(args.leagues),
        limit=args.limit,
        leagues_per_commit=args.leagues_per_commit,
        ignore_progress=args.ignore_progress,
        replace_existing=args.replace_existing,
        min_replace_ratio=args.min_replace_ratio,
        io_workers=args.io_workers,
    )
    payload: dict[str, Any] = {
        "competitions_planned": summary.competitions_planned,
        "competitions_committed": summary.competitions_committed,
        "competitions_skipped": summary.competitions_skipped,
        "competitions_failed": summary.competitions_failed,
        "clubs_written": summary.clubs_written,
        "rows_written_by_entity": dict(summary.rows_written_by_entity),
        "receipts_written": summary.receipts_written,
        "commits_executed": summary.commits_executed,
        "failed_leagues": [
            {"competition_id": r.competition_id, "error": r.error}
            for r in summary.results
            if r.status == "parse_error"
        ],
    }
    if args.summary_out is not None:
        atomic_write_json(args.summary_out, payload)
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0 if summary.competitions_failed == 0 else 1


def _cmd_verify_readback(
    args: argparse.Namespace,
    *,
    writer: PyIcebergBronzeWriter | None = None,
) -> int:
    _, _, _, progress_path = _resolve_paths(args)
    progress = (
        json.loads(progress_path.read_text(encoding="utf-8"))
        if progress_path.exists()
        else {}
    )
    result = verify_squads_readback(
        writer or PyIcebergBronzeWriter(),
        progress=progress,
        leagues=_parse_leagues(args.leagues),
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if result["passed"] else 1


def _cmd_status(
    args: argparse.Namespace,
    *,
    writer: PyIcebergBronzeWriter | None = None,
) -> int:
    plan_path, _, _, progress_path = _resolve_paths(args)
    plan_doc = json.loads(plan_path.read_text(encoding="utf-8"))
    progress = (
        json.loads(progress_path.read_text(encoding="utf-8"))
        if progress_path.exists()
        else {}
    )
    active_writer = None if args.skip_iceberg else (writer or PyIcebergBronzeWriter())
    report = wave3_replay_status(
        plan_doc=plan_doc,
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
