#!/usr/bin/env python3
"""Bounded CLI runner for FotMob historical heatmap backfill and identity repair (#2368).

Reuses the production FotMob native service wiring (writer lock, shared rate
limiter, x-mas request signature, direct-only budget, raw store) and writes an
atomic JSON receipt. Never fetches ``matchDetails`` over HTTP.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Mapping, Sequence

from scrapers.base.atomic_state import atomic_write_json
from scripts.fotmob_heatmap_coverage import REQUIRED_TRINO_USER, validate_trino_user


VALID_QUEUE_KEYS = ("pending_backfill", "identity_repair")


def load_queue_matches(
    queue_file: Path,
    *,
    queue_key: str,
    match_ids: Sequence[int] | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Load and optionally filter/bound match entries from a coverage queue JSON file."""
    if queue_key not in VALID_QUEUE_KEYS:
        raise ValueError(
            f"queue_key must be one of {VALID_QUEUE_KEYS}, got {queue_key!r}"
        )
    raw = json.loads(queue_file.read_text(encoding="utf-8"))
    if isinstance(raw, list):
        entries = raw
    elif isinstance(raw, Mapping) and isinstance(raw.get(queue_key), list):
        entries = raw[queue_key]
    else:
        raise ValueError(
            f"Queue file {queue_file} must be a list or mapping containing {queue_key!r}"
        )

    allowed_ids = {int(mid) for mid in match_ids} if match_ids else None
    result: list[dict[str, Any]] = []
    seen: set[int] = set()
    for row in entries:
        if not isinstance(row, Mapping):
            continue
        mid = int(row["match_id"])
        if allowed_ids is not None and mid not in allowed_ids:
            continue
        if mid in seen:
            continue
        seen.add(mid)
        result.append(
            {
                "competition_id": int(row["competition_id"]),
                "source_season_key": str(row["source_season_key"]),
                "match_id": mid,
                "utc_time": row.get("utc_time"),
            }
        )
        if limit is not None and len(result) >= max(0, int(limit)):
            break
    return result


def parse_match_ids(raw: str | None) -> list[int] | None:
    if not raw or not raw.strip():
        return None
    ids = []
    for token in raw.split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        value = int(cleaned)
        if value <= 0:
            raise ValueError(f"match_id must be positive, got {cleaned!r}")
        ids.append(value)
    return ids or None


def _git_sha() -> str:
    try:
        res = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return "unknown"


def _service_args(args: argparse.Namespace) -> SimpleNamespace:
    return SimpleNamespace(
        raw_store_uri=args.raw_store_uri,
        requests_per_minute=args.requests_per_minute,
        workers=1,
        max_attempts=args.max_attempts,
        commit_batch_size=args.commit_batch_size,
        max_buffered_rows=args.max_buffered_rows,
        min_flush_interval_s=0.0 if (args.identity_only or args.replay_only) else args.min_flush_interval_s,
        mode="replay" if (args.identity_only or args.replay_only) else "backfill",
        max_requests=0 if (args.identity_only or args.replay_only) else args.max_requests,
        max_direct_mib=args.max_direct_mib,
        max_proxy_mib=0.0,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queue-file", type=Path, required=True)
    parser.add_argument(
        "--queue-key",
        choices=VALID_QUEUE_KEYS,
        default="pending_backfill",
    )
    parser.add_argument("--match-ids", default=None, help="Optional comma-separated match IDs subset")
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--identity-only", action="store_true")
    parser.add_argument("--replay-only", action="store_true")
    parser.add_argument("--no-skip-terminal", action="store_true")
    parser.add_argument("--max-requests", type=int, default=60)
    parser.add_argument("--max-direct-mib", type=float, default=64.0)
    parser.add_argument("--requests-per-minute", type=int, default=25)
    parser.add_argument("--max-attempts", type=int, default=2)
    parser.add_argument("--commit-batch-size", type=int, default=50)
    parser.add_argument("--max-buffered-rows", type=int, default=50000)
    parser.add_argument("--min-flush-interval-s", type=float, default=65.0)
    parser.add_argument("--raw-store-uri", default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--output", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    trino_user = validate_trino_user(os.environ.get("TRINO_USER", REQUIRED_TRINO_USER))
    if args.limit is not None and args.limit < 0:
        raise ValueError("--limit must be non-negative")
    if args.max_requests < 0:
        raise ValueError("--max-requests must be non-negative")

    explicit_ids = parse_match_ids(args.match_ids)
    matches = load_queue_matches(
        args.queue_file,
        queue_key=args.queue_key,
        match_ids=explicit_ids,
        limit=args.limit,
    )

    started_at = datetime.now(timezone.utc)
    run_id = (
        str(args.run_id).strip()
        if args.run_id and str(args.run_id).strip()
        else f"fotmob-2368-{'identity' if args.identity_only else 'replay' if args.replay_only else 'backfill'}-{started_at.strftime('%Y%m%dT%H%M%SZ')}"
    )

    from dags.scripts.run_fotmob_scraper import _build_native_service

    service, _ = _build_native_service(_service_args(args), run_id)
    try:
        operation = service.sync_heatmap_backfill(
            matches,
            limit=args.limit,
            identity_only=args.identity_only,
            replay_only=args.replay_only,
            skip_terminal=not args.no_skip_terminal,
        )
        flushed_paths = service.repository.flush(respect_min_interval=False)
    finally:
        transport = getattr(service, "transport", None)
        close_fn = getattr(transport, "close", None)
        if callable(close_fn):
            close_fn()

    finished_at = datetime.now(timezone.utc)
    receipt = {
        "schema_version": "fotmob-heatmap-backfill-receipt-v1",
        "run_id": run_id,
        "git_sha": _git_sha(),
        "trino_user": trino_user,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "queue_file": str(args.queue_file),
        "queue_key": args.queue_key,
        "selected_match_ids": [m["match_id"] for m in matches],
        "identity_only": bool(args.identity_only),
        "replay_only": bool(args.replay_only),
        "skip_terminal": not args.no_skip_terminal,
        "flushed_paths": list(flushed_paths or []),
        "ledger": {
            "requests": service.ledger.requests,
            "direct_bytes": service.ledger.direct_bytes,
            "proxy_bytes": service.ledger.proxy_bytes,
        },
        "operation": operation.as_dict(),
    }
    atomic_write_json(args.output, receipt)
    print(
        json.dumps(
            {
                "run_id": run_id,
                "status": operation.status,
                "attempted": operation.attempted,
                "succeeded": operation.succeeded,
                "skipped": operation.skipped,
                "not_available": operation.not_available,
                "errors": len(operation.errors),
                "retryable": len(operation.retryable),
                "ledger": receipt["ledger"],
                "backfill_summary": operation.metadata.get("backfill_summary"),
                "heatmap_report": operation.metadata.get("heatmap_report"),
            },
            indent=2,
            default=str,
        )
    )
    return 0 if operation.ok else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
