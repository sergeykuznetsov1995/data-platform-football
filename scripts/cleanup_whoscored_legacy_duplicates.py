#!/usr/bin/env python3
"""One-off and operator-driven cleanup of superseded WhoScored legacy match rows (#1482).

Defaults to ``--dry-run`` (strictly read-only). Pass ``--execute`` only during an
authorized maintenance window when WhoScored writers on the target scopes are idle.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from typing import Sequence

from scrapers.whoscored.repository import WhoScoredRepository

DEFAULT_ONE_OFF_SCOPES: tuple[str, ...] = (
    "ENG-Premier League=2526",
    "ESP-La Liga=2526",
    "ITA-Serie A=2526",
    "GER-Bundesliga=2526",
    "FRA-Ligue 1=2526",
    "INT-World Cup=2026",
)


def _parse_scope(spec: str) -> tuple[str, str]:
    raw = str(spec or "").strip()
    if "=" not in raw:
        raise ValueError(f"Expected '<league>=<season>' scope, got {spec!r}")
    league, season = raw.split("=", 1)
    league = league.strip()
    season = season.strip()
    if not league or not season:
        raise ValueError(f"Expected non-empty '<league>=<season>', got {spec!r}")
    return league, season


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Audit or delete WhoScored legacy match/preview rows "
            "(_game_batch_id IS NULL / _preview_batch_id IS NULL) already "
            "superseded by verified V2 ws2-*/wsp2-* publications (#1482)."
        )
    )
    parser.add_argument(
        "--scope",
        action="append",
        dest="scopes",
        help=(
            "Target '<league>=<season>' scope (repeatable). Defaults to the six "
            "#1482 one-off scopes (Top-5 2526 + INT-World Cup=2026)."
        ),
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Read-only audit of legacy/replaceable/V2 row counts (default).",
    )
    mode.add_argument(
        "--execute",
        action="store_false",
        dest="dry_run",
        help="Execute DELETE of replaceable legacy rows under scope locks.",
    )
    parser.add_argument(
        "--optimize",
        action="store_true",
        default=False,
        help="Run Iceberg optimize + expire_snapshots on modified tables (requires --execute).",
    )
    parser.add_argument(
        "--retention-threshold",
        default="7d",
        help="Iceberg expire_snapshots retention threshold when --optimize is set (default: 7d).",
    )
    return parser


def run(
    argv: Sequence[str] | None = None,
    *,
    repository_factory=WhoScoredRepository,
) -> dict[str, object]:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.optimize and args.dry_run:
        parser.error("--optimize requires --execute")
    if args.optimize and not re.fullmatch(
        r"[1-9][0-9]*[dhms]", str(args.retention_threshold)
    ):
        parser.error(
            f"invalid Iceberg --retention-threshold {args.retention_threshold!r}"
        )
    raw_scopes = tuple(args.scopes) if args.scopes else DEFAULT_ONE_OFF_SCOPES
    parsed_scopes: list[tuple[str, str]] = []
    seen_scopes: set[tuple[str, str]] = set()
    for spec in raw_scopes:
        scope_pair = _parse_scope(spec)
        if scope_pair in seen_scopes:
            parser.error(f"Duplicate --scope value: {spec!r}")
        seen_scopes.add(scope_pair)
        parsed_scopes.append(scope_pair)

    results: dict[str, dict[str, dict[str, int]]] = {}
    totals = {"legacy_before": 0, "replaceable": 0, "deleted": 0, "legacy_after": 0}
    with repository_factory() as repository:
        for league, season in parsed_scopes:
            spec = f"{league}={season}"
            scope_summary = repository.cleanup_legacy_scope_matches(
                league=league,
                season=season,
                dry_run=bool(args.dry_run),
                optimize=bool(args.optimize),
                retention_threshold=str(args.retention_threshold),
            )
            results[spec] = scope_summary
            for counts in scope_summary.values():
                for key in totals:
                    totals[key] += int(counts.get(key, 0))

    return {
        "dry_run": bool(args.dry_run),
        "optimize": bool(args.optimize),
        "retention_threshold": str(args.retention_threshold),
        "scopes": results,
        "totals": totals,
    }


def main(argv: Sequence[str] | None = None) -> int:
    report = run(argv)
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
