#!/usr/bin/env python3
"""Standalone CLI for SofaScore player heatmap planning, fast Safari collection, and replay."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.base.trino_manager import TrinoTableManager
from scrapers.sofascore.heatmap_worker import (
    DEFAULT_HEATMAP_DAG_ID,
    DEFAULT_HEATMAP_RATE_LIMIT_PER_MINUTE,
    DEFAULT_LEASE_MAX_BYTES,
    DEFAULT_LEASE_TTL_SECONDS,
    HeatmapCheckpoint,
    HeatmapRateLimiter,
    MAX_HEATMAP_RATE_LIMIT_PER_MINUTE,
    SafariLeaseHeatmapTransport,
    replay_match_bundles_to_bronze,
    run_heatmap_collection,
)
from scrapers.sofascore.heatmaps import (
    DEFAULT_FRESH_SEASONS,
    DEFAULT_MIN_MATCH_AGE_HOURS,
    HEATMAP_BRONZE_TABLE,
    HeatmapCandidate,
    MatchHeatmapPlan,
    build_match_plans,
)
from scrapers.sofascore.raw_store import RawPayloadStore

logger = logging.getLogger(__name__)

# Curated core top-20 tournament IDs for prioritized historical backfill.
TOP20_TOURNAMENT_IDS: tuple[str, ...] = (
    "1",
    "7",
    "8",
    "16",
    "17",
    "18",
    "23",
    "34",
    "35",
    "37",
    "38",
    "44",
    "52",
    "53",
    "182",
    "202",
    "203",
    "238",
    "325",
    "679",
)


def plan_sql_for_scope(
    scope: str,
    *,
    exclude_existing_bronze: bool = False,
    max_matches: Optional[int] = None,
    max_match_start_ts: Optional[int] = None,
) -> str:
    """Build a read-only Trino SELECT returning candidate match-player heatmap rows."""
    if scope not in {"fresh", "top20", "all"}:
        raise ValueError(f"Unsupported scope: {scope!r}")
    if max_matches is not None and (isinstance(max_matches, bool) or not isinstance(max_matches, int) or max_matches < 0):
        raise ValueError(f"max_matches must be a non-negative integer, got {max_matches!r}")
    if max_match_start_ts is not None and (
        isinstance(max_match_start_ts, bool) or not isinstance(max_match_start_ts, int)
    ):
        raise ValueError(f"max_match_start_ts must be an integer, got {max_match_start_ts!r}")

    scope_where = ""
    if scope == "fresh":
        scope_where = "AND s.season IN ('2627', '2026')"
    elif scope == "top20":
        top20_sql = ", ".join(f"'SS-{tid}'" for tid in TOP20_TOURNAMENT_IDS)
        scope_where = f"AND s.league IN ({top20_sql})"

    done_cte = ""
    done_join = ""
    done_filter = ""
    if exclude_existing_bronze:
        done_cte = (
            ",\ndone_matches AS (\n"
            f"  SELECT DISTINCT match_id FROM iceberg.bronze.{HEATMAP_BRONZE_TABLE}\n"
            ")"
        )
        done_join = "LEFT JOIN done_matches dm ON dm.match_id = s.match_id"
        done_filter = "AND dm.match_id IS NULL"

    age_filter = (
        f"\n  AND (s.match_start_ts IS NULL OR s.match_start_ts <= {max_match_start_ts})"
        if max_match_start_ts is not None
        else ""
    )

    common_ctes = f"""WITH sched AS (
  SELECT
    CAST(s.game_id AS varchar) AS match_id,
    ARBITRARY(s.league) AS league,
    ARBITRARY(s.season) AS season,
    ARBITRARY(
      COALESCE(
        NULLIF(TRIM(s.source_tournament_id), ''),
        CAST(CAST(s.tournament_unique_tournament_id AS bigint) AS varchar)
      )
    ) AS source_tournament_id,
    ARBITRARY(
      COALESCE(
        NULLIF(TRIM(s.source_season_id), ''),
        CAST(CAST(s.season_id AS bigint) AS varchar)
      )
    ) AS source_season_id,
    MAX(CAST(s.start_timestamp AS bigint)) AS match_start_ts,
    BOOL_OR(LOWER(CAST(s.has_event_player_heat_map AS varchar)) IN ('true', '1', '1.0')) AS sched_hm
  FROM iceberg.bronze.sofascore_schedule s
  WHERE s.status_type = 'finished'
    {scope_where}
  GROUP BY s.game_id
),
ev AS (
  SELECT
    CAST(id AS varchar) AS match_id,
    BOOL_OR(LOWER(CAST(has_event_player_heat_map AS varchar)) IN ('true', '1', '1.0')) AS ev_hm
  FROM iceberg.bronze.sofascore_events
  GROUP BY id
){done_cte}"""

    if max_matches is not None and max_matches > 0:
        fresh_sql = ", ".join(f"'{s}'" for s in sorted(DEFAULT_FRESH_SEASONS))
        return f"""
{common_ctes},
stats_matches AS (
  SELECT DISTINCT match_id
  FROM iceberg.bronze.sofascore_event_player_stats
  WHERE minutes_played > 0
    AND COALESCE(touches, 0) > 0
),
top_matches AS (
  SELECT
    s.league,
    s.season,
    s.source_tournament_id,
    s.source_season_id,
    s.match_id,
    s.match_start_ts
  FROM sched s
  LEFT JOIN ev ON ev.match_id = s.match_id
  {done_join}
  INNER JOIN stats_matches sm ON sm.match_id = s.match_id
  WHERE (s.sched_hm OR COALESCE(ev.ev_hm, FALSE))
    {done_filter}{age_filter}
  ORDER BY
    CASE WHEN s.season IN ({fresh_sql}) THEN 0 ELSE 1 END,
    CASE WHEN s.match_start_ts IS NOT NULL THEN 0 ELSE 1 END,
    s.match_start_ts DESC,
    TRY_CAST(s.match_id AS bigint) DESC
  LIMIT {max_matches}
)
SELECT
  tm.league,
  tm.season,
  tm.source_tournament_id,
  tm.source_season_id,
  tm.match_id,
  CAST(p.player_id AS varchar) AS player_id,
  tm.match_start_ts,
  CAST(p.touches AS double) AS touches,
  CAST(p.minutes_played AS double) AS minutes_played
FROM top_matches tm
JOIN iceberg.bronze.sofascore_event_player_stats p ON p.match_id = tm.match_id
WHERE p.minutes_played > 0
  AND COALESCE(p.touches, 0) > 0
""".strip()

    return f"""
{common_ctes}
SELECT
  s.league,
  s.season,
  s.source_tournament_id,
  s.source_season_id,
  s.match_id,
  CAST(p.player_id AS varchar) AS player_id,
  s.match_start_ts,
  CAST(p.touches AS double) AS touches,
  CAST(p.minutes_played AS double) AS minutes_played
FROM sched s
LEFT JOIN ev ON ev.match_id = s.match_id
{done_join}
JOIN iceberg.bronze.sofascore_event_player_stats p ON p.match_id = s.match_id
WHERE (s.sched_hm OR COALESCE(ev.ev_hm, FALSE))
  {done_filter}{age_filter}
  AND p.minutes_played > 0
  AND COALESCE(p.touches, 0) > 0
""".strip()


def save_plan_file(path: str | Path, plans: Sequence[MatchHeatmapPlan], *, scope: str) -> Path:
    """Atomically write frozen match heatmap plans to disk."""
    payload = {
        "schema_version": 1,
        "scope": scope,
        "match_count": len(plans),
        "request_count": sum(len(p.player_ids) for p in plans),
        "plans": [p.to_dict() for p in plans],
    }
    return atomic_write_json(path, payload)


def load_plan_file(path: str | Path) -> list[MatchHeatmapPlan]:
    """Load and validate frozen match heatmap plans from JSON."""
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, Mapping) or not isinstance(raw.get("plans"), list):
        raise ValueError(f"Invalid heatmap plan JSON: {path}")
    return [MatchHeatmapPlan.from_dict(item) for item in raw["plans"]]


def _load_candidates_from_trino(
    trino_manager: TrinoTableManager,
    *,
    scope: str,
    max_matches: Optional[int] = None,
    max_match_start_ts: Optional[int] = None,
) -> list[HeatmapCandidate]:
    exclude_existing = trino_manager.table_exists("bronze", HEATMAP_BRONZE_TABLE)
    sql = plan_sql_for_scope(
        scope,
        exclude_existing_bronze=exclude_existing,
        max_matches=max_matches,
        max_match_start_ts=max_match_start_ts,
    )
    rows = trino_manager.execute_query(sql)
    candidates: list[HeatmapCandidate] = []
    for row in rows:
        league, season, tid, sid, mid, pid, start_ts, touches, mins = row[:9]
        if not tid or not sid or not mid or not pid:
            continue
        candidates.append(
            HeatmapCandidate(
                league=str(league),
                season=str(season),
                source_tournament_id=str(tid),
                source_season_id=str(sid),
                match_id=str(mid),
                player_id=str(pid),
                match_start_ts=None if start_ts is None else int(start_ts),
                touches=None if touches is None else float(touches),
                minutes_played=None if mins is None else float(mins),
            )
        )
    return candidates


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="SofaScore player heatmap planner, fast Safari collector, and offline replay."
    )
    parser.add_argument("--mode", choices=("plan", "collect", "replay"), required=True)
    parser.add_argument("--scope", choices=("fresh", "top20", "all"), default="fresh")
    parser.add_argument("--plan-file", required=True, help="Path to frozen plan JSON file.")
    parser.add_argument("--checkpoint", default="", help="Optional atomic checkpoint JSON path.")
    parser.add_argument(
        "--min-match-age-hours",
        type=float,
        default=DEFAULT_MIN_MATCH_AGE_HOURS,
        help="Minimum hours since match kickoff before planning/fetching (default: 18).",
    )
    parser.add_argument("--max-matches", type=int, default=None, help="Optional max matches cap.")
    parser.add_argument("--workers", type=int, default=3, help="Parallel worker threads (1..16).")
    parser.add_argument(
        "--lease-mode",
        choices=("shared", "per-worker"),
        default="shared",
        help="Gateway lease sharing mode: one shared sticky lease across workers (default) or one per worker.",
    )
    parser.add_argument(
        "--rate-limit-per-minute",
        type=int,
        default=DEFAULT_HEATMAP_RATE_LIMIT_PER_MINUTE,
        help=f"Steady pace across the pool in req/min (1..{MAX_HEATMAP_RATE_LIMIT_PER_MINUTE}).",
    )
    parser.add_argument(
        "--max-runtime-seconds",
        type=float,
        default=None,
        help="Optional soft wall-clock deadline before stopping cleanly between matches.",
    )
    parser.add_argument(
        "--budget-cap-mb",
        type=float,
        default=200.0,
        help="Total paid-proxy byte ceiling across workers in MB.",
    )
    parser.add_argument("--flush-matches", type=int, default=50, help="Bronze flush batch size in matches.")
    parser.add_argument(
        "--control-url",
        default="",
        help="Gateway control URL (or SOFASCORE_PLAYERS_PROXY_CONTROL_URL / SOFASCORE_PROXY_CONTROL_URL).",
    )
    parser.add_argument("--dag-id", default=DEFAULT_HEATMAP_DAG_ID, help="Gateway lease dag_id.")
    parser.add_argument("--raw-store-uri", default="", help="Raw store URI (or SOFASCORE_RAW_STORE_URI).")
    parser.add_argument("--skip-bronze", action="store_true", help="Persist raw bundles only without Iceberg writes.")
    parser.add_argument("--use-bronze-writer-lock", action="store_true", help="Take PG bronze_writer_lock on commits.")
    parser.add_argument("--dry-run", action="store_true", help="Validate inputs and print planned counts with 0 I/O.")
    parser.add_argument("--out", default="", help="Optional path to write JSON run summary.")
    return parser


def _write_summary(path: str, summary: Mapping[str, Any]) -> None:
    if path:
        atomic_write_json(path, dict(summary))
    print(json.dumps(dict(summary), ensure_ascii=False))


def run_cli(
    argv: Optional[Sequence[str]] = None,
    *,
    trino_manager_factory: Any = TrinoTableManager,
    raw_store_factory: Any = RawPayloadStore.from_uri,
    pywriter_factory: Any = PyIcebergBronzeWriter,
) -> int:
    args = build_arg_parser().parse_args(argv)
    if not 1 <= args.workers <= 16:
        raise ValueError("--workers must be in 1..16")
    if not 1 <= args.rate_limit_per_minute <= MAX_HEATMAP_RATE_LIMIT_PER_MINUTE:
        raise ValueError(
            f"--rate-limit-per-minute must be in 1..{MAX_HEATMAP_RATE_LIMIT_PER_MINUTE}"
        )
    if not math.isfinite(args.budget_cap_mb) or args.budget_cap_mb <= 0:
        raise ValueError("--budget-cap-mb must be finite and positive")
    if not math.isfinite(args.min_match_age_hours) or args.min_match_age_hours < 0:
        raise ValueError("--min-match-age-hours must be finite and non-negative")
    if args.max_matches is not None and args.max_matches < 0:
        raise ValueError("--max-matches must be non-negative")
    if args.flush_matches < 1:
        raise ValueError("--flush-matches must be positive")
    if args.max_runtime_seconds is not None and (
        not math.isfinite(args.max_runtime_seconds) or args.max_runtime_seconds <= 0
    ):
        raise ValueError("--max-runtime-seconds must be finite and positive")

    if args.mode == "plan":
        done_ids: set[str] = set()
        if args.checkpoint:
            done_ids = HeatmapCheckpoint.load(args.checkpoint).completed_matches
        if args.dry_run:
            summary = {
                "mode": "plan",
                "dry_run": True,
                "scope": args.scope,
                "checkpoint_done": len(done_ids),
            }
            _write_summary(args.out, summary)
            return 0
        manager = trino_manager_factory()
        max_start_ts = int(time.time() - float(args.min_match_age_hours) * 3600.0)
        candidates = _load_candidates_from_trino(
            manager,
            scope=args.scope,
            max_matches=args.max_matches,
            max_match_start_ts=max_start_ts,
        )
        plans = build_match_plans(
            candidates,
            already_done_matches=done_ids,
            min_match_age_hours=args.min_match_age_hours,
            require_touches_gt_zero=True,
            max_matches=args.max_matches,
        )
        save_plan_file(args.plan_file, plans, scope=args.scope)
        summary = {
            "mode": "plan",
            "scope": args.scope,
            "matches_planned": len(plans),
            "requests_planned": sum(len(p.player_ids) for p in plans),
            "plan_file": args.plan_file,
        }
        _write_summary(args.out, summary)
        return 0

    plans = load_plan_file(args.plan_file)
    if args.max_matches is not None:
        plans = plans[: args.max_matches]

    if args.dry_run:
        done_ids = HeatmapCheckpoint.load(args.checkpoint).completed_matches if args.checkpoint else set()
        pending = [p for p in plans if p.match_id not in done_ids]
        summary = {
            "mode": args.mode,
            "dry_run": True,
            "matches_planned": len(plans),
            "matches_pending": len(pending),
            "requests_pending": sum(len(p.player_ids) for p in pending),
            "workers": args.workers,
            "lease_mode": args.lease_mode,
            "rate_limit_per_minute": args.rate_limit_per_minute,
            "source_request_count": 0,
        }
        _write_summary(args.out, summary)
        return 0

    raw_uri = (args.raw_store_uri or os.environ.get("SOFASCORE_RAW_STORE_URI", "")).strip()
    if not raw_uri:
        raise ValueError("--raw-store-uri or SOFASCORE_RAW_STORE_URI is required")
    raw_store = raw_store_factory(raw_uri)

    if args.mode == "replay":
        pywriter = pywriter_factory()
        res = replay_match_bundles_to_bronze(
            plans,
            raw_store=raw_store,
            pyiceberg_writer=pywriter,
            flush_matches=args.flush_matches,
            use_bronze_writer_lock=args.use_bronze_writer_lock,
        )
        summary = {"mode": "replay", **res.to_dict()}
        _write_summary(args.out, summary)
        return 0

    control_url = (
        args.control_url
        or os.environ.get("SOFASCORE_PLAYERS_PROXY_CONTROL_URL", "")
        or os.environ.get("SOFASCORE_PROXY_CONTROL_URL", "")
    ).strip()
    if not control_url:
        raise ValueError("--control-url or SOFASCORE_PLAYERS_PROXY_CONTROL_URL is required for collect")

    total_budget_bytes = int(args.budget_cap_mb * 1024 * 1024)
    run_id = f"sofascore-heatmaps-{uuid.uuid4().hex[:12]}"
    pywriter = None if args.skip_bronze else pywriter_factory()

    if args.lease_mode == "shared":
        shared_transport = SafariLeaseHeatmapTransport(
            control_url=control_url,
            budget_cap_bytes=total_budget_bytes,
            run_id=run_id,
            task_id="heatmap_shared_pool",
            dag_id=args.dag_id,
            per_lease_max_bytes=min(DEFAULT_LEASE_MAX_BYTES, total_budget_bytes),
            lease_ttl_seconds=DEFAULT_LEASE_TTL_SECONDS,
            rate_limiter=HeatmapRateLimiter(args.rate_limit_per_minute),
        )
        res = run_heatmap_collection(
            plans,
            raw_store=raw_store,
            shared_transport=shared_transport,
            pyiceberg_writer=pywriter,
            checkpoint_path=args.checkpoint or None,
            workers=args.workers,
            flush_matches=args.flush_matches,
            batch_id=run_id,
            use_bronze_writer_lock=args.use_bronze_writer_lock,
            max_runtime_seconds=args.max_runtime_seconds,
        )
    else:
        per_worker_budget = max(1, total_budget_bytes // args.workers)

        def _transport_factory(worker_idx: int) -> SafariLeaseHeatmapTransport:
            return SafariLeaseHeatmapTransport(
                control_url=control_url,
                budget_cap_bytes=per_worker_budget,
                run_id=run_id,
                task_id=f"heatmap_worker_{worker_idx}",
                dag_id=args.dag_id,
                per_lease_max_bytes=min(DEFAULT_LEASE_MAX_BYTES, per_worker_budget),
                lease_ttl_seconds=DEFAULT_LEASE_TTL_SECONDS,
                rate_limiter=HeatmapRateLimiter(args.rate_limit_per_minute),
            )

        res = run_heatmap_collection(
            plans,
            raw_store=raw_store,
            transport_factory=_transport_factory,
            pyiceberg_writer=pywriter,
            checkpoint_path=args.checkpoint or None,
            workers=args.workers,
            flush_matches=args.flush_matches,
            batch_id=run_id,
            use_bronze_writer_lock=args.use_bronze_writer_lock,
            max_runtime_seconds=args.max_runtime_seconds,
        )
    summary = {"mode": "collect", **res.to_dict()}
    _write_summary(args.out, summary)
    return 0 if res.halted_reason is None else 2


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return run_cli()


if __name__ == "__main__":
    sys.exit(main())
