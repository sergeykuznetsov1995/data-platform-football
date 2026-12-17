#!/usr/bin/env python3
"""Offline bulk raw-replay backfill for bronze.sofascore_lineups (#1367).

Populates missing ``player_name``, ``formation``, ``missing_players_json``, and
``support_staff_json`` on historical ``iceberg.bronze.sofascore_lineups`` rows
from already-committed immutable SeaweedFS S3 raw blobs (``source_request_count=0``).

Safety properties:
- Zero network requests to SofaScore.
- Fail-closed ``TRINO_USER == 'src_sofascore'`` check (prevents #2127 load-meter
  ``airflow_table_use`` / ``unattributed_airflow_read`` violations).
- Every blob is verified by content-addressed SHA256 via ``RawPayloadStore.load_blob_json``.
- Reuses canonical ``SofaScoreScraper._flatten_lineup_side`` parsing.
- Stages multi-partition batches into a unique transient ``__stg_`` table
  OUTSIDE ``bronze_writer_lock``, verifies exact staged row count, then acquires
  ``bronze_writer_lock`` ONLY for a single partition-pruned update-only
  ``MERGE WHEN MATCHED THEN UPDATE SET ...`` (never deletes or inserts rows,
  never overwrites existing non-empty values, and always drops the stage table).
- Keeps Trino commits/scans minimal (~30-50 commits for ~2,158 partitions) to
  stay well below the #2127 1,440/day per-table norm.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import sys
import tempfile
import time
from typing import Any, Callable, Mapping, Optional, Sequence
import uuid

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scrapers.base.trino_manager import TrinoTableManager
from scrapers.sofascore.raw_store import RawPayloadStore
from scrapers.sofascore.scraper import SofaScoreScraper
from scrapers.sofascore.writer_lock import (
    WRITER_LOCK_TIMEOUT_ENV,
    bronze_writer_lock,
)

logger = logging.getLogger(__name__)

REQUIRED_TRINO_USER = "src_sofascore"
TARGET_SCHEMA = "bronze"
TARGET_TABLE = "sofascore_lineups"
STAGE_COLUMNS: tuple[str, ...] = (
    "league",
    "season",
    "match_id",
    "player_id",
    "team_side",
    "player_name",
    "formation",
    "missing_players_json",
    "support_staff_json",
)
STAGE_COLUMN_TYPES: dict[str, str] = {col: "varchar" for col in STAGE_COLUMNS}


@dataclass(frozen=True)
class PartitionWork:
    league: str
    season: str
    missing_rows: int
    distinct_blobs: int


@dataclass(frozen=True)
class BlobRef:
    league: str
    season: str
    match_id: str
    raw_blob_key: str
    raw_content_hash: Optional[str]
    needs_other_fields: bool = True


def _sql_literal(value: str) -> str:
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError(f"Invalid SQL string value: {value!r}")
    return "'" + value.replace("'", "''") + "'"


def _partition_pruning_predicate(
    partitions: Sequence[tuple[str, str]],
    *,
    alias: Optional[str] = None,
) -> str:
    """Build scalar IN bounds + exact pair disjunction for Trino Iceberg pruning (#1836)."""
    if not partitions:
        raise ValueError("At least one (league, season) partition is required")
    prefix = f"{alias}." if alias else ""
    leagues: list[str] = []
    seasons: list[str] = []
    seen_leagues: set[str] = set()
    seen_seasons: set[str] = set()
    pair_clauses: list[str] = []
    seen_pairs: set[tuple[str, str]] = set()
    for league, season in partitions:
        if not league or not season:
            raise ValueError(f"Empty partition key component: {(league, season)!r}")
        if league not in seen_leagues:
            seen_leagues.add(league)
            leagues.append(_sql_literal(league))
        if season not in seen_seasons:
            seen_seasons.add(season)
            seasons.append(_sql_literal(season))
        if (league, season) not in seen_pairs:
            seen_pairs.add((league, season))
            pair_clauses.append(
                f"({prefix}league = {_sql_literal(league)} "
                f"AND {prefix}season = {_sql_literal(season)})"
            )
    leagues_in = ", ".join(leagues)
    seasons_in = ", ".join(seasons)
    pairs_or = " OR ".join(pair_clauses)
    return (
        f"{prefix}league IN ({leagues_in}) "
        f"AND {prefix}season IN ({seasons_in}) "
        f"AND ({pairs_or})"
    )


def build_plan_sql(
    *,
    catalog: str = "iceberg",
    league: Optional[str] = None,
    season: Optional[str] = None,
    after_league: Optional[str] = None,
    after_season: Optional[str] = None,
    min_missing_rows: int = 1,
) -> str:
    if (after_league is None) != (after_season is None):
        raise ValueError("after_league and after_season must either both be set or both be None")
    predicates = [
        "(player_name IS NULL OR trim(CAST(player_name AS varchar)) = '')"
    ]
    if league is not None:
        predicates.append(f"league = {_sql_literal(league)}")
    if season is not None:
        predicates.append(f"season = {_sql_literal(season)}")
    if after_league is not None and after_season is not None:
        predicates.append(
            f"(league > {_sql_literal(after_league)} "
            f"OR (league = {_sql_literal(after_league)} "
            f"AND season > {_sql_literal(after_season)}))"
        )
    where_sql = " AND ".join(predicates)
    return (
        "SELECT league, season, COUNT(*) AS missing_rows, "
        "COUNT(DISTINCT raw_blob_key) AS distinct_blobs "
        f"FROM {catalog}.{TARGET_SCHEMA}.{TARGET_TABLE} "
        f"WHERE {where_sql} "
        "GROUP BY league, season "
        f"HAVING COUNT(*) >= {int(min_missing_rows)} "
        "ORDER BY league, season"
    )


def build_batch_blobs_sql(
    partitions: Sequence[tuple[str, str]],
    *,
    catalog: str = "iceberg",
) -> str:
    part_pred = _partition_pruning_predicate(partitions)
    return (
        "SELECT league, season, CAST(match_id AS varchar) AS match_id, "
        "raw_blob_key, raw_content_hash, "
        "MAX(CASE WHEN formation IS NULL OR missing_players_json IS NULL "
        "OR support_staff_json IS NULL THEN 1 ELSE 0 END) AS needs_other_fields "
        f"FROM {catalog}.{TARGET_SCHEMA}.{TARGET_TABLE} "
        f"WHERE {part_pred} "
        "AND (player_name IS NULL OR trim(CAST(player_name AS varchar)) = '') "
        "GROUP BY league, season, CAST(match_id AS varchar), raw_blob_key, raw_content_hash "
        "ORDER BY league, season, match_id, raw_blob_key"
    )


def build_create_stage_sql(catalog: str, stage_table: str) -> str:
    cols = ", ".join(f'"{c}" varchar' for c in STAGE_COLUMNS)
    return f"CREATE TABLE {catalog}.{TARGET_SCHEMA}.{stage_table} ({cols})"


def build_update_merge_sql(
    catalog: str,
    stage_table: str,
    partitions: Sequence[tuple[str, str]],
) -> str:
    part_pred = _partition_pruning_predicate(partitions, alias="t")
    return (
        f"MERGE INTO {catalog}.{TARGET_SCHEMA}.{TARGET_TABLE} AS t "
        f"USING {catalog}.{TARGET_SCHEMA}.{stage_table} AS s "
        f"ON {part_pred} "
        "AND t.league = s.league "
        "AND t.season = s.season "
        "AND t.match_id = s.match_id "
        "AND t.player_id = s.player_id "
        "AND t.team_side = s.team_side "
        "WHEN MATCHED AND ("
        "((t.player_name IS NULL OR trim(CAST(t.player_name AS varchar)) = '') "
        "AND s.player_name IS NOT NULL AND trim(s.player_name) <> '') "
        "OR (t.formation IS NULL AND s.formation IS NOT NULL) "
        "OR (t.missing_players_json IS NULL AND s.missing_players_json IS NOT NULL) "
        "OR (t.support_staff_json IS NULL AND s.support_staff_json IS NOT NULL)"
        ") "
        "THEN UPDATE SET "
        "player_name = CASE "
        "WHEN t.player_name IS NULL OR trim(CAST(t.player_name AS varchar)) = '' "
        "THEN s.player_name ELSE t.player_name END, "
        "formation = COALESCE(t.formation, s.formation), "
        "missing_players_json = COALESCE(t.missing_players_json, s.missing_players_json), "
        "support_staff_json = COALESCE(t.support_staff_json, s.support_staff_json)"
    )


def group_partition_batches(
    work: Sequence[PartitionWork],
    *,
    batch_rows: int = 200_000,
    batch_partitions: int = 50,
) -> list[list[PartitionWork]]:
    if batch_rows <= 0 or batch_partitions <= 0:
        raise ValueError("batch_rows and batch_partitions must be positive integers")
    batches: list[list[PartitionWork]] = []
    current: list[PartitionWork] = []
    current_rows = 0
    for item in work:
        if current and (
            len(current) >= batch_partitions
            or current_rows + item.missing_rows > batch_rows
        ):
            batches.append(current)
            current = []
            current_rows = 0
        current.append(item)
        current_rows += item.missing_rows
    if current:
        batches.append(current)
    return batches


def parse_lineup_blobs(
    blob_refs: Sequence[BlobRef],
    *,
    raw_store: RawPayloadStore,
    workers: int = 8,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Read unique S3 lineup blobs in parallel and project update-only stage rows."""
    if not blob_refs:
        return pd.DataFrame(columns=list(STAGE_COLUMNS)), {
            "unique_blobs": 0,
            "parsed_rows": 0,
            "named_rows": 0,
            "updatable_other_field_rows": 0,
            "empty_source_name_rows": 0,
            "empty_source_name_samples": [],
        }

    unique_blobs: dict[str, Optional[str]] = {}
    for ref in blob_refs:
        if not ref.raw_blob_key or not str(ref.raw_blob_key).strip():
            raise ValueError(
                f"Missing raw_blob_key for {ref.league}/{ref.season} match={ref.match_id}"
            )
        expected = (
            str(ref.raw_content_hash).strip()
            if ref.raw_content_hash is not None and str(ref.raw_content_hash).strip()
            else None
        )
        prev = unique_blobs.get(ref.raw_blob_key)
        if prev is not None and expected is not None and prev != expected:
            raise ValueError(
                f"Conflicting raw_content_hash for blob {ref.raw_blob_key!r}: "
                f"{prev!r} vs {expected!r}"
            )
        if prev is None:
            unique_blobs[ref.raw_blob_key] = expected

    clamped_workers = max(1, min(16, int(workers)))

    def _load_one(item: tuple[str, Optional[str]]) -> tuple[str, dict[str, Any]]:
        blob_key, expected_hash = item
        payload = raw_store.load_blob_json(blob_key, expected_hash=expected_hash)
        if not isinstance(payload, dict):
            raise ValueError(f"Lineups payload {blob_key!r} is not a JSON object")
        return blob_key, payload

    payload_by_blob: dict[str, dict[str, Any]] = {}
    items = list(unique_blobs.items())
    if clamped_workers == 1 or len(items) <= 1:
        for item in items:
            blob_key, payload = _load_one(item)
            payload_by_blob[blob_key] = payload
    else:
        with ThreadPoolExecutor(max_workers=clamped_workers) as pool:
            for blob_key, payload in pool.map(_load_one, items):
                payload_by_blob[blob_key] = payload

    deduped: dict[tuple[str, str, str, str, str], dict[str, Optional[str]]] = {}
    empty_source_name_rows = 0
    empty_source_name_samples: list[dict[str, str]] = []
    updatable_other_field_rows = 0

    for ref in blob_refs:
        payload = payload_by_blob[ref.raw_blob_key]
        for side in ("home", "away"):
            side_payload = payload.get(side)
            if not isinstance(side_payload, dict):
                continue
            for parsed in SofaScoreScraper._flatten_lineup_side(
                ref.match_id, side, side_payload
            ):
                player_name = parsed.get("player_name")
                if player_name is not None:
                    player_name = str(player_name).strip() or None
                formation = parsed.get("formation")
                if formation is not None:
                    formation = str(formation).strip() or None
                missing_players_json = parsed.get("missing_players_json")
                support_staff_json = parsed.get("support_staff_json")

                if player_name is None:
                    empty_source_name_rows += 1
                    if len(empty_source_name_samples) < 20:
                        empty_source_name_samples.append(
                            {
                                "league": ref.league,
                                "season": ref.season,
                                "match_id": ref.match_id,
                                "player_id": str(parsed["player_id"]),
                                "team_side": side,
                            }
                        )

                has_other_fields = (
                    formation is not None
                    or missing_players_json is not None
                    or support_staff_json is not None
                )
                if player_name is None and not (ref.needs_other_fields and has_other_fields):
                    continue
                if player_name is None and ref.needs_other_fields and has_other_fields:
                    updatable_other_field_rows += 1

                key = (
                    ref.league,
                    ref.season,
                    str(parsed["match_id"]),
                    str(parsed["player_id"]),
                    side,
                )
                row = {
                    "league": ref.league,
                    "season": ref.season,
                    "match_id": str(parsed["match_id"]),
                    "player_id": str(parsed["player_id"]),
                    "team_side": side,
                    "player_name": player_name,
                    "formation": formation,
                    "missing_players_json": missing_players_json,
                    "support_staff_json": support_staff_json,
                }
                existing = deduped.get(key)
                if existing is not None:
                    if (
                        existing["player_name"]
                        and row["player_name"]
                        and existing["player_name"] != row["player_name"]
                    ):
                        raise ValueError(
                            f"Conflicting player_name for {key!r}: "
                            f"{existing['player_name']!r} vs {row['player_name']!r}"
                        )
                    for col in (
                        "player_name",
                        "formation",
                        "missing_players_json",
                        "support_staff_json",
                    ):
                        if existing[col] is None and row[col] is not None:
                            existing[col] = row[col]
                else:
                    deduped[key] = row

    rows = list(deduped.values())
    df = pd.DataFrame(rows, columns=list(STAGE_COLUMNS))
    named_rows = sum(1 for r in rows if r["player_name"] is not None)
    return df, {
        "unique_blobs": len(unique_blobs),
        "parsed_rows": len(rows),
        "named_rows": named_rows,
        "updatable_other_field_rows": updatable_other_field_rows,
        "empty_source_name_rows": empty_source_name_rows,
        "empty_source_name_samples": empty_source_name_samples,
    }


def _assert_source_trino_user(trino_manager: Any) -> None:
    user = getattr(trino_manager, "user", None)
    if user != REQUIRED_TRINO_USER:
        raise RuntimeError(
            f"Refusing to access Bronze lineups under Trino user {user!r}; "
            f"expected {REQUIRED_TRINO_USER!r} (set TRINO_USER={REQUIRED_TRINO_USER})"
        )


def apply_batch_update(
    trino_manager: TrinoTableManager,
    stage_df: pd.DataFrame,
    partitions: Sequence[tuple[str, str]],
    *,
    lock_timeout_s: float = 120.0,
    writer_lock_factory: Callable[..., Any] = bronze_writer_lock,
    stage_batch_size: int = 5000,
    environ: Optional[Mapping[str, str]] = None,
) -> dict[str, Any]:
    """Stage parsed rows outside writer_lock, verify count, then MERGE under lock."""
    _assert_source_trino_user(trino_manager)
    if stage_df.empty:
        return {
            "stage_table": None,
            "staged_rows": 0,
            "merged": False,
            "skipped_reason": "no_updatable_rows",
        }

    catalog = trino_manager.catalog
    stage_table = f"{TARGET_TABLE}__stg_{uuid.uuid4().hex[:12]}"
    created = False
    try:
        trino_manager._execute(build_create_stage_sql(catalog, stage_table))
        created = True
        inserted = trino_manager.insert_dataframe(
            TARGET_SCHEMA,
            stage_table,
            stage_df,
            batch_size=stage_batch_size,
            column_types=STAGE_COLUMN_TYPES,
        )
        if inserted != len(stage_df):
            raise RuntimeError(
                f"Staged insert count mismatch for {stage_table}: "
                f"expected={len(stage_df)}, inserted={inserted}"
            )
        count_rows = trino_manager.execute_query(
            f"SELECT count(*) FROM {catalog}.{TARGET_SCHEMA}.{stage_table}"
        )
        staged_count = int(count_rows[0][0]) if count_rows else -1
        if staged_count != len(stage_df):
            raise RuntimeError(
                f"Staged readback count mismatch for {stage_table}: "
                f"expected={len(stage_df)}, readback={staged_count}"
            )

        merge_sql = build_update_merge_sql(catalog, stage_table, partitions)
        lock_env = dict(os.environ if environ is None else environ)
        lock_env[WRITER_LOCK_TIMEOUT_ENV] = str(max(1, int(math.ceil(lock_timeout_s))))
        execute_committing = getattr(
            trino_manager, "_execute_committing", trino_manager._execute
        )
        t0 = time.monotonic()
        with writer_lock_factory(lock_env):
            execute_committing(merge_sql)
        merge_s = round(time.monotonic() - t0, 2)
        return {
            "stage_table": stage_table,
            "staged_rows": staged_count,
            "merged": True,
            "merge_seconds": merge_s,
        }
    finally:
        if created:
            try:
                trino_manager._execute(
                    f"DROP TABLE IF EXISTS {catalog}.{TARGET_SCHEMA}.{stage_table}"
                )
            except Exception as exc:
                logger.warning("Failed to drop stage table %s: %s", stage_table, exc)


def run_backfill(
    *,
    trino_manager: TrinoTableManager,
    raw_store: RawPayloadStore,
    league: Optional[str] = None,
    season: Optional[str] = None,
    after_league: Optional[str] = None,
    after_season: Optional[str] = None,
    min_missing_rows: int = 1,
    batch_rows: int = 200_000,
    batch_partitions: int = 50,
    max_batches: Optional[int] = None,
    workers: int = 8,
    lock_timeout_s: float = 120.0,
    pause_between_batches_s: float = 0.0,
    dry_run: bool = False,
    writer_lock_factory: Callable[..., Any] = bronze_writer_lock,
    environ: Optional[Mapping[str, str]] = None,
) -> dict[str, Any]:
    _assert_source_trino_user(trino_manager)
    started_at = datetime.now(timezone.utc).isoformat()
    catalog = trino_manager.catalog
    plan_rows = trino_manager.execute_query(
        build_plan_sql(
            catalog=catalog,
            league=league,
            season=season,
            after_league=after_league,
            after_season=after_season,
            min_missing_rows=min_missing_rows,
        )
    )
    work = [
        PartitionWork(
            league=str(r[0]),
            season=str(r[1]),
            missing_rows=int(r[2]),
            distinct_blobs=int(r[3]),
        )
        for r in plan_rows
    ]
    batches = group_partition_batches(
        work, batch_rows=batch_rows, batch_partitions=batch_partitions
    )
    planned_total_batches = len(batches)
    if max_batches is not None:
        if max_batches <= 0:
            raise ValueError("max_batches must be positive")
        batches = batches[:max_batches]

    summary: dict[str, Any] = {
        "started_at": started_at,
        "dry_run": dry_run,
        "source_request_count": 0,
        "planned_partitions": len(work),
        "planned_missing_rows": sum(w.missing_rows for w in work),
        "planned_batches": planned_total_batches,
        "selected_batches": len(batches),
        "batches": [],
        "resume_cursor": None,
    }

    for idx, batch in enumerate(batches, start=1):
        t_batch = time.monotonic()
        part_tuples = [(w.league, w.season) for w in batch]
        blob_query_rows = trino_manager.execute_query(
            build_batch_blobs_sql(part_tuples, catalog=catalog)
        )
        blob_refs = [
            BlobRef(
                league=str(r[0]),
                season=str(r[1]),
                match_id=str(r[2]),
                raw_blob_key=str(r[3]) if r[3] is not None else "",
                raw_content_hash=str(r[4]) if r[4] is not None else None,
                needs_other_fields=bool(int(r[5])) if len(r) > 5 and r[5] is not None else True,
            )
            for r in blob_query_rows
        ]
        stage_df, parse_stats = parse_lineup_blobs(
            blob_refs, raw_store=raw_store, workers=workers
        )
        if dry_run:
            apply_stats: dict[str, Any] = {
                "stage_table": None,
                "staged_rows": 0,
                "merged": False,
            }
        else:
            apply_stats = apply_batch_update(
                trino_manager,
                stage_df,
                part_tuples,
                lock_timeout_s=lock_timeout_s,
                writer_lock_factory=writer_lock_factory,
                environ=environ,
            )

        batch_entry = {
            "batch_index": idx,
            "partitions": len(part_tuples),
            "first_partition": list(part_tuples[0]),
            "last_partition": list(part_tuples[-1]),
            "planned_missing_rows": sum(w.missing_rows for w in batch),
            "elapsed_seconds": round(time.monotonic() - t_batch, 2),
            **parse_stats,
            **apply_stats,
        }
        summary["batches"].append(batch_entry)
        summary["resume_cursor"] = {
            "after_league": part_tuples[-1][0],
            "after_season": part_tuples[-1][1],
        }
        logger.info(
            "Batch %d/%d (%s/%s..%s/%s): partitions=%d blobs=%d parsed=%d named=%d "
            "empty_src_names=%d merged=%s elapsed=%.1fs",
            idx,
            len(batches),
            part_tuples[0][0],
            part_tuples[0][1],
            part_tuples[-1][0],
            part_tuples[-1][1],
            len(part_tuples),
            parse_stats["unique_blobs"],
            parse_stats["parsed_rows"],
            parse_stats["named_rows"],
            parse_stats["empty_source_name_rows"],
            apply_stats["merged"],
            batch_entry["elapsed_seconds"],
        )
        if pause_between_batches_s > 0 and idx < len(batches):
            time.sleep(pause_between_batches_s)

    summary["finished_at"] = datetime.now(timezone.utc).isoformat()
    summary["total_unique_blobs"] = sum(b["unique_blobs"] for b in summary["batches"])
    summary["total_parsed_rows"] = sum(b["parsed_rows"] for b in summary["batches"])
    summary["total_named_rows"] = sum(b["named_rows"] for b in summary["batches"])
    summary["total_empty_source_name_rows"] = sum(
        b["empty_source_name_rows"] for b in summary["batches"]
    )
    summary["merged_batches"] = sum(1 for b in summary["batches"] if b["merged"])
    return summary


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=".tmp-", delete=False
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink()


def _build_trino_manager() -> TrinoTableManager:
    host = os.environ.get("TRINO_HOST", "trino")
    port_env = os.environ.get("TRINO_PORT")
    port = int(port_env) if port_env else None
    trino_manager = TrinoTableManager(host=host, port=port)
    _assert_source_trino_user(trino_manager)
    return trino_manager


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Offline bulk raw-replay backfill for bronze.sofascore_lineups (#1367)."
    )
    parser.add_argument("--league", default=None, help="Optional single league filter")
    parser.add_argument("--season", default=None, help="Optional single season filter")
    parser.add_argument(
        "--after-league",
        default=None,
        help="Resume cursor: exclusive (league, season) lower bound (requires --after-season)",
    )
    parser.add_argument(
        "--after-season",
        default=None,
        help="Resume cursor: exclusive (league, season) lower bound (requires --after-league)",
    )
    parser.add_argument(
        "--min-missing-rows",
        type=int,
        default=1,
        help="Minimum missing-name rows per partition to include (default: 1)",
    )
    parser.add_argument(
        "--batch-rows",
        type=int,
        default=200_000,
        help="Target maximum missing rows per MERGE batch (default: 200000)",
    )
    parser.add_argument(
        "--batch-partitions",
        type=int,
        default=50,
        help="Maximum partitions per MERGE batch (default: 50)",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Optional cap on batches to execute in this invocation",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Parallel S3 raw-blob reader threads, 1..16 (default: 8)",
    )
    parser.add_argument(
        "--lock-timeout-s",
        type=float,
        default=120.0,
        help="Timeout waiting for bronze_writer_lock per batch MERGE (default: 120)",
    )
    parser.add_argument(
        "--pause-between-batches-s",
        type=float,
        default=0.0,
        help="Optional sleep seconds between batches (default: 0)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Read and parse S3 blobs without staging or writing to Bronze",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Optional path to write JSON execution receipt atomically",
    )
    args = parser.parse_args(argv)
    if (args.after_league is None) != (args.after_season is None):
        parser.error("--after-league and --after-season must be supplied together")
    return args


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = parse_args(argv)
    trino_manager = _build_trino_manager()
    raw_store = RawPayloadStore.from_env(optional=False)
    assert raw_store is not None
    summary = run_backfill(
        trino_manager=trino_manager,
        raw_store=raw_store,
        league=args.league,
        season=args.season,
        after_league=args.after_league,
        after_season=args.after_season,
        min_missing_rows=args.min_missing_rows,
        batch_rows=args.batch_rows,
        batch_partitions=args.batch_partitions,
        max_batches=args.max_batches,
        workers=args.workers,
        lock_timeout_s=args.lock_timeout_s,
        pause_between_batches_s=args.pause_between_batches_s,
        dry_run=args.dry_run,
    )
    if args.output:
        _write_json_atomic(Path(args.output), summary)
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
