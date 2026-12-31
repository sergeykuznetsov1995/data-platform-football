#!/usr/bin/env python3
"""Safe audit & one-off compaction CLI for bloated WhoScored Bronze tables.

Defaults to ``--dry-run`` (strictly read-only: no locks, no DML, no OPTIMIZE).
``--execute`` requires an explicit ``--table`` and generalizes the verified
29.12.2026 cleanup contract:

- Captures pre-DML Iceberg snapshot ID and ``*_current`` row-count/checksum
  fingerprints before any write.
- Holds repository commit locks matching live writers (nested outer
  ``scope:*`` / ``scope-stage:*`` before inner ``scope-table:*`` for scope
  tables to match ``commit_scope_bundle`` lock ordering; ``catalog`` for
  catalog tables). Profile tables are append-only and perform zero ``DELETE``s,
  using non-destructive ``EXECUTE optimize`` without auto-rolling back
  concurrent appends.
- Routes every Trino write (``DELETE`` / ``EXECUTE optimize``) through
  ``trino.budget.statement(['commit:iceberg.bronze.<table>'], ...)``.
- Never calls ``expire_snapshots`` or ``remove_orphan_files`` (preserves full
  14-day Iceberg rollback history).
- Automatically rolls back to the pre-DML snapshot if post-write ``*_current``
  fingerprints differ or if any target partition retains delete files.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Sequence

STAGE_FEED_TABLES: tuple[str, ...] = (
    "whoscored_player_stage_stats",
    "whoscored_team_stage_stats",
)
SCOPE_SNAPSHOT_TABLES: tuple[str, ...] = (
    "whoscored_schedule",
    "whoscored_match_incidents",
    "whoscored_match_bets",
    "whoscored_stage_standings",
    "whoscored_stage_forms",
    "whoscored_stage_streaks",
    "whoscored_stage_performance",
)
CATALOG_TABLES: tuple[str, ...] = (
    "whoscored_competitions",
    "whoscored_seasons",
    "whoscored_stages",
)
PROFILE_TABLES: tuple[str, ...] = (
    "whoscored_player_profile_versions",
    "whoscored_profile_ingest_manifest",
    "whoscored_player_stage_participations",
    "whoscored_player_characteristics",
)
ALL_SUPPORTED_TABLES: tuple[str, ...] = (
    *STAGE_FEED_TABLES,
    *SCOPE_SNAPSHOT_TABLES,
    *CATALOG_TABLES,
    *PROFILE_TABLES,
)
_FAMILY_BY_TABLE: dict[str, str] = {
    **{t: "stage_feeds" for t in STAGE_FEED_TABLES},
    **{t: "scope_snapshots" for t in SCOPE_SNAPSHOT_TABLES},
    **{t: "catalog" for t in CATALOG_TABLES},
    **{t: "profiles" for t in PROFILE_TABLES},
}
_CHECKSUM_KEY_BY_TABLE: dict[str, str] = {
    "whoscored_player_stage_stats": "entity_key",
    "whoscored_team_stage_stats": "entity_key",
    "whoscored_schedule": "game_id",
    "whoscored_match_incidents": "entity_key",
    "whoscored_match_bets": "entity_key",
    "whoscored_stage_standings": "entity_key",
    "whoscored_stage_forms": "entity_key",
    "whoscored_stage_streaks": "entity_key",
    "whoscored_stage_performance": "entity_key",
    "whoscored_competitions": "record_key",
    "whoscored_seasons": "record_key",
    "whoscored_stages": "record_key",
    "whoscored_player_profile_versions": "player_id",
    "whoscored_profile_ingest_manifest": "player_id",
    "whoscored_player_stage_participations": "player_id",
    "whoscored_player_characteristics": "player_id",
}
_SAFE_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_SNAPSHOT_ID_RE = re.compile(r"^[0-9]+$")


def _sql_str(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _parse_scope(raw: str) -> tuple[str, str]:
    league, sep, season = str(raw).rpartition("=")
    league = league.strip()
    season = season.strip()
    if not sep or not league or not season:
        raise ValueError(f"Invalid --scope {raw!r}; expected LEAGUE=SEASON")
    return league, season


def _table_family(table: str) -> str:
    if table not in _FAMILY_BY_TABLE or not _SAFE_IDENT_RE.fullmatch(table):
        raise ValueError(f"Unsupported WhoScored Bronze table: {table!r}")
    return _FAMILY_BY_TABLE[table]


def _q(trino: Any, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(r) for r in trino.execute_query(sql)]


def _snapshot_id(trino: Any, table: str) -> str:
    rows = _q(
        trino,
        f'SELECT value FROM iceberg.bronze."{table}$properties" '
        "WHERE key = 'current-snapshot-id'",
    )
    if not rows or not _SNAPSHOT_ID_RE.fullmatch(str(rows[0][0])):
        raise RuntimeError(f"{table}: invalid or missing current-snapshot-id")
    return str(rows[0][0])


def _file_summary(trino: Any, table: str) -> dict[str, Any]:
    rows = _q(
        trino,
        "SELECT content, count(*), coalesce(sum(record_count), 0), "
        "coalesce(sum(file_size_in_bytes), 0) "
        f'FROM iceberg.bronze."{table}$files" '
        "GROUP BY 1 ORDER BY 1",
    )
    data_files = delete_files = data_rows = delete_rows = total_bytes = 0
    for content, files, records, fbytes in rows:
        if int(content) == 0:
            data_files += int(files)
            data_rows += int(records)
        else:
            delete_files += int(files)
            delete_rows += int(records)
        total_bytes += int(fbytes)
    return {
        "data_files": data_files,
        "delete_files": delete_files,
        "data_rows": data_rows,
        "delete_rows": delete_rows,
        "bytes": total_bytes,
        "mib": round(total_bytes / 1048576.0, 2),
    }


def _current_row_count(trino: Any, table: str) -> Optional[int]:
    family = _table_family(table)
    if family == "profiles":
        return None
    rows = _q(trino, f"SELECT count(*) FROM iceberg.bronze.{table}_current")
    return int(rows[0][0]) if rows else 0


def _partition_candidates(
    trino: Any,
    table: str,
    *,
    requested_scopes: Sequence[tuple[str, str]] = (),
    max_partitions: Optional[int] = None,
) -> list[dict[str, Any]]:
    family = _table_family(table)
    if family not in {"stage_feeds", "scope_snapshots"}:
        return []
    where = ""
    if requested_scopes:
        clause = " OR ".join(
            f"(partition.league = {_sql_str(lg)} AND partition.season = {_sql_str(sn)})"
            for lg, sn in requested_scopes
        )
        where = f"WHERE {clause} "
    rows = _q(
        trino,
        "SELECT partition.league, partition.season, "
        "sum(CASE WHEN content = 0 THEN 1 ELSE 0 END) AS data_files, "
        "sum(CASE WHEN content <> 0 THEN 1 ELSE 0 END) AS delete_files, "
        "coalesce(sum(CASE WHEN content = 0 THEN record_count ELSE 0 END), 0) AS data_rows, "
        "coalesce(sum(CASE WHEN content <> 0 THEN record_count ELSE 0 END), 0) AS delete_rows, "
        "coalesce(sum(file_size_in_bytes), 0) AS total_bytes "
        f'FROM iceberg.bronze."{table}$files" '
        f"{where}"
        "GROUP BY 1, 2 "
        "HAVING sum(CASE WHEN content <> 0 THEN 1 ELSE 0 END) > 0 "
        "OR sum(CASE WHEN content = 0 THEN 1 ELSE 0 END) > 1 "
        "ORDER BY delete_files DESC, total_bytes DESC, data_files DESC",
    )
    out = [
        {
            "league": str(r[0]),
            "season": str(r[1]),
            "scope": f"{r[0]}={r[1]}",
            "data_files": int(r[2]),
            "delete_files": int(r[3]),
            "data_rows": int(r[4]),
            "delete_rows": int(r[5]),
            "mib": round(int(r[6]) / 1048576.0, 2),
        }
        for r in rows
    ]
    if max_partitions is not None:
        return out[: max(0, int(max_partitions))]
    return out


def _winning_scope_batches(
    trino: Any,
    table: str,
    scopes: Sequence[tuple[str, str]],
) -> dict[tuple[str, str], list[str]]:
    if not scopes:
        return {}
    family = _table_family(table)
    where = " OR ".join(
        f"(league = {_sql_str(lg)} AND season = {_sql_str(sn)})"
        for lg, sn in scopes
    )
    if family == "stage_feeds":
        sql = (
            "SELECT league, season, batch_id FROM ("
            "SELECT league, season, batch_id, "
            "row_number() OVER (PARTITION BY league, season "
            "ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC) AS rn "
            "FROM iceberg.bronze.whoscored_scope_ingest_manifest "
            f"WHERE ({where}) AND state = 'success' "
            f"AND json_extract_scalar(entity_counts_json, '$.{table}') IS NOT NULL"
            ") WHERE rn = 1"
        )
    else:
        sql = (
            "SELECT league, season, batch_id "
            "FROM iceberg.bronze.whoscored_scope_ingest_latest_success "
            f"WHERE ({where}) "
            f"AND json_extract_scalar(entity_counts_json, '$.{table}') IS NOT NULL"
        )
    winners: dict[tuple[str, str], list[str]] = {}
    for lg, sn, bid in _q(trino, sql):
        key = (str(lg), str(sn))
        batch = str(bid)
        if batch not in winners.setdefault(key, []):
            winners[key].append(batch)
    for key in winners:
        winners[key].sort()
    return winners


def _winning_catalog_batches(trino: Any) -> list[str]:
    rows = _q(
        trino,
        "SELECT batch_id, parent_catalog_batch_id "
        "FROM iceberg.bronze.whoscored_catalog_manifest "
        "WHERE state = 'success' "
        "ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC LIMIT 1",
    )
    if not rows:
        return []
    keep = [str(rows[0][0])]
    if rows[0][1]:
        parent = str(rows[0][1])
        if parent not in keep:
            keep.append(parent)
    return keep


def _scope_fingerprints(
    trino: Any,
    table: str,
    scopes: Sequence[tuple[str, str]],
) -> dict[str, dict[str, Any]]:
    key_col = _CHECKSUM_KEY_BY_TABLE[table]
    where = " OR ".join(
        f"(league = {_sql_str(lg)} AND season = {_sql_str(sn)})"
        for lg, sn in scopes
    )
    rows = _q(
        trino,
        "SELECT league, season, count(*), "
        f"count(DISTINCT CAST({key_col} AS VARCHAR)), "
        f"to_hex(checksum(CAST({key_col} AS VARCHAR))), "
        "to_hex(checksum(_scope_batch_id)) "
        f"FROM iceberg.bronze.{table}_current "
        f"WHERE {where} "
        "GROUP BY 1, 2 ORDER BY 1, 2",
    )
    return {
        f"{r[0]}={r[1]}": {
            "rows": int(r[2]),
            "distinct_keys": int(r[3]),
            "checksum_key": str(r[4]) if r[4] is not None else None,
            "checksum_batch": str(r[5]) if r[5] is not None else None,
        }
        for r in rows
    }


def _table_fingerprint(trino: Any, table: str) -> dict[str, Any]:
    family = _table_family(table)
    key_col = _CHECKSUM_KEY_BY_TABLE[table]
    if family == "catalog":
        rows = _q(
            trino,
            "SELECT count(*), "
            f"count(DISTINCT CAST({key_col} AS VARCHAR)), "
            f"to_hex(checksum(CAST({key_col} AS VARCHAR))), "
            "to_hex(checksum(_catalog_batch_id)) "
            f"FROM iceberg.bronze.{table}_current",
        )
        r = rows[0] if rows else (0, 0, None, None)
        return {
            "rows": int(r[0]),
            "distinct_keys": int(r[1]),
            "checksum_key": str(r[2]) if r[2] is not None else None,
            "checksum_batch": str(r[3]) if r[3] is not None else None,
        }
    rows = _q(
        trino,
        "SELECT count(*), "
        f"count(DISTINCT CAST({key_col} AS VARCHAR)), "
        f"to_hex(checksum(CAST({key_col} AS VARCHAR))) "
        f"FROM iceberg.bronze.{table}",
    )
    r = rows[0] if rows else (0, 0, None)
    return {
        "rows": int(r[0]),
        "distinct_keys": int(r[1]),
        "checksum_key": str(r[2]) if r[2] is not None else None,
    }


def _partition_delete_file_counts(
    trino: Any,
    table: str,
    scopes: Sequence[tuple[str, str]],
) -> dict[str, int]:
    where = " OR ".join(
        f"(partition.league = {_sql_str(lg)} AND partition.season = {_sql_str(sn)})"
        for lg, sn in scopes
    )
    rows = _q(
        trino,
        "SELECT partition.league, partition.season, count(*) "
        f'FROM iceberg.bronze."{table}$files" '
        f"WHERE content <> 0 AND ({where}) "
        "GROUP BY 1, 2",
    )
    return {f"{r[0]}={r[1]}": int(r[2]) for r in rows}


def _commit_write(
    trino: Any,
    table: str,
    sql: str,
    *,
    rejected: Callable[[BaseException], bool],
) -> float:
    from scrapers.base.trino_manager import TrinoTableManager

    t0 = time.monotonic()
    with trino.budget.statement(
        [f"commit:iceberg.bronze.{table}"],
        rejected=rejected,
    ):
        if isinstance(trino, TrinoTableManager):
            TrinoTableManager._execute(trino, sql, replay_safe=False)
        else:
            trino._execute(sql)
    return round(time.monotonic() - t0, 2)


def _rollback_snapshot(
    trino: Any,
    table: str,
    pre_snapshot_id: str,
    *,
    rejected: Callable[[BaseException], bool],
) -> None:
    _commit_write(
        trino,
        table,
        f"CALL iceberg.system.rollback_to_snapshot('bronze', '{table}', {pre_snapshot_id})",
        rejected=rejected,
    )


def run_dry_run_audit(
    trino: Any,
    tables: Sequence[str],
    *,
    requested_scopes: Sequence[tuple[str, str]] = (),
    max_partitions: Optional[int] = None,
) -> dict[str, Any]:
    report: dict[str, Any] = {
        "mode": "dry-run",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "tables": {},
    }
    for table in tables:
        family = _table_family(table)
        files = _file_summary(trino, table)
        logical_rows = _current_row_count(trino, table)
        bloat_ratio = (
            round(files["data_rows"] / logical_rows, 2)
            if logical_rows and logical_rows > 0
            else None
        )
        entry: dict[str, Any] = {
            "family": family,
            "files": files,
            "logical_current_rows": logical_rows,
            "bloat_ratio": bloat_ratio,
        }
        if family in {"stage_feeds", "scope_snapshots"}:
            entry["candidate_partitions"] = _partition_candidates(
                trino,
                table,
                requested_scopes=requested_scopes,
                max_partitions=max_partitions,
            )
            entry["candidate_count"] = len(entry["candidate_partitions"])
        report["tables"][table] = entry
    return report


def run_execute_compaction(
    *,
    repo: Any,
    trino: Any,
    table: str,
    requested_scopes: Sequence[tuple[str, str]] = (),
    max_partitions: Optional[int] = None,
    rejected: Callable[[BaseException], bool],
) -> dict[str, Any]:
    family = _table_family(table)
    receipt: dict[str, Any] = {
        "mode": "execute",
        "table": table,
        "family": family,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "expire_snapshots_run": False,
        "remove_orphan_files_run": False,
        "deleted_rows_before": 0,
        "optimize_timings_s": {},
        "rolled_back": False,
    }

    if family in {"stage_feeds", "scope_snapshots"}:
        candidates = _partition_candidates(
            trino,
            table,
            requested_scopes=requested_scopes,
            max_partitions=max_partitions,
        )
        target_scopes = [(c["league"], c["season"]) for c in candidates]
        if not target_scopes:
            receipt["status"] = "noop"
            receipt["reason"] = "no bloated partitions matched"
            receipt["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
            return receipt
        receipt["targets"] = [f"{lg}={sn}" for lg, sn in target_scopes]
        outer_locks: list[str] = []
        if family == "stage_feeds":
            for lg, sn in target_scopes:
                outer_locks.append(f"scope:{lg}:{sn}:stages")
                outer_locks.append(f"scope-stage:{lg}:{sn}")
        else:
            for lg, sn in target_scopes:
                outer_locks.append(f"scope:{lg}:{sn}:season")
                outer_locks.append(f"scope:{lg}:{sn}:schedule")
        # Nest outer scope locks BEFORE inner scope-table lock to match
        # commit_scope_bundle ordering (note: '-' sorts before ':' in a single call).
        with repo._commit_locks(tuple(outer_locks)), repo._commit_locks(
            (f"scope-table:{table}",)
        ):
            pre_snapshot = _snapshot_id(trino, table)
            receipt["pre_snapshot_id"] = pre_snapshot
            receipt["pre_files"] = _file_summary(trino, table)
            winners = _winning_scope_batches(trino, table, target_scopes)
            missing_winners = [
                f"{lg}={sn}" for lg, sn in target_scopes if not winners.get((lg, sn))
            ]
            if missing_winners:
                raise RuntimeError(
                    f"{table}: missing winning manifest for {missing_winners}"
                )
            pre_fp = _scope_fingerprints(trino, table, target_scopes)
            receipt["pre_fingerprints"] = pre_fp
            del_where = " OR ".join(
                (
                    f"(league = {_sql_str(lg)} AND season = {_sql_str(sn)} "
                    "AND _scope_batch_id IS NOT NULL "
                    f"AND _scope_batch_id NOT IN ({','.join(_sql_str(b) for b in winners[(lg, sn)])}))"
                )
                for lg, sn in target_scopes
            )
            cnt_rows = _q(
                trino,
                f"SELECT count(*) FROM iceberg.bronze.{table} WHERE {del_where}",
            )
            non_winning_rows = int(cnt_rows[0][0]) if cnt_rows else 0
            receipt["deleted_rows_before"] = non_winning_rows
            if non_winning_rows > 0:
                receipt["delete_elapsed_s"] = _commit_write(
                    trino,
                    table,
                    f"DELETE FROM iceberg.bronze.{table} WHERE {del_where}",
                    rejected=rejected,
                )
            for lg, sn in target_scopes:
                pkey = f"{lg}={sn}"
                elapsed = _commit_write(
                    trino,
                    table,
                    f"ALTER TABLE iceberg.bronze.{table} "
                    "EXECUTE optimize(file_size_threshold => '1GB') "
                    f"WHERE league = {_sql_str(lg)} AND season = {_sql_str(sn)}",
                    rejected=rejected,
                )
                receipt["optimize_timings_s"][pkey] = elapsed
            post_fp = _scope_fingerprints(trino, table, target_scopes)
            post_deletes = _partition_delete_file_counts(trino, table, target_scopes)
            receipt["post_snapshot_id"] = _snapshot_id(trino, table)
            receipt["post_files"] = _file_summary(trino, table)
            receipt["post_fingerprints"] = post_fp
            receipt["post_delete_file_counts"] = post_deletes
            if post_fp != pre_fp or post_deletes:
                _rollback_snapshot(trino, table, pre_snapshot, rejected=rejected)
                receipt["rolled_back"] = True
                receipt["status"] = "rolled_back"
                receipt["reason"] = (
                    "fingerprint mismatch" if post_fp != pre_fp else "delete files remain"
                )
                receipt["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
                return receipt
    elif family == "catalog":
        with repo._commit_locks(("catalog",)):
            pre_snapshot = _snapshot_id(trino, table)
            receipt["pre_snapshot_id"] = pre_snapshot
            receipt["pre_files"] = _file_summary(trino, table)
            keep_batches = _winning_catalog_batches(trino)
            if not keep_batches:
                raise RuntimeError(f"{table}: no winning catalog manifest found")
            receipt["keep_catalog_batches"] = keep_batches
            pre_fp = _table_fingerprint(trino, table)
            receipt["pre_fingerprints"] = pre_fp
            del_where = (
                "_catalog_batch_id IS NOT NULL "
                f"AND _catalog_batch_id NOT IN ({','.join(_sql_str(b) for b in keep_batches)})"
            )
            cnt_rows = _q(
                trino,
                f"SELECT count(*) FROM iceberg.bronze.{table} WHERE {del_where}",
            )
            non_winning_rows = int(cnt_rows[0][0]) if cnt_rows else 0
            receipt["deleted_rows_before"] = non_winning_rows
            if non_winning_rows > 0:
                receipt["delete_elapsed_s"] = _commit_write(
                    trino,
                    table,
                    f"DELETE FROM iceberg.bronze.{table} WHERE {del_where}",
                    rejected=rejected,
                )
            receipt["optimize_timings_s"]["__all__"] = _commit_write(
                trino,
                table,
                f"ALTER TABLE iceberg.bronze.{table} "
                "EXECUTE optimize(file_size_threshold => '1GB')",
                rejected=rejected,
            )
            post_fp = _table_fingerprint(trino, table)
            post_files = _file_summary(trino, table)
            receipt["post_snapshot_id"] = _snapshot_id(trino, table)
            receipt["post_files"] = post_files
            receipt["post_fingerprints"] = post_fp
            if post_fp != pre_fp or post_files["delete_files"] > 0:
                _rollback_snapshot(trino, table, pre_snapshot, rejected=rejected)
                receipt["rolled_back"] = True
                receipt["status"] = "rolled_back"
                receipt["reason"] = (
                    "fingerprint mismatch"
                    if post_fp != pre_fp
                    else "delete files remain"
                )
                receipt["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
                return receipt
    else:
        # Profiles are append-only: optimize tiny bucket files only, zero DELETEs.
        # Live profile writers lock per player_id rather than table-wide, so a
        # strictly larger row/distinct-key count with zero delete files reflects
        # concurrent appends and MUST NOT be rolled back.
        pre_snapshot = _snapshot_id(trino, table)
        receipt["pre_snapshot_id"] = pre_snapshot
        receipt["pre_files"] = _file_summary(trino, table)
        pre_fp = _table_fingerprint(trino, table)
        receipt["pre_fingerprints"] = pre_fp
        receipt["optimize_timings_s"]["__all__"] = _commit_write(
            trino,
            table,
            f"ALTER TABLE iceberg.bronze.{table} "
            "EXECUTE optimize(file_size_threshold => '1GB')",
            rejected=rejected,
        )
        post_fp = _table_fingerprint(trino, table)
        post_files = _file_summary(trino, table)
        receipt["post_snapshot_id"] = _snapshot_id(trino, table)
        receipt["post_files"] = post_files
        receipt["post_fingerprints"] = post_fp
        shrank = (
            post_fp["rows"] < pre_fp["rows"]
            or post_fp["distinct_keys"] < pre_fp["distinct_keys"]
            or (
                post_fp["rows"] == pre_fp["rows"]
                and post_fp != pre_fp
            )
        )
        rollback_reason = "fingerprint shrink or mismatch" if shrank else ""
        if (
            not shrank
            and post_files["delete_files"] == 0
            and post_fp["rows"] > pre_fp["rows"]
        ):
            lost_rows = _q(
                trino,
                "SELECT count(*) FROM ("
                "SELECT player_id, count(*) AS cnt "
                f"FROM iceberg.bronze.{table} FOR VERSION AS OF {pre_snapshot} "
                "GROUP BY 1"
                ") pre LEFT JOIN ("
                "SELECT player_id, count(*) AS cnt "
                f"FROM iceberg.bronze.{table} "
                "GROUP BY 1"
                ") post ON post.player_id = pre.player_id "
                "WHERE post.player_id IS NULL OR post.cnt < pre.cnt",
            )
            lost_players = int(lost_rows[0][0]) if lost_rows else 0
            receipt["lost_players_vs_pre_snapshot"] = lost_players
            if lost_players > 0:
                shrank = True
                rollback_reason = f"lost {lost_players} players vs pre-snapshot"
            else:
                receipt["concurrent_appends_detected"] = True
        if shrank or post_files["delete_files"] > 0:
            _rollback_snapshot(trino, table, pre_snapshot, rejected=rejected)
            receipt["rolled_back"] = True
            receipt["status"] = "rolled_back"
            receipt["reason"] = rollback_reason or "delete files remain"
            receipt["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
            return receipt

    receipt["status"] = "success"
    receipt["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    return receipt


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Audit (default --dry-run) or compact bloated WhoScored Bronze "
            "Iceberg tables without expiring rollback snapshots."
        )
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Read-only bloat audit (default).",
    )
    mode.add_argument(
        "--execute",
        action="store_true",
        default=False,
        help="Run locked DELETE + OPTIMIZE for one explicit --table.",
    )
    parser.add_argument(
        "--table",
        choices=ALL_SUPPORTED_TABLES,
        default=None,
        help="Single WhoScored Bronze table (required for --execute).",
    )
    parser.add_argument(
        "--scope",
        action="append",
        default=[],
        help="Optional LEAGUE=SEASON scope filter (repeatable).",
    )
    parser.add_argument(
        "--max-partitions",
        type=int,
        default=None,
        help="Bound the number of partitions inspected/compacted.",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Optional path to write the JSON audit/receipt report.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.execute and not args.table:
        parser.error("--execute requires an explicit --table")
    if args.max_partitions is not None and args.max_partitions < 1:
        parser.error("--max-partitions must be >= 1")
    scopes = tuple(_parse_scope(raw) for raw in args.scope)
    tables = (args.table,) if args.table else ALL_SUPPORTED_TABLES

    from scrapers.whoscored.repository import WhoScoredRepository
    from scrapers.whoscored.trino import (
        WhoScoredTrinoManager,
        _write_definitely_rejected,
        shared_dq_budget,
    )

    if args.execute:
        with WhoScoredRepository() as repo:
            with WhoScoredTrinoManager() as trino:
                report = run_execute_compaction(
                    repo=repo,
                    trino=trino,
                    table=str(args.table),
                    requested_scopes=scopes,
                    max_partitions=args.max_partitions,
                    rejected=_write_definitely_rejected,
                )
    else:
        with WhoScoredTrinoManager(budget=shared_dq_budget()) as trino:
            report = run_dry_run_audit(
                trino,
                tables,
                requested_scopes=scopes,
                max_partitions=args.max_partitions,
            )

    payload = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.output:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(payload, encoding="utf-8")
    sys.stdout.write(payload)
    return 0 if report.get("status", "success") in {"success", "noop"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
