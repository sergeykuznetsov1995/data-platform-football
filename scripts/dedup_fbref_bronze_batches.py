#!/usr/bin/env python3
"""Snapshot-reversible cleanup of historical multi-batch FBref Bronze duplicates (#2097).

Modes (mutually exclusive, default --dry-run):
  --dry-run                       Read-only scan and JSON plan; zero locks/writes.
  --apply --receipt PATH          Acquire fbref_control.publication_lock and rewrite
                                  only affected (league, season) partitions atomically.
  --rollback-from-receipt PATH    Restore each modified table to its before_snapshot_id
                                  under fbref_control.publication_lock.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Iterator, Mapping, Optional, Sequence

import pyarrow as pa

SOURCE_PARTITION_TABLES: tuple[str, ...] = (
    "fbref_schedule",
    "fbref_standings",
    "fbref_player_stats",
    "fbref_player_shooting",
    "fbref_player_playingtime",
    "fbref_player_misc",
    "fbref_keeper_keeper",
    "fbref_team_stats",
    "fbref_team_shooting",
    "fbref_team_playingtime",
    "fbref_team_misc",
)

DATABASE = "bronze"
LOCK_TTL_SECONDS = 60 * 60
_MATCH_ID_RE = re.compile(r"/matches/([0-9a-f]{8})/")
_PROJECTION_BASE_FIELDS: tuple[str, ...] = (
    "league",
    "season",
    "source_competition_id",
    "source_season_id",
    "_batch_id",
    "_ingested_at",
)


@dataclass(frozen=True)
class TableDedupPlan:
    table: str
    before_snapshot_id: Optional[int]
    before_rows: int
    after_rows: int
    removed_rows: int
    affected_partitions: tuple[tuple[str, int], ...]
    nonnull_winners: dict[tuple[str, str], str]
    null_only_winners: dict[tuple[str, int], str]
    partitions_with_nonnull: frozenset[tuple[str, int]]
    before_match_ids_count: Optional[int]
    after_match_ids_count: Optional[int]
    all_before_match_ids: frozenset[str]
    unaffected_match_ids: frozenset[str]

    def summary_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "table": self.table,
            "before_snapshot_id": self.before_snapshot_id,
            "before_rows": self.before_rows,
            "after_rows": self.after_rows,
            "removed_rows": self.removed_rows,
            "affected_partition_count": len(self.affected_partitions),
            "affected_partitions": [
                {"league": lg, "season": yr} for lg, yr in self.affected_partitions
            ],
            "nonnull_scope_count": len(self.nonnull_winners),
            "null_only_partition_count": len(self.null_only_winners),
        }
        if self.before_match_ids_count is not None:
            payload["before_match_ids"] = self.before_match_ids_count
            payload["after_match_ids"] = self.after_match_ids_count
        return payload


def _norm_str(value: object) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _norm_season(value: object, *, table: str, row_idx: int) -> int:
    if value is None:
        raise RuntimeError(f"{table}: row {row_idx} has NULL season partition value")
    return int(value)


def _norm_league(value: object, *, table: str, row_idx: int) -> str:
    if value is None:
        raise RuntimeError(f"{table}: row {row_idx} has NULL league partition value")
    text = str(value)
    if not text.strip():
        raise RuntimeError(f"{table}: row {row_idx} has blank league partition value")
    return text


def _extract_match_id(url: object) -> Optional[str]:
    text = _norm_str(url)
    if not text:
        return None
    match = _MATCH_ID_RE.search(text)
    return match.group(1) if match else None


def _timestamp_sort_key(value: object) -> tuple[int, float]:
    """Return a total-order key across None, datetime, and ISO strings."""
    if value is None:
        return (0, 0.0)
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return (1, dt.timestamp())
    text = str(value).strip()
    if not text:
        return (0, 0.0)
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return (1, dt.timestamp())


def _batch_rank(
    valid_url_count: int, max_ts: tuple[int, float], batch_key: str
) -> tuple[int, tuple[int, float], str]:
    return (valid_url_count, max_ts, batch_key)


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=".dedup-receipt-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def _partition_filter_expression(partitions: Sequence[tuple[str, int]]):
    from pyiceberg.expressions import And, EqualTo, Or

    terms = [
        And(EqualTo("league", league), EqualTo("season", int(season)))
        for league, season in partitions
    ]
    if not terms:
        raise ValueError("affected partitions must be non-empty")
    # Balanced binary tree avoids RecursionError at >= 500 partitions in PyIceberg.
    while len(terms) > 1:
        next_level = []
        for idx in range(0, len(terms), 2):
            if idx + 1 < len(terms):
                next_level.append(Or(terms[idx], terms[idx + 1]))
            else:
                next_level.append(terms[idx])
        terms = next_level
    return terms[0]


def _build_keep_mask(
    arrow_table: pa.Table,
    *,
    table: str,
    nonnull_winners: Mapping[tuple[str, str], str],
    null_only_winners: Mapping[tuple[str, int], str],
    partitions_with_nonnull: frozenset[tuple[str, int]],
) -> tuple[list[bool], dict[tuple[str, int], int]]:
    leagues = arrow_table["league"].to_pylist()
    seasons = arrow_table["season"].to_pylist()
    comps = arrow_table["source_competition_id"].to_pylist()
    source_seasons = arrow_table["source_season_id"].to_pylist()
    batches = arrow_table["_batch_id"].to_pylist()

    keep_mask: list[bool] = []
    removed_by_partition: dict[tuple[str, int], int] = {}
    for idx in range(arrow_table.num_rows):
        league = _norm_league(leagues[idx], table=table, row_idx=idx)
        season = _norm_season(seasons[idx], table=table, row_idx=idx)
        comp = _norm_str(comps[idx])
        s_season = _norm_str(source_seasons[idx])
        if (comp is None) != (s_season is None):
            raise RuntimeError(
                f"{table}: row {idx} has partial NULL source IDs "
                f"(comp={comp!r}, source_season={s_season!r})"
            )
        batch_key = "" if batches[idx] is None else str(batches[idx])
        part = (league, season)
        if comp is not None and s_season is not None:
            winner = nonnull_winners.get((comp, s_season))
            keep = winner is not None and batch_key == winner
        else:
            if part in partitions_with_nonnull:
                keep = False
            else:
                winner = null_only_winners.get(part)
                keep = winner is not None and batch_key == winner
        keep_mask.append(keep)
        if not keep:
            removed_by_partition[part] = removed_by_partition.get(part, 0) + 1
    return keep_mask, removed_by_partition


def plan_table_dedup(tbl: Any, table: str) -> TableDedupPlan:
    is_schedule = table == "fbref_schedule"
    fields = (
        _PROJECTION_BASE_FIELDS + ("match_url",)
        if is_schedule
        else _PROJECTION_BASE_FIELDS
    )
    snap = tbl.current_snapshot()
    before_snapshot_id = int(snap.snapshot_id) if snap is not None else None
    projected = tbl.scan(selected_fields=fields).to_arrow()
    before_rows = projected.num_rows
    if before_rows == 0:
        return TableDedupPlan(
            table=table,
            before_snapshot_id=before_snapshot_id,
            before_rows=0,
            after_rows=0,
            removed_rows=0,
            affected_partitions=(),
            nonnull_winners={},
            null_only_winners={},
            partitions_with_nonnull=frozenset(),
            before_match_ids_count=0 if is_schedule else None,
            after_match_ids_count=0 if is_schedule else None,
            all_before_match_ids=frozenset(),
            unaffected_match_ids=frozenset(),
        )

    leagues = projected["league"].to_pylist()
    seasons = projected["season"].to_pylist()
    comps = projected["source_competition_id"].to_pylist()
    source_seasons = projected["source_season_id"].to_pylist()
    batches = projected["_batch_id"].to_pylist()
    ingested_ats = projected["_ingested_at"].to_pylist()
    urls = projected["match_url"].to_pylist() if is_schedule else None

    partitions_with_nonnull: set[tuple[str, int]] = set()
    nonnull_stats: dict[
        tuple[str, str], dict[str, list[Any]]
    ] = {}
    null_stats: dict[tuple[str, int], dict[str, list[Any]]] = {}

    for idx in range(before_rows):
        league = _norm_league(leagues[idx], table=table, row_idx=idx)
        season = _norm_season(seasons[idx], table=table, row_idx=idx)
        comp = _norm_str(comps[idx])
        s_season = _norm_str(source_seasons[idx])
        if (comp is None) != (s_season is None):
            raise RuntimeError(
                f"{table}: row {idx} has partial NULL source IDs "
                f"(comp={comp!r}, source_season={s_season!r})"
            )
        batch_key = "" if batches[idx] is None else str(batches[idx])
        ts_key = _timestamp_sort_key(ingested_ats[idx])
        has_url = 1 if (urls is not None and _norm_str(urls[idx]) is not None) else 0
        part = (league, season)

        if comp is not None and s_season is not None:
            partitions_with_nonnull.add(part)
            scope = (comp, s_season)
            entry = nonnull_stats.setdefault(scope, {}).setdefault(
                batch_key, [0, (0, 0.0), set()]
            )
            entry[0] += has_url
            if ts_key > entry[1]:
                entry[1] = ts_key
            entry[2].add(part)
        else:
            entry = null_stats.setdefault(part, {}).setdefault(
                batch_key, [0, (0, 0.0)]
            )
            entry[0] += has_url
            if ts_key > entry[1]:
                entry[1] = ts_key

    nonnull_winners: dict[tuple[str, str], str] = {}
    for scope, batch_map in nonnull_stats.items():
        winner_batch = max(
            batch_map,
            key=lambda bid: _batch_rank(
                batch_map[bid][0] if is_schedule else 0,
                batch_map[bid][1],
                bid,
            ),
        )
        winner_parts = batch_map[winner_batch][2]
        if len(winner_parts) != 1:
            raise RuntimeError(
                f"{table}: winning batch {winner_batch!r} for scope {scope!r} "
                f"spans multiple partitions: {sorted(winner_parts)}"
            )
        nonnull_winners[scope] = winner_batch

    frozen_nonnull_parts = frozenset(partitions_with_nonnull)
    null_only_winners: dict[tuple[str, int], str] = {}
    for part, batch_map in null_stats.items():
        if part in frozen_nonnull_parts:
            continue
        winner_batch = max(
            batch_map,
            key=lambda bid: _batch_rank(
                batch_map[bid][0] if is_schedule else 0,
                batch_map[bid][1],
                bid,
            ),
        )
        null_only_winners[part] = winner_batch

    keep_mask, removed_by_partition = _build_keep_mask(
        projected,
        table=table,
        nonnull_winners=nonnull_winners,
        null_only_winners=null_only_winners,
        partitions_with_nonnull=frozen_nonnull_parts,
    )
    after_rows = sum(keep_mask)
    removed_rows = before_rows - after_rows
    affected_partitions = tuple(sorted(removed_by_partition))
    affected_set = set(affected_partitions)

    # Invariant 1 & 2: zero lost non-NULL scopes and zero lost NULL-only partitions.
    kept_nonnull_scopes: set[tuple[str, str]] = set()
    kept_null_only_parts: set[tuple[str, int]] = set()
    all_before_mids: set[str] = set()
    kept_mids: set[str] = set()
    unaffected_mids: set[str] = set()

    for idx in range(before_rows):
        part = (
            _norm_league(leagues[idx], table=table, row_idx=idx),
            _norm_season(seasons[idx], table=table, row_idx=idx),
        )
        comp = _norm_str(comps[idx])
        s_season = _norm_str(source_seasons[idx])
        mid = _extract_match_id(urls[idx]) if urls is not None else None
        if mid is not None:
            all_before_mids.add(mid)
            if part not in affected_set:
                unaffected_mids.add(mid)
        if keep_mask[idx]:
            if comp is not None and s_season is not None:
                kept_nonnull_scopes.add((comp, s_season))
            else:
                kept_null_only_parts.add(part)
            if mid is not None:
                kept_mids.add(mid)

    missing_scopes = set(nonnull_winners) - kept_nonnull_scopes
    if missing_scopes:
        raise RuntimeError(
            f"{table}: refusing dedup; missing non-NULL scopes after filter: "
            f"{sorted(missing_scopes)[:10]}"
        )
    missing_null_parts = set(null_only_winners) - kept_null_only_parts
    if missing_null_parts:
        raise RuntimeError(
            f"{table}: refusing dedup; missing NULL-only partitions after filter: "
            f"{sorted(missing_null_parts)[:10]}"
        )

    # Invariant 3: zero lost match_ids across fbref_schedule.
    if is_schedule:
        lost_mids = all_before_mids - kept_mids
        if lost_mids:
            raise RuntimeError(
                f"Refusing fbref_schedule dedup: would lose {len(lost_mids)} "
                f"distinct match_id(s): {sorted(lost_mids)[:10]}"
            )

    return TableDedupPlan(
        table=table,
        before_snapshot_id=before_snapshot_id,
        before_rows=before_rows,
        after_rows=after_rows,
        removed_rows=removed_rows,
        affected_partitions=affected_partitions,
        nonnull_winners=nonnull_winners,
        null_only_winners=null_only_winners,
        partitions_with_nonnull=frozen_nonnull_parts,
        before_match_ids_count=len(all_before_mids) if is_schedule else None,
        after_match_ids_count=len(kept_mids) if is_schedule else None,
        all_before_match_ids=frozenset(all_before_mids),
        unaffected_match_ids=frozenset(unaffected_mids),
    )


@contextmanager
def _control_maintenance_lock(control_run_purpose: str) -> Iterator[tuple[str, Any]]:
    from scrapers.fbref.control import ControlStore

    control = ControlStore.from_env()
    run_id = control.create_run(
        "maintenance",
        request_limit=0,
        byte_limit=0,
        metadata={
            "dag_id": "dedup_fbref_bronze_batches",
            "purpose": control_run_purpose,
            "network": False,
        },
    )
    control.start_run(run_id)
    acquired = False
    succeeded = False
    try:
        control.acquire_publication_lock(
            run_id,
            dag_id="dedup_fbref_bronze_batches",
            ttl_seconds=LOCK_TTL_SECONDS,
        )
        acquired = True

        def fence() -> None:
            control.renew_publication_lock(
                run_id, source="fbref", ttl_seconds=LOCK_TTL_SECONDS
            )
            control.assert_publication_lock_owner(run_id, source="fbref")

        yield str(run_id), fence
        succeeded = True
    finally:
        try:
            if acquired:
                try:
                    control.release_publication_lock(run_id)
                except Exception:
                    if succeeded:
                        raise
        finally:
            control.finish_run(run_id, succeeded=succeeded)


def _table_row_count(tbl: Any) -> int:
    return tbl.scan(selected_fields=("league",)).to_arrow().num_rows


def run_dedup(
    writer: Any,
    *,
    tables: Sequence[str] = SOURCE_PARTITION_TABLES,
    apply: bool = False,
    receipt_path: Optional[Path] = None,
    output_json: Optional[Path] = None,
    lock_factory: Any = _control_maintenance_lock,
) -> dict[str, Any]:
    if apply and receipt_path is None:
        raise ValueError("--apply requires --receipt <path>")

    started_at = datetime.now(timezone.utc).isoformat()
    result: dict[str, Any] = {
        "schema_version": 1,
        "operation": "dedup-legacy-batches-2097",
        "mode": "apply" if apply else "dry_run",
        "started_at": started_at,
        "database": DATABASE,
        "control_run_id": None,
        "tables": [],
        "totals": {
            "before_rows": 0,
            "after_rows": 0,
            "removed_rows": 0,
            "changed_tables": 0,
        },
    }

    if not apply:
        for table in tables:
            tbl = writer.load_table(DATABASE, table)
            plan = plan_table_dedup(tbl, table)
            entry = plan.summary_dict()
            entry["changed"] = False
            entry["after_snapshot_id"] = plan.before_snapshot_id
            result["tables"].append(entry)
            result["totals"]["before_rows"] += plan.before_rows
            result["totals"]["after_rows"] += plan.after_rows
            result["totals"]["removed_rows"] += plan.removed_rows
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        if output_json is not None:
            _atomic_write_json(output_json, result)
        return result

    assert receipt_path is not None
    with lock_factory("apply") as (control_run_id, fence):
        result["control_run_id"] = str(control_run_id)
        for table in tables:
            fence()
            tbl = writer.load_table(DATABASE, table)
            plan = plan_table_dedup(tbl, table)
            entry = plan.summary_dict()
            entry["changed"] = False
            entry["after_snapshot_id"] = plan.before_snapshot_id

            if plan.removed_rows > 0 and plan.affected_partitions:
                affected_expr = _partition_filter_expression(plan.affected_partitions)
                affected_arrow = tbl.scan(row_filter=affected_expr).to_arrow()
                keep_mask, _ = _build_keep_mask(
                    affected_arrow,
                    table=table,
                    nonnull_winners=plan.nonnull_winners,
                    null_only_winners=plan.null_only_winners,
                    partitions_with_nonnull=plan.partitions_with_nonnull,
                )
                kept_arrow = affected_arrow.filter(pa.array(keep_mask, type=pa.bool_()))
                actual_removed = affected_arrow.num_rows - kept_arrow.num_rows
                if actual_removed != plan.removed_rows:
                    raise RuntimeError(
                        f"{table}: pinned snapshot row-count mismatch before commit "
                        f"(expected removed={plan.removed_rows}, actual={actual_removed})"
                    )
                if table == "fbref_schedule":
                    kept_affected_mids = {
                        mid
                        for url in kept_arrow["match_url"].to_pylist()
                        if (mid := _extract_match_id(url)) is not None
                    }
                    lost_mids = plan.all_before_match_ids - (
                        plan.unaffected_match_ids | kept_affected_mids
                    )
                    if lost_mids:
                        raise RuntimeError(
                            f"Refusing fbref_schedule dedup commit: would lose "
                            f"{len(lost_mids)} distinct match_id(s): "
                            f"{sorted(lost_mids)[:10]}"
                        )

                fence()
                props = {
                    "dpf.source": "fbref",
                    "dpf.operation": "dedup-legacy-batches-2097",
                    "dpf.batch_id": str(control_run_id),
                }
                # Write-ahead receipt ensures rollback knows before_snapshot_id
                # even if post-commit reload or verification raises.
                entry["changed"] = True
                entry["status"] = "commit_pending"
                result["tables"].append(entry)
                _atomic_write_json(receipt_path, result)
                with tbl.transaction() as tx:
                    tx.delete(affected_expr, snapshot_properties=props)
                    if kept_arrow.num_rows > 0:
                        tx.append(kept_arrow, snapshot_properties=props)

                refreshed = writer.load_table(DATABASE, table)
                snap = refreshed.current_snapshot()
                after_snapshot_id = int(snap.snapshot_id) if snap is not None else None
                entry["after_snapshot_id"] = after_snapshot_id
                entry["status"] = "committed_unverified"
                _atomic_write_json(receipt_path, result)
                post_rows = _table_row_count(refreshed)
                entry["verified_post_rows"] = post_rows
                if post_rows != plan.after_rows:
                    entry["status"] = "verification_failed"
                    _atomic_write_json(receipt_path, result)
                    raise RuntimeError(
                        f"{table}: post-commit row count mismatch "
                        f"(actual={post_rows}, expected={plan.after_rows}; "
                        f"before_snapshot_id={plan.before_snapshot_id})"
                    )
                entry["status"] = "verified"
                result["totals"]["changed_tables"] += 1
            else:
                entry["status"] = "unchanged"
                result["tables"].append(entry)

            result["totals"]["before_rows"] += plan.before_rows
            result["totals"]["after_rows"] += plan.after_rows
            result["totals"]["removed_rows"] += plan.removed_rows
            _atomic_write_json(receipt_path, result)

        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        _atomic_write_json(receipt_path, result)

    if output_json is not None and output_json != receipt_path:
        _atomic_write_json(output_json, result)
    return result


def rollback_from_receipt(
    writer: Any,
    receipt_path: Path,
    *,
    force_discard_post_cleanup_writes: bool = False,
    lock_factory: Any = _control_maintenance_lock,
) -> dict[str, Any]:
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if receipt.get("operation") != "dedup-legacy-batches-2097":
        raise ValueError(f"Unexpected receipt operation: {receipt.get('operation')!r}")
    database = str(receipt.get("database") or DATABASE)
    restored: list[dict[str, Any]] = []

    with lock_factory("rollback") as (control_run_id, fence):
        for entry in receipt.get("tables", []):
            if not entry.get("changed"):
                continue
            table = str(entry["table"])
            before_snap = entry.get("before_snapshot_id")
            after_snap = entry.get("after_snapshot_id")
            before_rows = int(entry["before_rows"])
            if before_snap is None:
                raise RuntimeError(f"{table}: receipt lacks before_snapshot_id")
            fence()
            tbl = writer.load_table(database, table)
            current = tbl.current_snapshot()
            current_snap = int(current.snapshot_id) if current is not None else None
            if current_snap == int(before_snap):
                restored.append(
                    {
                        "table": table,
                        "restored_snapshot_id": current_snap,
                        "verified_rows": _table_row_count(tbl),
                        "already_restored": True,
                    }
                )
                continue
            if not force_discard_post_cleanup_writes:
                if after_snap is None:
                    raise RuntimeError(
                        f"{table}: receipt lacks after_snapshot_id; pass "
                        "--force-discard-post-cleanup-writes to override"
                    )
                if current_snap != int(after_snap):
                    raise RuntimeError(
                        f"{table}: current snapshot {current_snap} differs from "
                        f"receipt after_snapshot_id {after_snap}; pass "
                        "--force-discard-post-cleanup-writes to override"
                    )
            tbl.manage_snapshots().set_current_snapshot(
                snapshot_id=int(before_snap)
            ).commit()
            refreshed = writer.load_table(database, table)
            refreshed_snap = refreshed.current_snapshot()
            refreshed_snap_id = (
                int(refreshed_snap.snapshot_id) if refreshed_snap is not None else None
            )
            post_rows = _table_row_count(refreshed)
            if refreshed_snap_id != int(before_snap) or post_rows != before_rows:
                raise RuntimeError(
                    f"{table}: rollback verification failed "
                    f"(snap={refreshed_snap_id} vs {before_snap}, "
                    f"rows={post_rows} vs {before_rows})"
                )
            restored.append(
                {
                    "table": table,
                    "restored_snapshot_id": refreshed_snap_id,
                    "verified_rows": post_rows,
                }
            )

    return {
        "control_run_id": str(control_run_id),
        "restored_count": len(restored),
        "restored": restored,
    }


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Read-only plan (default)")
    mode.add_argument("--apply", action="store_true", help="Commit dedup under lock")
    mode.add_argument(
        "--rollback-from-receipt",
        type=Path,
        default=None,
        help="Roll back modified tables to receipt before_snapshot_id under lock",
    )
    parser.add_argument("--receipt", type=Path, default=None)
    parser.add_argument("--output-json", type=Path, default=None)
    parser.add_argument(
        "--tables",
        default=",".join(SOURCE_PARTITION_TABLES),
        help="Comma-separated subset of SOURCE_PARTITION_TABLES",
    )
    parser.add_argument(
        "--force-discard-post-cleanup-writes",
        action="store_true",
        help="Allow rollback even if newer snapshots exist after receipt after_snapshot_id",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parse_args(argv)
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

    writer = PyIcebergBronzeWriter(catalog_name="fbref_pyiceberg_writer")
    if args.rollback_from_receipt is not None:
        outcome = rollback_from_receipt(
            writer,
            args.rollback_from_receipt,
            force_discard_post_cleanup_writes=args.force_discard_post_cleanup_writes,
        )
        print(json.dumps(outcome, indent=2, sort_keys=True))
        return 0

    tables = tuple(t.strip() for t in str(args.tables).split(",") if t.strip())
    unknown = sorted(set(tables) - set(SOURCE_PARTITION_TABLES))
    if unknown:
        raise ValueError(f"Unsupported table(s): {unknown}")
    outcome = run_dedup(
        writer,
        tables=tables,
        apply=bool(args.apply),
        receipt_path=args.receipt,
        output_json=args.output_json,
    )
    print(json.dumps(outcome, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
