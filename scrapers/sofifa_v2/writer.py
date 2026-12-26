"""Zero-Trino PyIceberg writer, completeness guards, replay parity, and runner for SoFIFA v2."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import AbstractSet, Any, Callable, Literal, Mapping, Sequence

import pyarrow as pa

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    CompletenessGuardError,
    PyIcebergBronzeWriter,
    WriteResult,
    _canonical_arrow_rows,
    _normalize_key_tuple,
    align_arrow_table_to_schema,
    deduplicate_rows,
    rows_to_aligned_arrow,
)
from scrapers.base.raw_pipeline import (
    FetchedResponse,
    PlanItem,
    RawRecord,
    ReplayEntry,
    TableBatch,
)
from scrapers.base.resource_guards import managed_resource
from scrapers.sofifa_v2.checkpoint import SoFIFACheckpointStore
from scrapers.sofifa_v2.contracts import (
    ALL_TABLE_NAMES,
    BRONZE_DATABASE,
    LEAGUE_TABLE,
    PARSER_VERSION,
    PLAYER_CHANGELOG_TABLE,
    PLAYER_ROLE_TABLE,
    PLAYER_TABLE,
    ROSTER_TABLE,
    SOURCE_NAME,
    SQUAD_TABLE,
    TABLE_CONTRACTS,
    TEAM_TABLE,
    build_write_spec,
)
from scrapers.sofifa_v2.parsers import SoFIFAReplayParser
from scrapers.sofifa_v2.planner import (
    DEFAULT_BASE_URL,
    filter_male_leagues,
    plan_deep_cards,
    plan_leagues,
    plan_player_changelogs,
    plan_players_listing,
    plan_rosters_bootstrap,
    select_target_rosters,
)
from scrapers.sofifa_v2.raw_store import SoFIFARawStore
from scrapers.sofifa_v2.transport import SoFIFATransport

logger = logging.getLogger(__name__)

Cadence = Literal["list", "deep", "full"]
RosterMode = Literal["current", "history", "all"]

_LINEAGE_COL_NAMES = frozenset(
    {
        "_source",
        "_ingested_at",
        "_batch_id",
        "_source_fetched_at",
        "raw_uri",
        "raw_sha256",
        "parser_version",
    }
)
_TABLE_ORDER: dict[str, int] = {name: idx for idx, name in enumerate(ALL_TABLE_NAMES)}
_ENDPOINT_REPLAY_ORDER: dict[str, int] = {
    "rosters": 0,
    "leagues": 1,
    "players_list": 2,
    "teams_list": 3,
    "player_card": 4,
    "team_card": 5,
    "player_changelog": 6,
}
_SOURCE_TIER_ORDER: dict[str, int] = {"list": 0, "card": 1}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def ensure_sofifa_tables(
    writer: PyIcebergBronzeWriter,
    tables: Sequence[str] = ALL_TABLE_NAMES,
) -> None:
    """Create any missing SoFIFA v2 Bronze Iceberg tables directly via PyIceberg."""
    for table_name in tables:
        if table_name not in TABLE_CONTRACTS:
            raise ValueError(f"Unknown SoFIFA v2 table: {table_name!r}")
        contract = TABLE_CONTRACTS[table_name]
        partition_cols = tuple(col for col, _transform in contract.partition_spec)
        writer.ensure_table(
            BRONZE_DATABASE,
            contract.table,
            contract.schema,
            partition_columns=partition_cols,
        )


def _merge_enriched_rows(
    rows: Sequence[Mapping[str, Any]],
    natural_key: tuple[str, ...],
) -> list[dict[str, Any]]:
    """Deduplicate rows by natural_key while keeping card tier ahead of list tier."""
    if not rows:
        return []
    ordered_rows = sorted(
        enumerate(rows),
        key=lambda pair: (_SOURCE_TIER_ORDER.get(str(pair[1].get("source_tier") or ""), 0), pair[0]),
    )
    ordered_keys: list[tuple[Any, ...]] = []
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for _idx, raw in ordered_rows:
        row = dict(raw)
        key = _normalize_key_tuple(row, natural_key)
        if key not in by_key:
            ordered_keys.append(key)
            by_key[key] = row
            continue
        prev = by_key[key]
        merged = dict(row)
        for col, prev_val in prev.items():
            if col in _LINEAGE_COL_NAMES:
                continue
            if merged.get(col) is None and prev_val is not None:
                merged[col] = prev_val
        by_key[key] = merged
    return [by_key[key] for key in ordered_keys]


def consolidate_table_batches(
    batches: Sequence[TableBatch],
    *,
    batch_id: str | None = None,
    target_roster_id: str | None = None,
    replace_target_roster_tables: AbstractSet[str] = frozenset(),
    upsert_only_tables: AbstractSet[str] = frozenset(),
    min_replace_ratio: float = 0.9,
) -> tuple[TableBatch, ...]:
    """Consolidate per-item TableBatches into deduplicated per-(table, roster_id) batches.

    Mixed historical roster_ids emitted from player links are always routed to
    ``upsert_scope`` so they can never overwrite or fail completeness against an
    entire historical partition.
    """
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for batch in batches:
        table_name = batch.spec.table
        if table_name not in TABLE_CONTRACTS:
            raise ValueError(f"Unknown SoFIFA v2 table in batch: {table_name!r}")
        for raw_row in batch.rows:
            rid = str(raw_row.get("roster_id") or batch.spec.scope_filter.get("roster_id") or "").strip()
            if not rid:
                raise ValueError(f"Row for {table_name} is missing roster_id")
            grouped.setdefault((table_name, rid), []).append(dict(raw_row))

    target_str = str(target_roster_id).strip() if target_roster_id is not None else None
    sorted_keys = sorted(grouped.keys(), key=lambda pair: (_TABLE_ORDER[pair[0]], pair[1]))

    consolidated: list[TableBatch] = []
    for table_name, rid in sorted_keys:
        contract = TABLE_CONTRACTS[table_name]
        rows = grouped[(table_name, rid)]
        if table_name in {PLAYER_TABLE, TEAM_TABLE, PLAYER_ROLE_TABLE}:
            deduped = _merge_enriched_rows(rows, contract.natural_key)
        else:
            deduped = deduplicate_rows(rows, contract.natural_key, policy="keep_last")
        if not deduped:
            continue

        if table_name in upsert_only_tables:
            mode: Literal["append", "replace_scope", "upsert_scope"] = "upsert_scope"
        elif target_str is not None and rid == target_str and table_name in replace_target_roster_tables:
            mode = "replace_scope"
        elif target_str is not None and rid != target_str:
            mode = "upsert_scope"
        elif contract.write_mode == "replace_scope":
            mode = "replace_scope"
        else:
            mode = "upsert_scope"

        consolidated.append(
            TableBatch(
                spec=build_write_spec(
                    table_name,
                    roster_id=rid,
                    batch_id=batch_id,
                    mode=mode,
                    min_replace_ratio=min_replace_ratio,
                ),
                rows=tuple(deduped),
            )
        )
    return tuple(consolidated)


def verify_scope_completeness(
    writer: PyIcebergBronzeWriter,
    table_name: str,
    *,
    roster_id: str,
    incoming_rows: int,
    min_replace_ratio: float = 0.9,
    allow_empty: bool = False,
) -> int:
    """Verify incoming row count for one roster_id partition against existing Bronze rows."""
    if table_name not in TABLE_CONTRACTS:
        raise ValueError(f"Unknown SoFIFA v2 table: {table_name!r}")
    roster_str = str(roster_id).strip()
    if not roster_str:
        raise ValueError("roster_id must not be empty")
    contract = TABLE_CONTRACTS[table_name]
    existing_count = writer.scan_keys(
        BRONZE_DATABASE,
        table_name,
        contract.natural_key,
        scope_filter={"roster_id": roster_str},
    ).num_rows
    if incoming_rows == 0:
        if not allow_empty:
            raise CompletenessGuardError(
                f"{contract.fqn}: empty replacement refused for roster_id={roster_str!r}"
            )
        return existing_count
    if existing_count > 0 and incoming_rows < min_replace_ratio * existing_count:
        raise CompletenessGuardError(
            f"{contract.fqn}: replacement has {incoming_rows} rows < "
            f"{min_replace_ratio:.0%} of existing {existing_count} rows "
            f"for roster_id={roster_str!r}"
        )
    return existing_count


def commit_sofifa_batches(
    batches: Sequence[TableBatch],
    writer: PyIcebergBronzeWriter,
    *,
    batch_id: str | None = None,
    ensure_tables: bool = True,
    target_roster_id: str | None = None,
    replace_target_roster_tables: AbstractSet[str] = frozenset(),
    upsert_only_tables: AbstractSet[str] = frozenset(),
    enforce_empty_guard_tables: AbstractSet[str] = frozenset(),
    min_replace_ratio: float = 0.9,
) -> tuple[WriteResult, ...]:
    """Consolidate and commit SoFIFA v2 batches via PyIcebergBronzeWriter (0 Trino)."""
    effective_batch_id = batch_id or f"sofifa-v2-{uuid.uuid4().hex[:16]}"
    if ensure_tables:
        ensure_sofifa_tables(writer)

    consolidated = consolidate_table_batches(
        batches,
        batch_id=effective_batch_id,
        target_roster_id=target_roster_id,
        replace_target_roster_tables=replace_target_roster_tables,
        upsert_only_tables=upsert_only_tables,
        min_replace_ratio=min_replace_ratio,
    )

    if enforce_empty_guard_tables and target_roster_id is not None:
        target_str = str(target_roster_id).strip()
        present_tables = {
            batch.spec.table
            for batch in consolidated
            if (
                batch.spec.table == ROSTER_TABLE
                or str(batch.spec.scope_filter.get("roster_id") or "") == target_str
            )
            and batch.rows
        }
        missing = sorted(t for t in enforce_empty_guard_tables if t not in present_tables)
        if missing:
            raise CompletenessGuardError(
                f"Mandatory SoFIFA v2 tables empty for roster_id={target_str!r}: {missing}"
            )

    results: list[WriteResult] = []
    upsert_groups: dict[str, list[TableBatch]] = {}
    replace_batches: list[TableBatch] = []

    for batch in consolidated:
        if batch.spec.mode == "replace_scope":
            replace_batches.append(batch)
        else:
            upsert_groups.setdefault(batch.spec.table, []).append(batch)

    for batch in replace_batches:
        results.append(writer.commit_batch(batch.rows, batch.spec))

    for table_name in sorted(upsert_groups, key=lambda name: _TABLE_ORDER[name]):
        group = upsert_groups[table_name]
        if len(group) == 1:
            only = group[0]
            results.append(writer.commit_batch(only.rows, only.spec))
        else:
            contract = TABLE_CONTRACTS[table_name]
            scopes = [(dict(batch.spec.scope_filter), batch.rows) for batch in group]
            results.append(
                writer.commit_upsert_scopes(
                    scopes,
                    database=BRONZE_DATABASE,
                    table=table_name,
                    natural_key=contract.natural_key,
                    source=SOURCE_NAME,
                    batch_id=effective_batch_id,
                )
            )

    return tuple(results)


def _replay_entries_to_batches(
    entries: Sequence[ReplayEntry],
    raw_store: SoFIFARawStore,
    parser: SoFIFAReplayParser,
    *,
    batch_id: str | None = None,
) -> tuple[TableBatch, ...]:
    ordered_entries = sorted(
        entries,
        key=lambda e: (_ENDPOINT_REPLAY_ORDER.get(e.item.endpoint, 99), e.item.item_id),
    )
    all_batches: list[TableBatch] = []
    for entry in ordered_entries:
        records = tuple(raw_store.load(cid) for cid in entry.capture_ids)
        all_batches.extend(parser.parse(entry.item, records))
    return consolidate_table_batches(all_batches, batch_id=batch_id)


def verify_bronze_replay_parity(
    *,
    raw_store: SoFIFARawStore,
    writer: PyIcebergBronzeWriter,
    entries: Sequence[ReplayEntry] | None = None,
    roster_id: str | None = None,
    include_bootstrap: bool = True,
    batch_id: str = "sofifa-v2-parity",
    full_partition_scopes: AbstractSet[tuple[str, str]] | None = None,
    subset_only: bool = False,
    ignore_columns: Sequence[str] = DEFAULT_COMPARE_IGNORE_COLUMNS,
) -> dict[str, dict[str, int]]:
    """Verify 100% count, natural-key, and canonical row parity between raw store and Bronze.

    When ``subset_only=True`` (or when ``full_partition_scopes`` is supplied and a
    ``(table_name, roster_id)`` pair is not listed as a full replacement), asserts
    that every replayed natural key is present in Bronze with zero duplicates and
    an identical canonical payload — without failing on sibling rows added by other
    leagues or earlier cadences.
    """
    replay_entries = (
        tuple(entries)
        if entries is not None
        else raw_store.list_replay_entries(
            roster_id=roster_id,
            include_bootstrap=include_bootstrap,
        )
    )
    if not replay_entries:
        raise ValueError("No raw replay entries found for parity check")

    parser = SoFIFAReplayParser(batch_id=batch_id)
    expected_batches = _replay_entries_to_batches(
        replay_entries,
        raw_store,
        parser,
        batch_id=batch_id,
    )
    if not expected_batches:
        raise ValueError("Replay produced 0 batches for parity check")

    summary: dict[str, dict[str, int]] = {}
    for batch in expected_batches:
        table_name = batch.spec.table
        rid = str(batch.spec.scope_filter["roster_id"])
        contract = TABLE_CONTRACTS[table_name]
        fqn = contract.fqn
        enforce_full = (not subset_only) and (
            full_partition_scopes is None or (table_name, rid) in full_partition_scopes
        )

        expected_arrow = rows_to_aligned_arrow(batch.rows, contract.schema)
        bronze_raw = writer.scan_table(
            BRONZE_DATABASE,
            table_name,
            row_filter={"roster_id": rid},
        )
        bronze_arrow = align_arrow_table_to_schema(bronze_raw, contract.schema)

        bronze_rows = bronze_arrow.to_pylist()
        bronze_key_list = [_normalize_key_tuple(row, contract.natural_key) for row in bronze_rows]
        bronze_keys = set(bronze_key_list)
        expected_keys = {_normalize_key_tuple(row, contract.natural_key) for row in batch.rows}
        if len(bronze_keys) != bronze_arrow.num_rows:
            raise ValueError(
                f"Duplicate natural keys detected in {fqn} roster_id={rid!r}: "
                f"rows={bronze_arrow.num_rows}, unique_keys={len(bronze_keys)}"
            )

        if enforce_full:
            if bronze_arrow.num_rows != expected_arrow.num_rows:
                raise ValueError(
                    f"Replay parity row count mismatch for {fqn} roster_id={rid!r}: "
                    f"bronze={bronze_arrow.num_rows}, replay={expected_arrow.num_rows}"
                )
            if bronze_keys != expected_keys:
                raise ValueError(
                    f"Replay parity natural key mismatch for {fqn} roster_id={rid!r}: "
                    f"missing={len(expected_keys - bronze_keys)}, "
                    f"extra={len(bronze_keys - expected_keys)}"
                )
            bronze_canon = _canonical_arrow_rows(bronze_arrow, ignore_columns=ignore_columns)
            expected_canon = _canonical_arrow_rows(expected_arrow, ignore_columns=ignore_columns)
            if bronze_canon != expected_canon:
                raise ValueError(
                    f"Replay parity payload mismatch for {fqn} roster_id={rid!r}"
                )
            matched_count = bronze_arrow.num_rows
        else:
            missing_keys = expected_keys - bronze_keys
            if missing_keys:
                raise ValueError(
                    f"Replay parity missing keys in {fqn} roster_id={rid!r}: "
                    f"missing={len(missing_keys)}"
                )
            match_indices = [idx for idx, k in enumerate(bronze_key_list) if k in expected_keys]
            bronze_subset = bronze_arrow.take(pa.array(match_indices, type=pa.int64()))
            bronze_canon = _canonical_arrow_rows(bronze_subset, ignore_columns=ignore_columns)
            expected_canon = _canonical_arrow_rows(expected_arrow, ignore_columns=ignore_columns)
            if bronze_canon != expected_canon:
                raise ValueError(
                    f"Replay parity payload mismatch for {fqn} roster_id={rid!r}"
                )
            matched_count = len(match_indices)

        bucket = summary.setdefault(fqn, {"count": 0, "natural_keys": 0, "rosters": 0})
        bucket["count"] += matched_count
        bucket["natural_keys"] += len(expected_keys)
        bucket["rosters"] += 1

    return summary


@dataclass
class SoFIFARunReceipt:
    """Structured execution receipt emitted by collect / replay / verify-parity runs."""

    action: str
    status: str
    run_id: str
    parser_version: str = PARSER_VERSION
    cadence: str = "list"
    roster_mode: str = "current"
    target_rosters: list[str] = field(default_factory=list)
    planned: int = 0
    fetched: int = 0
    raw_saved: int = 0
    parsed: int = 0
    empty_changelogs: int = 0
    failed: int = 0
    tables_rows: dict[str, int] = field(default_factory=dict)
    committed_snapshots: int = 0
    skipped_idempotent_commits: int = 0
    verify_parity_requested: bool = True
    replay_parity_verified: bool = False
    replay_parity: dict[str, dict[str, int]] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    entries: list[dict[str, Any]] = field(default_factory=list)
    finished_at: str = field(default_factory=_utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "status": self.status,
            "run_id": self.run_id,
            "parser_version": self.parser_version,
            "cadence": self.cadence,
            "roster_mode": self.roster_mode,
            "target_rosters": list(self.target_rosters),
            "planned": self.planned,
            "fetched": self.fetched,
            "raw_saved": self.raw_saved,
            "parsed": self.parsed,
            "empty_changelogs": self.empty_changelogs,
            "failed": self.failed,
            "tables_rows": dict(sorted(self.tables_rows.items())),
            "committed_snapshots": self.committed_snapshots,
            "skipped_idempotent_commits": self.skipped_idempotent_commits,
            "verify_parity_requested": self.verify_parity_requested,
            "replay_parity_verified": self.replay_parity_verified,
            "replay_parity": dict(sorted(self.replay_parity.items())),
            "errors": list(self.errors),
            "entries": list(self.entries),
            "finished_at": self.finished_at,
        }


def _record_write_results(receipt: SoFIFARunReceipt, write_results: Sequence[WriteResult]) -> None:
    for res in write_results:
        short_table = res.table_fqn.rsplit(".", 1)[-1]
        receipt.tables_rows[short_table] = receipt.tables_rows.get(short_table, 0) + res.rows_deduped
        if res.skipped_idempotent:
            receipt.skipped_idempotent_commits += 1
        else:
            receipt.committed_snapshots += 1


def _serialize_entry(entry: ReplayEntry) -> dict[str, Any]:
    return {
        "item": {
            "item_id": entry.item.item_id,
            "endpoint": entry.item.endpoint,
            "url": entry.item.url,
            "scope": dict(entry.item.scope),
            "metadata": dict(entry.item.metadata),
        },
        "capture_ids": list(entry.capture_ids),
    }


def load_replay_entries_from_receipt(receipt_data: Mapping[str, Any]) -> tuple[ReplayEntry, ...]:
    """Reconstruct ReplayEntry objects from a persisted SoFIFARunReceipt JSON dict."""
    entries: list[ReplayEntry] = []
    for raw in receipt_data.get("entries") or ():
        doc = raw["item"]
        item = PlanItem(
            item_id=str(doc["item_id"]),
            endpoint=str(doc["endpoint"]),
            url=str(doc["url"]),
            scope=dict(doc.get("scope") or {}),
            metadata=dict(doc.get("metadata") or {}),
        )
        entries.append(ReplayEntry(item=item, capture_ids=tuple(str(cid) for cid in raw["capture_ids"])))
    return tuple(entries)


def _fetch_save_and_parse(
    item: PlanItem,
    *,
    transport: SoFIFATransport,
    raw_store: SoFIFARawStore,
    parser: SoFIFAReplayParser,
    checkpoint_store: SoFIFACheckpointStore | None,
    receipt: SoFIFARunReceipt,
    executed_entries: dict[str, ReplayEntry],
    reuse_existing_checkpoint: bool = True,
) -> tuple[TableBatch, ...]:
    """Execute one PlanItem: resume from raw/checkpoint if completed, else fetch -> raw -> parse."""
    receipt.planned += 1

    if reuse_existing_checkpoint and checkpoint_store is not None and checkpoint_store.is_completed(item.item_id):
        cids = checkpoint_store.record.completed[item.item_id]
        try:
            records = tuple(raw_store.load(cid) for cid in cids)
            batches = tuple(parser.parse(item, records))
            receipt.parsed += 1
            if item.endpoint == "player_changelog" and not batches:
                receipt.empty_changelogs += 1
            executed_entries[item.item_id] = ReplayEntry(item=item, capture_ids=cids)
            return batches
        except Exception as exc:
            logger.warning("Checkpoint raw reload failed for %s (%s); refetching", item.item_id, exc)

    try:
        responses = tuple(transport.fetch(item))
        if not responses:
            raise ValueError(f"Transport returned no responses for {item.item_id}")
    except Exception as exc:
        msg = f"{item.item_id}: fetch failed: {type(exc).__name__}: {exc}"
        logger.exception("%s", msg)
        receipt.failed += 1
        receipt.errors.append(msg)
        if checkpoint_store is not None:
            checkpoint_store.mark_failed(item.item_id, msg)
        return ()
    receipt.fetched += len(responses)

    saved_records: list[RawRecord] = []
    try:
        for attempt_idx, resp in enumerate(responses):
            saved_records.append(raw_store.save(item, resp, attempt=attempt_idx))
    except Exception as exc:
        msg = f"{item.item_id}: raw save failed: {type(exc).__name__}: {exc}"
        logger.exception("%s", msg)
        receipt.failed += 1
        receipt.errors.append(msg)
        if checkpoint_store is not None:
            checkpoint_store.mark_failed(item.item_id, msg)
        return ()
    receipt.raw_saved += len(saved_records)
    capture_ids = tuple(rec.capture_id for rec in saved_records)

    try:
        batches = tuple(parser.parse(item, tuple(saved_records)))
    except Exception as exc:
        msg = f"{item.item_id}: parse failed after raw save: {type(exc).__name__}: {exc}"
        logger.exception("%s", msg)
        receipt.failed += 1
        receipt.errors.append(msg)
        if checkpoint_store is not None:
            checkpoint_store.mark_failed(item.item_id, msg)
        return ()

    receipt.parsed += 1
    if item.endpoint == "player_changelog" and not batches:
        receipt.empty_changelogs += 1
    executed_entries[item.item_id] = ReplayEntry(item=item, capture_ids=capture_ids)
    if checkpoint_store is not None:
        checkpoint_store.mark_completed(item, capture_ids)
    return batches


def _build_incremental_transport(
    *,
    raw_store: SoFIFARawStore,
    transport: SoFIFATransport | None,
    http_get: Callable[[str, float], tuple[int, bytes, Mapping[str, str]]] | None,
    min_interval_s: float,
    jitter_s: float,
    timeout_s: float,
    max_pages: int,
    page_step: int,
) -> tuple[SoFIFATransport, bool, tuple[Any, Any] | None]:
    if transport is not None:
        saved_state = (transport._on_page, transport._resume_raw_store)
        if transport._on_page is None:
            transport._on_page = lambda item, resp, idx: raw_store.save(item, resp, attempt=idx)
        if transport._resume_raw_store is None:
            transport._resume_raw_store = raw_store
        return transport, False, saved_state
    created = SoFIFATransport(
        http_get=http_get,
        timeout_s=timeout_s,
        min_interval_s=min_interval_s,
        jitter_s=jitter_s,
        max_pages=max_pages,
        page_step=page_step,
        on_page=lambda item, resp, idx: raw_store.save(item, resp, attempt=idx),
        resume_raw_store=raw_store,
    )
    return created, True, None


def _rows_for_table(batches: Sequence[TableBatch], table_name: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for batch in batches:
        if batch.spec.table == table_name:
            rows.extend(dict(r) for r in batch.rows)
    return rows


def run_sofifa_collect(
    *,
    raw_store: SoFIFARawStore,
    writer: PyIcebergBronzeWriter,
    checkpoint_root: str | Path,
    run_id: str,
    transport: SoFIFATransport | None = None,
    http_get: Callable[[str, float], tuple[int, bytes, Mapping[str, str]]] | None = None,
    base_url: str = DEFAULT_BASE_URL,
    cadence: Cadence = "list",
    roster_mode: RosterMode = "current",
    roster_id: str | None = None,
    editions: Sequence[str] | None = None,
    league_ids: Sequence[int] | None = None,
    include_changelogs: bool = True,
    include_player_cards: bool = False,
    min_interval_s: float = 6.0,
    jitter_s: float = 2.0,
    timeout_s: float = 30.0,
    max_pages: int = 400,
    page_step: int = 75,
    flush_every: int = 50,
    chunk_size: int = 100,
    min_replace_ratio: float = 0.9,
    verify_parity: bool = True,
    report_path: str | Path | None = None,
) -> SoFIFARunReceipt:
    """Run raw-first zero-Trino collection for SoFIFA v2 with completeness guard & parity."""
    if cadence not in {"list", "deep", "full"}:
        raise ValueError(f"Unsupported cadence: {cadence!r}")
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")

    batch_id = f"sofifa-v2-{run_id}"
    parser = SoFIFAReplayParser(batch_id=batch_id)
    receipt = SoFIFARunReceipt(
        action="collect",
        status="running",
        run_id=run_id,
        cadence=cadence,
        roster_mode=roster_mode,
        verify_parity_requested=verify_parity,
    )
    executed_entries: dict[str, ReplayEntry] = {}

    ensure_sofifa_tables(writer)

    active_transport, owns_transport, saved_transport_hooks = _build_incremental_transport(
        raw_store=raw_store,
        transport=transport,
        http_get=http_get,
        min_interval_s=min_interval_s,
        jitter_s=jitter_s,
        timeout_s=timeout_s,
        max_pages=max_pages,
        page_step=page_step,
    )
    full_replaced_scopes: set[tuple[str, str]] = set()

    try:
        ctx = managed_resource(active_transport) if owns_transport else managed_resource(object())
        with ctx:
            # Stage 1: bootstrap rosters (homepage).
            boot_cp = SoFIFACheckpointStore(
                checkpoint_root,
                run_id=run_id,
                roster_id="bootstrap",
                flush_every=flush_every,
            )
            boot_batches: list[TableBatch] = []
            try:
                for item in plan_rosters_bootstrap(base_url=base_url):
                    boot_batches.extend(
                        _fetch_save_and_parse(
                            item,
                            transport=active_transport,
                            raw_store=raw_store,
                            parser=parser,
                            checkpoint_store=boot_cp,
                            receipt=receipt,
                            executed_entries=executed_entries,
                        )
                    )
            finally:
                boot_cp.flush()

            roster_rows = _rows_for_table(boot_batches, ROSTER_TABLE)
            if not roster_rows:
                raise CompletenessGuardError("No rosters parsed from homepage bootstrap")

            # Commit exact pure parser output for sofifa_roster (no mutation -> 100% replay parity).
            _record_write_results(
                receipt,
                commit_sofifa_batches(
                    boot_batches,
                    writer,
                    batch_id=batch_id,
                    ensure_tables=False,
                    min_replace_ratio=min_replace_ratio,
                ),
            )

            if roster_id:
                target_rid_str = str(roster_id).strip()
                target_roster_rows = [r for r in roster_rows if str(r["roster_id"]) == target_rid_str]
                if not target_roster_rows:
                    raise ValueError(f"Requested roster_id={target_rid_str!r} not found in bootstrap rosters")
            else:
                target_roster_rows = list(
                    select_target_rosters(roster_rows, mode=roster_mode, editions=editions)
                )
            if not target_roster_rows:
                raise ValueError("No target rosters selected")
            receipt.target_rosters = [str(r["roster_id"]) for r in target_roster_rows]

            league_filter = {int(lid) for lid in league_ids} if league_ids is not None else None
            is_full_league_scope = league_filter is None

            # Stage 2: per-roster collection.
            for target_roster in target_roster_rows:
                target_rid = str(target_roster["roster_id"])
                roster_cp = SoFIFACheckpointStore(
                    checkpoint_root,
                    run_id=run_id,
                    roster_id=target_rid,
                    flush_every=flush_every,
                )
                try:
                    failed_before_roster = receipt.failed

                    # 2a. League directory (always full male list for sofifa_league replace_scope).
                    league_batches: list[TableBatch] = []
                    for item in plan_leagues(target_rid, base_url=base_url):
                        league_batches.extend(
                            _fetch_save_and_parse(
                                item,
                                transport=active_transport,
                                raw_store=raw_store,
                                parser=parser,
                                checkpoint_store=roster_cp,
                                receipt=receipt,
                                executed_entries=executed_entries,
                            )
                        )
                    all_male_leagues = filter_male_leagues(_rows_for_table(league_batches, LEAGUE_TABLE))
                    if league_filter is not None:
                        selected_leagues = tuple(
                            lg for lg in all_male_leagues if int(lg["league_id"]) in league_filter
                        )
                        if not selected_leagues:
                            raise ValueError(
                                f"No male leagues matched requested league_ids={sorted(league_filter)}"
                            )
                    else:
                        selected_leagues = all_male_leagues

                    if receipt.failed == failed_before_roster:
                        full_replaced_scopes.add((LEAGUE_TABLE, target_rid))
                        _record_write_results(
                            receipt,
                            commit_sofifa_batches(
                                league_batches,
                                writer,
                                batch_id=batch_id,
                                ensure_tables=False,
                                target_roster_id=target_rid,
                                enforce_empty_guard_tables={LEAGUE_TABLE},
                                min_replace_ratio=min_replace_ratio,
                            ),
                        )

                    player_batches: list[TableBatch] = []
                    team_batches: list[TableBatch] = []
                    discovered_players: list[dict[str, Any]] = []
                    discovered_team_ids: set[int] = set()
                    list_failed = False

                    # 2b. Fast listing cadence (players_list + optional changeLog).
                    if cadence in {"list", "full"}:
                        failed_before_list = receipt.failed
                        for item in plan_players_listing(
                            target_rid,
                            male_leagues=selected_leagues,
                            base_url=base_url,
                        ):
                            player_batches.extend(
                                _fetch_save_and_parse(
                                    item,
                                    transport=active_transport,
                                    raw_store=raw_store,
                                    parser=parser,
                                    checkpoint_store=roster_cp,
                                    receipt=receipt,
                                    executed_entries=executed_entries,
                                )
                            )
                        list_failed = receipt.failed > failed_before_list

                        # Commit list-tier players/roles immediately when not consolidating with player_cards.
                        if not (cadence == "full" and include_player_cards):
                            replace_tables = (
                                {PLAYER_TABLE, PLAYER_ROLE_TABLE}
                                if (is_full_league_scope and not list_failed)
                                else frozenset()
                            )
                            if replace_tables:
                                full_replaced_scopes.add((PLAYER_TABLE, target_rid))
                                full_replaced_scopes.add((PLAYER_ROLE_TABLE, target_rid))
                            _record_write_results(
                                receipt,
                                commit_sofifa_batches(
                                    player_batches,
                                    writer,
                                    batch_id=batch_id,
                                    ensure_tables=False,
                                    target_roster_id=target_rid,
                                    replace_target_roster_tables=replace_tables,
                                    enforce_empty_guard_tables={PLAYER_TABLE} if not list_failed else frozenset(),
                                    min_replace_ratio=min_replace_ratio,
                                ),
                            )

                        discovered_players = [
                            row
                            for row in _rows_for_table(player_batches, PLAYER_TABLE)
                            if str(row.get("roster_id")) == target_rid
                        ]

                        if include_changelogs and discovered_players:
                            changelog_plan = plan_player_changelogs(
                                target_rid,
                                discovered_players,
                                base_url=base_url,
                            )
                            changelog_batches: list[TableBatch] = []
                            for start in range(0, len(changelog_plan), chunk_size):
                                chunk = changelog_plan[start : start + chunk_size]
                                for item in chunk:
                                    changelog_batches.extend(
                                        _fetch_save_and_parse(
                                            item,
                                            transport=active_transport,
                                            raw_store=raw_store,
                                            parser=parser,
                                            checkpoint_store=roster_cp,
                                            receipt=receipt,
                                            executed_entries=executed_entries,
                                        )
                                    )
                                if changelog_batches:
                                    _record_write_results(
                                        receipt,
                                        commit_sofifa_batches(
                                            changelog_batches,
                                            writer,
                                            batch_id=batch_id,
                                            ensure_tables=False,
                                            target_roster_id=target_rid,
                                            upsert_only_tables={PLAYER_CHANGELOG_TABLE},
                                            min_replace_ratio=min_replace_ratio,
                                        ),
                                    )
                                    changelog_batches.clear()

                    # 2c. Deep cadence (teams_list + team_card + optional player_card).
                    if cadence in {"deep", "full"}:
                        failed_before_deep = receipt.failed
                        teams_list_plan = plan_deep_cards(
                            target_rid,
                            male_leagues=selected_leagues,
                            base_url=base_url,
                        )
                        for item in teams_list_plan:
                            team_batches.extend(
                                _fetch_save_and_parse(
                                    item,
                                    transport=active_transport,
                                    raw_store=raw_store,
                                    parser=parser,
                                    checkpoint_store=roster_cp,
                                    receipt=receipt,
                                    executed_entries=executed_entries,
                                )
                            )
                        for row in _rows_for_table(team_batches, TEAM_TABLE):
                            if str(row.get("roster_id")) == target_rid and row.get("team_id") is not None:
                                discovered_team_ids.add(int(row["team_id"]))

                        if discovered_team_ids:
                            team_card_plan = plan_deep_cards(
                                target_rid,
                                team_ids=sorted(discovered_team_ids),
                                base_url=base_url,
                            )
                            for item in team_card_plan:
                                team_batches.extend(
                                    _fetch_save_and_parse(
                                        item,
                                        transport=active_transport,
                                        raw_store=raw_store,
                                        parser=parser,
                                        checkpoint_store=roster_cp,
                                        receipt=receipt,
                                        executed_entries=executed_entries,
                                    )
                                )

                        deep_failed = receipt.failed > failed_before_deep
                        replace_team_tables = (
                            {TEAM_TABLE, SQUAD_TABLE}
                            if (is_full_league_scope and not deep_failed and discovered_team_ids)
                            else frozenset()
                        )
                        if replace_team_tables:
                            full_replaced_scopes.add((TEAM_TABLE, target_rid))
                            full_replaced_scopes.add((SQUAD_TABLE, target_rid))
                        _record_write_results(
                            receipt,
                            commit_sofifa_batches(
                                team_batches,
                                writer,
                                batch_id=batch_id,
                                ensure_tables=False,
                                target_roster_id=target_rid,
                                replace_target_roster_tables=replace_team_tables,
                                enforce_empty_guard_tables={TEAM_TABLE} if not deep_failed else frozenset(),
                                min_replace_ratio=min_replace_ratio,
                            ),
                        )

                        if include_player_cards:
                            card_player_ids: set[int] = {
                                int(r["player_id"])
                                for r in discovered_players
                                if r.get("player_id") is not None
                            }
                            if not card_player_ids:
                                for srow in _rows_for_table(team_batches, SQUAD_TABLE):
                                    if str(srow.get("roster_id")) == target_rid and srow.get("player_id") is not None:
                                        card_player_ids.add(int(srow["player_id"]))
                            failed_before_cards = receipt.failed
                            if card_player_ids:
                                pcard_plan = plan_deep_cards(
                                    target_rid,
                                    player_ids=sorted(card_player_ids),
                                    base_url=base_url,
                                )
                                for item in pcard_plan:
                                    player_batches.extend(
                                        _fetch_save_and_parse(
                                            item,
                                            transport=active_transport,
                                            raw_store=raw_store,
                                            parser=parser,
                                            checkpoint_store=roster_cp,
                                            receipt=receipt,
                                            executed_entries=executed_entries,
                                        )
                                    )
                            cards_failed = receipt.failed > failed_before_cards
                            if cadence == "full" and is_full_league_scope and not list_failed and not cards_failed:
                                full_replaced_scopes.add((PLAYER_TABLE, target_rid))
                                full_replaced_scopes.add((PLAYER_ROLE_TABLE, target_rid))
                                _record_write_results(
                                    receipt,
                                    commit_sofifa_batches(
                                        player_batches,
                                        writer,
                                        batch_id=batch_id,
                                        ensure_tables=False,
                                        target_roster_id=target_rid,
                                        replace_target_roster_tables={PLAYER_TABLE, PLAYER_ROLE_TABLE},
                                        enforce_empty_guard_tables={PLAYER_TABLE},
                                        min_replace_ratio=min_replace_ratio,
                                    ),
                                )
                            elif player_batches:
                                _record_write_results(
                                    receipt,
                                    commit_sofifa_batches(
                                        player_batches,
                                        writer,
                                        batch_id=batch_id,
                                        ensure_tables=False,
                                        target_roster_id=target_rid,
                                        upsert_only_tables={PLAYER_TABLE, PLAYER_ROLE_TABLE},
                                        min_replace_ratio=min_replace_ratio,
                                    ),
                                )
                        elif cadence == "full" and player_batches:
                            # Already committed in step 2b.
                            pass
                finally:
                    roster_cp.flush()

        ordered_entries = tuple(
            sorted(
                executed_entries.values(),
                key=lambda e: (_ENDPOINT_REPLAY_ORDER.get(e.item.endpoint, 99), e.item.item_id),
            )
        )
        receipt.entries = [_serialize_entry(entry) for entry in ordered_entries]

        if receipt.failed == 0 and verify_parity:
            parity = verify_bronze_replay_parity(
                raw_store=raw_store,
                writer=writer,
                entries=ordered_entries,
                batch_id=batch_id,
                full_partition_scopes=frozenset(full_replaced_scopes),
            )
            receipt.replay_parity = parity
            receipt.replay_parity_verified = True

        receipt.status = "success" if receipt.failed == 0 else "failed"
    except Exception as exc:
        msg = f"collect aborted: {type(exc).__name__}: {exc}"
        logger.exception("%s", msg)
        receipt.failed += 1
        receipt.errors.append(msg)
        receipt.status = "failed"
        ordered_entries = tuple(
            sorted(
                executed_entries.values(),
                key=lambda e: (_ENDPOINT_REPLAY_ORDER.get(e.item.endpoint, 99), e.item.item_id),
            )
        )
        receipt.entries = [_serialize_entry(entry) for entry in ordered_entries]
    finally:
        if saved_transport_hooks is not None and transport is not None:
            transport._on_page, transport._resume_raw_store = saved_transport_hooks

    receipt.finished_at = _utc_now_iso()
    if report_path is not None:
        atomic_write_json(report_path, receipt.to_dict())
    return receipt


def run_sofifa_replay(
    *,
    raw_store: SoFIFARawStore,
    writer: PyIcebergBronzeWriter,
    run_id: str,
    cadence: Cadence = "list",
    entries: Sequence[ReplayEntry] | None = None,
    roster_id: str | None = None,
    replace_roster_scope: bool = False,
    min_replace_ratio: float = 0.9,
    verify_parity: bool = True,
    report_path: str | Path | None = None,
) -> SoFIFARunReceipt:
    """Rebuild SoFIFA v2 Bronze purely from stored raw captures (zero network, zero Trino)."""
    batch_id = f"sofifa-v2-replay-{run_id}"
    parser = SoFIFAReplayParser(batch_id=batch_id)
    receipt = SoFIFARunReceipt(
        action="replay",
        status="running",
        run_id=run_id,
        cadence=cadence,
        verify_parity_requested=verify_parity,
    )

    try:
        ensure_sofifa_tables(writer)
        replay_entries = (
            tuple(entries)
            if entries is not None
            else raw_store.list_replay_entries(
                roster_id=roster_id,
                include_bootstrap=True,
            )
        )
        if not replay_entries:
            raise ValueError("No raw replay entries found")
        replay_entries = tuple(
            sorted(
                replay_entries,
                key=lambda e: (_ENDPOINT_REPLAY_ORDER.get(e.item.endpoint, 99), e.item.item_id),
            )
        )
        receipt.planned = len(replay_entries)
        receipt.entries = [_serialize_entry(entry) for entry in replay_entries]

        all_batches: list[TableBatch] = []
        for entry in replay_entries:
            try:
                records = tuple(raw_store.load(cid) for cid in entry.capture_ids)
                batches = tuple(parser.parse(entry.item, records))
                all_batches.extend(batches)
                receipt.parsed += 1
                if entry.item.endpoint == "player_changelog" and not batches:
                    receipt.empty_changelogs += 1
            except Exception as exc:
                msg = f"{entry.item.item_id}: replay failed: {type(exc).__name__}: {exc}"
                logger.exception("%s", msg)
                receipt.failed += 1
                receipt.errors.append(msg)

        if receipt.failed == 0 and all_batches:
            target_rid = str(roster_id).strip() if roster_id else None
            replace_tables = (
                {PLAYER_TABLE, PLAYER_ROLE_TABLE, TEAM_TABLE, SQUAD_TABLE}
                if (replace_roster_scope and target_rid is not None)
                else frozenset()
            )
            _record_write_results(
                receipt,
                commit_sofifa_batches(
                    all_batches,
                    writer,
                    batch_id=batch_id,
                    ensure_tables=False,
                    target_roster_id=target_rid,
                    replace_target_roster_tables=replace_tables,
                    min_replace_ratio=min_replace_ratio,
                ),
            )
            rosters_seen = sorted(
                {
                    str(row["roster_id"])
                    for batch in all_batches
                    for row in batch.rows
                    if batch.spec.table == PLAYER_TABLE and row.get("roster_id")
                }
            )
            receipt.target_rosters = [target_rid] if target_rid else rosters_seen

        if receipt.failed == 0 and verify_parity:
            parity = verify_bronze_replay_parity(
                raw_store=raw_store,
                writer=writer,
                entries=replay_entries,
                batch_id=batch_id,
            )
            receipt.replay_parity = parity
            receipt.replay_parity_verified = True

        receipt.status = "success" if receipt.failed == 0 else "failed"
    except Exception as exc:
        msg = f"replay aborted: {type(exc).__name__}: {exc}"
        logger.exception("%s", msg)
        receipt.failed += 1
        receipt.errors.append(msg)
        receipt.status = "failed"

    receipt.finished_at = _utc_now_iso()
    if report_path is not None:
        atomic_write_json(report_path, receipt.to_dict())
    return receipt
