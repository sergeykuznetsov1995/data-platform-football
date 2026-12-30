"""Zero-Trino PyIceberg writer, schema registry, and freshness guards for Transfermarkt Bronze.

Replaces the legacy Trino DDL/DML/SELECT manager (`TransfermarktTrinoManager` and Trino-backed
`IcebergWriter`) with direct `PyIcebergBronzeWriter` operations (`append`, `replace_scope`,
`upsert_scope`, `scan_keys`, `scan_table`) and `scrapers/base/raw_pipeline.py` `TableBatch`
contracts (#2727, epic #2723).

Lock and helper primitives from `native_writer.py` remain re-exported so untouched donor
modules preserve import compatibility while all active write and guard paths execute zero
Trino queries.
"""

from __future__ import annotations

import json
import math
import os
import re
import time  # noqa: F401 — donor tests patch the shared time module through here
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

import pyarrow as pa

from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    CompletenessGuardError,
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
    _normalize_key_tuple,
    _normalize_scalar,
)
from scrapers.base.raw_pipeline import TableBatch
from scrapers.transfermarkt import core, native_writer
from scrapers.transfermarkt.native_writer import (  # noqa: F401 — donor facade
    PAGES_COLUMNS,
    RECEIPT_COLUMNS,
    CommittingConnection,
    CommittingCursor,
    NativeWritePlan,
    StaleTransfermarktWrite,
    TrinoConnection,
    TrinoQueryError,
    _LOCAL,
    _MUTATION,
    _execute_committing,
    execute_statement,
    is_mutation,
    locked_write,
    shared_writer_lock_ready,
    write_is_journalled,
    writer_deadline,
    writer_lock,
)

BRONZE_DB = "bronze"
OPS_DB = "ops"
SILVER_DB = "silver"

CORE_RECEIPTS_TABLE_NAME = "transfermarkt_core_receipts_v1"
CORE_PAGES_TABLE_NAME = "transfermarkt_core_pages_v1"
DISCOVERY_COMPETITIONS_TABLE_NAME = "transfermarkt_competitions"
DISCOVERY_EDITIONS_TABLE_NAME = "transfermarkt_competition_editions"
CAREER_ANCHORS_TABLE_NAME = "transfermarkt_career_snapshot_anchors_v1"
FETCH_STATE_TABLE_NAME = "transfermarkt_fetch_state"

CAREER_TABLES = frozenset(
    {
        "transfermarkt_market_value_points",
        "transfermarkt_transfer_events",
        "transfermarkt_market_value_history",
        "transfermarkt_transfers",
    }
)

DISCOVERY_COMPETITION_COLUMNS: tuple[str, ...] = (
    "competition_id",
    "slug",
    "name",
    "country",
    "confederation",
    "competition_type",
    "gender",
    "team_type",
    "age_category",
    "season_format",
    "active",
    "source_url",
    "discovered_at",
    "canonical_competition_id",
    "classification_status",
    "classification_evidence",
    "registry_snapshot_id",
    "source_body_hash",
    "parser_revision",
    "schema_revision",
    "fetched_at",
    "cycle_id",
    "scope_id",
    "_source",
    "_entity_type",
    "_ingested_at",
    "_batch_id",
)

DISCOVERY_EDITION_COLUMNS: tuple[str, ...] = (
    "competition_id",
    "edition_id",
    "edition_label",
    "canonical_season",
    "season_format",
    "start_date",
    "end_date",
    "active",
    "current",
    "participant_count",
    "participant_hash",
    "source_url",
    "discovered_at",
    "registry_snapshot_id",
    "source_body_hash",
    "parser_revision",
    "schema_revision",
    "fetched_at",
    "cycle_id",
    "scope_id",
    "_source",
    "_entity_type",
    "_ingested_at",
    "_batch_id",
)

_TABLE_TO_CORE_ENTITY: dict[str, str] = {
    table_name: entity for entity, table_name in core.CORE_TABLES.items()
}
_RECEIPT_BIGINT_COLS = frozenset({"expected_rows", "row_count"})
_RECEIPT_TIMESTAMP_COLS = frozenset({"committed_at", "captured_at"})
_PAGES_BIGINT_COLS = frozenset({"page_number", "pages_count", "row_count"})
_PAGES_TIMESTAMP_COLS = frozenset({"captured_at", "acknowledged_at"})


def transfermarkt_write_lock_context() -> Callable[[], AbstractContextManager[Any]]:
    """Return cross-process writer_lock when configured or inside Airflow container."""
    if os.environ.get("TM_WRITER_LOCK_PATH", "").strip() or Path("/opt/airflow/logs").is_dir():
        return writer_lock
    return nullcontext


def is_missing_iceberg_table_error(exc: BaseException) -> bool:
    """Return True when *exc* indicates that a namespace or Iceberg table does not exist."""
    try:
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        if isinstance(exc, (NoSuchTableError, NoSuchNamespaceError)):
            return True
    except ImportError:
        pass
    text = str(exc).lower()
    return any(
        token in text
        for token in (
            "no such table",
            "nosuchtable",
            "table does not exist",
            "namespace does not exist",
            "table_not_found",
            "table not found",
            "no such namespace",
        )
    )


def entity_arrow_schema(entity: str) -> pa.Schema:
    """Build canonical PyArrow schema for any of the 35 Transfermarkt CORE_ENTITIES."""
    if entity not in core.CORE_ENTITIES:
        raise ValueError(f"Unknown Transfermarkt core entity: {entity!r}")
    fields: list[pa.Field] = []
    for col in core.CORE_COLUMNS[entity]:
        kind = core._column_type(entity, col)
        if kind == "timestamp":
            pa_type: pa.DataType = pa.timestamp("us")
        elif kind == "bigint":
            pa_type = pa.int64()
        elif kind == "boolean":
            pa_type = pa.bool_()
        elif kind == "double":
            pa_type = pa.float64()
        elif kind == "date":
            pa_type = pa.date32()
        else:
            pa_type = pa.string()
        fields.append(pa.field(col, pa_type, nullable=True))
    return pa.schema(fields)


def core_receipts_arrow_schema() -> pa.Schema:
    """Build canonical PyArrow schema for ops.transfermarkt_core_receipts_v1."""
    fields: list[pa.Field] = []
    for col in RECEIPT_COLUMNS:
        if col in _RECEIPT_BIGINT_COLS:
            pa_type: pa.DataType = pa.int64()
        elif col in _RECEIPT_TIMESTAMP_COLS:
            pa_type = pa.timestamp("us")
        else:
            pa_type = pa.string()
        fields.append(pa.field(col, pa_type, nullable=True))
    return pa.schema(fields)


def core_pages_arrow_schema() -> pa.Schema:
    """Build canonical PyArrow schema for ops.transfermarkt_core_pages_v1."""
    fields: list[pa.Field] = []
    for col in PAGES_COLUMNS:
        if col in _PAGES_BIGINT_COLS:
            pa_type: pa.DataType = pa.int64()
        elif col in _PAGES_TIMESTAMP_COLS:
            pa_type = pa.timestamp("us")
        else:
            pa_type = pa.string()
        fields.append(pa.field(col, pa_type, nullable=True))
    return pa.schema(fields)


def discovery_competitions_arrow_schema() -> pa.Schema:
    """Build canonical PyArrow schema for bronze.transfermarkt_competitions (naive UTC timestamp(6))."""
    timestamps = frozenset({"discovered_at", "fetched_at", "_ingested_at"})
    fields: list[pa.Field] = []
    for col in DISCOVERY_COMPETITION_COLUMNS:
        if col == "active":
            pa_type: pa.DataType = pa.bool_()
        elif col in timestamps:
            pa_type = pa.timestamp("us")
        else:
            pa_type = pa.string()
        fields.append(pa.field(col, pa_type, nullable=True))
    return pa.schema(fields)


def discovery_editions_arrow_schema() -> pa.Schema:
    """Build canonical PyArrow schema for bronze.transfermarkt_competition_editions (naive UTC timestamp(6))."""
    timestamps = frozenset({"discovered_at", "fetched_at", "_ingested_at"})
    dates = frozenset({"start_date", "end_date"})
    booleans = frozenset({"active", "current"})
    fields: list[pa.Field] = []
    for col in DISCOVERY_EDITION_COLUMNS:
        if col in booleans:
            pa_type: pa.DataType = pa.bool_()
        elif col in dates:
            pa_type = pa.date32()
        elif col == "participant_count":
            pa_type = pa.int64()
        elif col in timestamps:
            pa_type = pa.timestamp("us")
        else:
            pa_type = pa.string()
        fields.append(pa.field(col, pa_type, nullable=True))
    return pa.schema(fields)


def ensure_core_tables(
    py_writer: PyIcebergBronzeWriter,
    entities: Iterable[str],
    *,
    include_pages: bool = False,
) -> None:
    """Ensure target Bronze entity tables and ops receipt/page tables exist (no-op if present)."""
    for entity in dict.fromkeys(entities):
        py_writer.ensure_table(
            BRONZE_DB,
            core.CORE_TABLES[entity],
            entity_arrow_schema(entity),
        )
    py_writer.ensure_table(OPS_DB, CORE_RECEIPTS_TABLE_NAME, core_receipts_arrow_schema())
    if include_pages:
        py_writer.ensure_table(OPS_DB, CORE_PAGES_TABLE_NAME, core_pages_arrow_schema())


def verify_committed_receipt_ids(
    py_writer: PyIcebergBronzeWriter,
    *,
    cycle_id: str,
    expected_rids: set[str],
) -> None:
    """Verify only the just-committed receipt IDs within *cycle_id* (avoids O(K^2) scans)."""
    if not expected_rids:
        return
    if hasattr(py_writer, "load_table"):
        from pyiceberg.expressions import And, EqualTo, In

        persisted = (
            py_writer.load_table(OPS_DB, CORE_RECEIPTS_TABLE_NAME)
            .scan(
                row_filter=And(
                    EqualTo("cycle_id", cycle_id),
                    In("receipt_id", expected_rids),
                ),
                selected_fields=("receipt_id",),
            )
            .to_arrow()
        )
    else:
        persisted = py_writer.scan_keys(
            OPS_DB,
            CORE_RECEIPTS_TABLE_NAME,
            ("receipt_id",),
            scope_filter={"cycle_id": cycle_id},
        )
    persisted_rids = {str(r) for r in persisted["receipt_id"].to_pylist() if r}
    missing = expected_rids - persisted_rids
    if missing:
        raise RuntimeError(
            f"Receipt readback missing {len(missing)} receipt(s) for {cycle_id}"
        )


def ensure_discovery_tables(py_writer: PyIcebergBronzeWriter) -> None:
    """Ensure bronze.transfermarkt_competitions and bronze.transfermarkt_competition_editions exist."""
    py_writer.ensure_table(
        BRONZE_DB,
        DISCOVERY_COMPETITIONS_TABLE_NAME,
        discovery_competitions_arrow_schema(),
    )
    py_writer.ensure_table(
        BRONZE_DB,
        DISCOVERY_EDITIONS_TABLE_NAME,
        discovery_editions_arrow_schema(),
    )


def _canonical_entity_row_from_arrow(
    entity: str,
    raw_row: Mapping[str, Any],
) -> dict[str, Any]:
    """Normalize a PyArrow-decoded row back into canonical core._render Python types."""
    out: dict[str, Any] = {}
    for col in core.CORE_COLUMNS[entity]:
        val = raw_row.get(col)
        if val is None or (isinstance(val, float) and math.isnan(val)):
            out[col] = None
            continue
        kind = core._column_type(entity, col)
        if kind == "boolean":
            out[col] = bool(val)
        elif kind == "timestamp":
            out[col] = native_writer._timestamp(val).isoformat(timespec="microseconds")
        elif kind == "date":
            out[col] = val.isoformat() if isinstance(val, date) else str(val)[:10]
        elif kind == "bigint":
            out[col] = int(val)
        elif kind == "double":
            out[col] = float(val)
        else:
            out[col] = str(val)
    return out


def _canonical_rows_digest(
    rows: Sequence[Mapping[str, Any]],
    natural_keys: Sequence[str],
) -> str:
    if not rows:
        return native_writer._digest([])
    return native_writer._digest(native_writer._sorted_rows(rows, tuple(natural_keys)))


def _rows_match(
    actual: Sequence[Mapping[str, Any]],
    expected: Sequence[Mapping[str, Any]],
    *,
    ignore_columns: Sequence[str] = (),
) -> bool:
    if len(actual) != len(expected):
        return False
    if not expected:
        return True
    ignored = frozenset(ignore_columns)
    cols = tuple(col for col in expected[0] if col not in ignored)

    def render(rows: Sequence[Mapping[str, Any]]) -> list[bytes]:
        return sorted(
            native_writer._canonical({col: row.get(col) for col in cols})
            for row in rows
        )

    return render(actual) == render(expected)


def build_pages_rows(
    plan: NativeWritePlan,
    *,
    receipt_id: str,
    acknowledged_at: str,
) -> tuple[dict[str, Any], ...]:
    """Construct immutable ops.transfermarkt_core_pages_v1 rows for a multi-page plan."""
    if not plan.pages:
        return ()
    scope_values_json = native_writer._canonical(
        list(zip(plan.scope_columns, plan.scope_values))
    ).decode("utf-8")
    rows_by_capture: dict[str, list[dict[str, Any]]] = {}
    for row in plan.rows:
        rows_by_capture.setdefault(str(row["source_capture_id"]), []).append(dict(row))
    pages_count = len(plan.pages)
    ack_ts = native_writer._timestamp(acknowledged_at).isoformat(timespec="microseconds")
    page_rows: list[dict[str, Any]] = []
    for page_number, page in enumerate(plan.pages, start=1):
        page_url, cap_id, cap_clock, cap_hash, _next_url = page
        cap_rows = rows_by_capture.get(cap_id, [])
        page_rows.append(
            {
                "receipt_id": receipt_id,
                "target_table": plan.full_table,
                "scope_values_json": scope_values_json,
                "page_number": page_number,
                "pages_count": pages_count,
                "source_url": page_url,
                "source_capture_id": cap_id,
                "captured_at": native_writer._timestamp(cap_clock).isoformat(
                    timespec="microseconds"
                ),
                "source_body_hash": cap_hash,
                "row_count": len(cap_rows),
                "rows_sha256": native_writer._page_digest(plan, page, cap_rows, 8),
                "acknowledged_at": ack_ts,
            }
        )
    return tuple(page_rows)


def plan_to_table_batches(
    plan: NativeWritePlan,
    *,
    run_id: str,
    bundle_digest: str,
    universe_version: str,
    committed_at: str,
    plan_hash: str | None = None,
    min_replace_ratio: float = 0.9,
) -> tuple[tuple[TableBatch, ...], dict[str, Any], dict[str, Any]]:
    """Convert one validated NativeWritePlan into Zero-Trino raw_pipeline TableBatches.

    Returns ``(batches, provisional_proof, receipt_row)``.
    """
    resolved_plan_hash = plan_hash or plan.plan_sha256()
    receipt_id = native_writer._receipt_id(resolved_plan_hash, run_id, bundle_digest)
    committed_batch = native_writer._batch_id_for_run(run_id)
    scope_filter = dict(zip(plan.scope_columns, plan.scope_values, strict=True))
    plain_rows = tuple(dict(r) for r in plan.rows)

    if plan.write_mode == "replace":
        allow_empty = (
            len(plain_rows) == 0
            and plan.status in {"observed_empty", "not_applicable"}
            and bool(plan.proof)
        )
        bronze_spec = WriteSpec(
            database=BRONZE_DB,
            table=plan.table,
            mode="replace_scope",
            natural_key=plan.natural_keys,
            scope_filter=scope_filter,
            source="transfermarkt",
            batch_id=committed_batch,
            min_replace_ratio=min_replace_ratio,
            allow_empty_replace=allow_empty,
        )
    else:
        bronze_spec = WriteSpec(
            database=BRONZE_DB,
            table=plan.table,
            mode="upsert_scope",
            natural_key=plan.natural_keys,
            scope_filter=scope_filter,
            source="transfermarkt",
            batch_id=committed_batch,
        )

    batches: list[TableBatch] = [TableBatch(spec=bronze_spec, rows=plain_rows)]

    if plan.pages:
        page_rows = build_pages_rows(
            plan,
            receipt_id=receipt_id,
            acknowledged_at=committed_at,
        )
        batches.append(
            TableBatch(
                spec=WriteSpec(
                    database=OPS_DB,
                    table=CORE_PAGES_TABLE_NAME,
                    mode="append",
                    natural_key=("receipt_id", "page_number"),
                    scope_filter={"receipt_id": receipt_id},
                    source="transfermarkt",
                    batch_id=receipt_id,
                ),
                rows=page_rows,
            )
        )

    proof = native_writer._proof_from_rows(plan, plain_rows, committed_at)
    receipt_row = native_writer._plan_receipt(
        plan,
        proof,
        resolved_plan_hash,
        bundle_digest,
        run_id,
        universe_version,
        committed_batch,
        committed_at,
    )
    batches.append(
        TableBatch(
            spec=WriteSpec(
                database=OPS_DB,
                table=CORE_RECEIPTS_TABLE_NAME,
                mode="append",
                natural_key=("receipt_id",),
                scope_filter={"receipt_id": receipt_id},
                source="transfermarkt",
                batch_id=receipt_id,
            ),
            rows=(receipt_row,),
        )
    )
    return tuple(batches), proof, receipt_row


def _guard_plan_freshness_pyiceberg(
    py_writer: PyIcebergBronzeWriter,
    plan: NativeWritePlan,
) -> None:
    """Reject stale replace/merge captures or capture body contradictions via PyIceberg scans."""
    scope_filter = dict(zip(plan.scope_columns, plan.scope_values, strict=True))
    incoming_clock = native_writer._timestamp(plan.captured_at)
    scope_values_json = native_writer._canonical(
        list(zip(plan.scope_columns, plan.scope_values))
    ).decode("utf-8")
    expected_evidence = (
        plan.response_evidence().get(plan.capture_id) if plan.capture_id else None
    )
    expected_hash = expected_evidence[1] if expected_evidence else None

    if plan.write_mode == "replace":
        planned_pages: dict[Any, tuple[Any, str, str]] = {}
        planned_by_page_num: dict[int, tuple[Any, str, str]] = {}
        if plan.pages:
            for page_num, (page_url, cap_id, cap_clock, cap_hash, _next) in enumerate(
                plan.pages, start=1
            ):
                entry = (
                    native_writer._timestamp(cap_clock),
                    str(cap_id),
                    str(cap_hash),
                )
                planned_pages[native_writer._source_page_key(plan, page_url)] = entry
                planned_by_page_num[page_num] = entry

        bronze_cols = (
            ("source_url", "captured_at", "source_capture_id", "source_body_hash")
            if plan.pages
            else ("captured_at", "source_capture_id", "source_body_hash")
        )
        try:
            existing_clocks = py_writer.scan_keys(
                BRONZE_DB,
                plan.table,
                bronze_cols,
                scope_filter=scope_filter,
            )
        except Exception as exc:
            if is_missing_iceberg_table_error(exc):
                existing_clocks = None
            else:
                raise

        if existing_clocks is not None and existing_clocks.num_rows > 0:
            for row in existing_clocks.to_pylist():
                raw_clock = row.get("captured_at")
                if raw_clock is None:
                    continue
                existing_clock = native_writer._timestamp(raw_clock)
                if plan.pages:
                    row_url = row.get("source_url")
                    pkey = (
                        native_writer._source_page_key(plan, str(row_url))
                        if row_url
                        else None
                    )
                    if pkey in planned_pages:
                        inc_pclock, inc_cap_id, inc_phash = planned_pages[pkey]
                        if existing_clock > inc_pclock:
                            raise StaleTransfermarktWrite(
                                f"newer capture already committed to {plan.table}"
                            )
                        if (
                            existing_clock == inc_pclock
                            and row.get("source_body_hash")
                            and str(row["source_body_hash"]) != inc_phash
                        ):
                            raise StaleTransfermarktWrite(
                                f"conflicting equal-clock capture already committed to {plan.table}"
                            )
                    elif existing_clock > incoming_clock:
                        raise StaleTransfermarktWrite(
                            f"newer capture already committed to {plan.table}"
                        )
                else:
                    if existing_clock > incoming_clock:
                        raise StaleTransfermarktWrite(
                            f"newer capture already committed to {plan.table}"
                        )
                    if (
                        existing_clock == incoming_clock
                        and expected_hash
                        and row.get("source_body_hash")
                        and str(row["source_body_hash"]) != str(expected_hash)
                    ):
                        raise StaleTransfermarktWrite(
                            f"conflicting equal-clock capture already committed to {plan.table}"
                        )

        # Also check empty/multi-page receipts recorded for this exact scope.
        try:
            existing_receipts = py_writer.scan_keys(
                OPS_DB,
                CORE_RECEIPTS_TABLE_NAME,
                ("receipt_id", "captured_at", "source_capture_id", "source_body_hash"),
                scope_filter={
                    "target_table": plan.full_table,
                    "scope_values_json": scope_values_json,
                },
            )
        except Exception as exc:
            if is_missing_iceberg_table_error(exc):
                existing_receipts = None
            else:
                raise

        scope_receipt_ids: list[str] = []
        if existing_receipts is not None and existing_receipts.num_rows > 0:
            for row in existing_receipts.to_pylist():
                if row.get("receipt_id"):
                    scope_receipt_ids.append(str(row["receipt_id"]))
                raw_clock = row.get("captured_at")
                if raw_clock is None:
                    continue
                existing_clock = native_writer._timestamp(raw_clock)
                if not plan.pages:
                    if existing_clock > incoming_clock:
                        raise StaleTransfermarktWrite(
                            f"newer capture receipt already recorded for {plan.table}"
                        )
                    if (
                        existing_clock == incoming_clock
                        and expected_hash
                        and row.get("source_body_hash")
                        and str(row["source_body_hash"]) != str(expected_hash)
                    ):
                        raise StaleTransfermarktWrite(
                            f"conflicting equal-clock capture receipt already recorded for {plan.table}"
                        )
                elif existing_clock > incoming_clock:
                    raise StaleTransfermarktWrite(
                        f"newer capture receipt already recorded for {plan.table}"
                    )

        if plan.pages and scope_receipt_ids:
            rows_by_capture: dict[str, list[dict[str, Any]]] = {}
            for r in plan.rows:
                rows_by_capture.setdefault(str(r["source_capture_id"]), []).append(dict(r))
            planned_by_capture_id: dict[str, tuple[int, str, str]] = {}
            for page in plan.pages:
                _page_url, cap_id, _cap_clock, cap_hash, _next = page
                cap_rows = rows_by_capture.get(cap_id, [])
                planned_by_capture_id[str(cap_id)] = (
                    len(cap_rows),
                    native_writer._page_digest(plan, page, cap_rows, 8),
                    str(cap_hash),
                )
            for rid in scope_receipt_ids:
                try:
                    existing_pages = py_writer.scan_keys(
                        OPS_DB,
                        CORE_PAGES_TABLE_NAME,
                        (
                            "page_number",
                            "source_url",
                            "source_capture_id",
                            "captured_at",
                            "source_body_hash",
                            "row_count",
                            "rows_sha256",
                        ),
                        scope_filter={"receipt_id": rid},
                    )
                except Exception as exc:
                    if is_missing_iceberg_table_error(exc):
                        break
                    raise
                for prow in existing_pages.to_pylist():
                    p_cap_id = str(prow.get("source_capture_id") or "")
                    if p_cap_id in planned_by_capture_id:
                        exp_prows, exp_pdigest, exp_phash = planned_by_capture_id[p_cap_id]
                        ex_phash = prow.get("source_body_hash")
                        if ex_phash and str(ex_phash) != exp_phash:
                            raise RuntimeError(
                                f"capture_evidence_conflict for {p_cap_id} in {plan.table}"
                            )
                        ex_prows = prow.get("row_count")
                        ex_pdigest = prow.get("rows_sha256")
                        if (ex_prows is not None and int(ex_prows) != exp_prows) or (
                            ex_pdigest and str(ex_pdigest) != exp_pdigest
                        ):
                            raise RuntimeError(
                                f"core replay differs from committed capture: {plan.table}"
                            )
                    raw_pclock = prow.get("captured_at")
                    if raw_pclock is None:
                        continue
                    purl = str(prow.get("source_url") or "")
                    matched_entry = None
                    if purl:
                        try:
                            pkey = native_writer._source_page_key(plan, purl)
                            matched_entry = planned_pages.get(pkey)
                        except Exception:
                            matched_entry = None
                    if matched_entry is None and prow.get("page_number") is not None:
                        matched_entry = planned_by_page_num.get(int(prow["page_number"]))
                    if matched_entry is None:
                        continue
                    inc_pclock, inc_cap_id, inc_phash = matched_entry
                    ex_pclock = native_writer._timestamp(raw_pclock)
                    if ex_pclock > inc_pclock:
                        raise StaleTransfermarktWrite(
                            f"newer page capture already recorded for {plan.table}"
                        )
                    if ex_pclock == inc_pclock:
                        same_cap = (
                            str(prow.get("source_capture_id") or "") == inc_cap_id
                            and str(prow.get("source_body_hash") or "") == inc_phash
                        )
                        if not same_cap and (
                            prow.get("source_body_hash") or prow.get("source_capture_id")
                        ):
                            raise StaleTransfermarktWrite(
                                f"conflicting equal-clock page capture already recorded for {plan.table}"
                            )
    else:
        is_capture_pinned = native_writer._capture_pinned(plan)
        if plan.rows:
            nk_cols = tuple(plan.natural_keys)
            incoming_by_key = {
                native_writer._key_cells(
                    tuple(row.get(c) for c in nk_cols), nk_cols
                ): row
                for row in plan.rows
            }
            scan_cols = tuple(
                dict.fromkeys(
                    (*nk_cols, "captured_at", "source_capture_id", "source_body_hash")
                )
            )
            try:
                existing_merge = py_writer.scan_keys(
                    BRONZE_DB,
                    plan.table,
                    scan_cols,
                    scope_filter=scope_filter,
                )
            except Exception as exc:
                if is_missing_iceberg_table_error(exc):
                    existing_merge = None
                else:
                    raise
            if existing_merge is not None and existing_merge.num_rows > 0:
                for row in existing_merge.to_pylist():
                    key_cells = native_writer._key_cells(
                        tuple(row.get(c) for c in nk_cols), nk_cols
                    )
                    inc_row = incoming_by_key.get(key_cells)
                    if inc_row is None:
                        same_clock = (
                            row.get("captured_at") is None
                            or native_writer._timestamp(row["captured_at"]) == incoming_clock
                        )
                        if (
                            plan.capture_id
                            and plan.entity not in native_writer._PAGE_OWNED_ROWS_ENTITIES
                            and same_clock
                            and str(row.get("source_capture_id") or "") == plan.capture_id
                        ):
                            raise RuntimeError(
                                f"core replay differs from committed capture: {plan.table}"
                            )
                        continue
                    if (
                        is_capture_pinned
                        and "source_capture_id" not in nk_cols
                        and row.get("source_capture_id")
                        and inc_row.get("source_capture_id")
                        and str(row["source_capture_id"]) != str(inc_row["source_capture_id"])
                    ):
                        raise RuntimeError(
                            f"core natural key is owned by another capture: {plan.table}"
                        )
                    if row.get("captured_at") is None:
                        continue
                    ex_clock = native_writer._timestamp(row["captured_at"])
                    inc_clock = native_writer._timestamp(
                        inc_row.get("captured_at") or plan.captured_at
                    )
                    if ex_clock > inc_clock:
                        raise StaleTransfermarktWrite(
                            f"newer capture already committed for key in {plan.table}"
                        )
                    if (
                        ex_clock == inc_clock
                        and row.get("source_body_hash")
                        and inc_row.get("source_body_hash")
                        and str(row["source_body_hash"]) != str(inc_row["source_body_hash"])
                    ):
                        raise StaleTransfermarktWrite(
                            f"conflicting equal-clock capture already committed for key in {plan.table}"
                        )

        non_monotonic_merge = (
            native_writer._MULTI_CAPTURE_MERGE_ENTITIES
            | native_writer._OBSERVATION_CLOCK_ENTITIES
        )
        if plan.entity not in non_monotonic_merge:
            try:
                existing_merge_receipts = py_writer.scan_keys(
                    OPS_DB,
                    CORE_RECEIPTS_TABLE_NAME,
                    ("captured_at", "source_body_hash"),
                    scope_filter={
                        "target_table": plan.full_table,
                        "scope_values_json": scope_values_json,
                    },
                )
            except Exception as exc:
                if is_missing_iceberg_table_error(exc):
                    existing_merge_receipts = None
                else:
                    raise
            if existing_merge_receipts is not None and existing_merge_receipts.num_rows > 0:
                for row in existing_merge_receipts.to_pylist():
                    raw_clock = row.get("captured_at")
                    if raw_clock is None:
                        continue
                    ex_clock = native_writer._timestamp(raw_clock)
                    if ex_clock > incoming_clock:
                        raise StaleTransfermarktWrite(
                            f"newer capture receipt already recorded for {plan.table}"
                        )
                    if (
                        ex_clock == incoming_clock
                        and expected_hash
                        and row.get("source_body_hash")
                        and str(row["source_body_hash"]) != str(expected_hash)
                    ):
                        raise StaleTransfermarktWrite(
                            f"conflicting equal-clock capture receipt already recorded for {plan.table}"
                        )

    # Check source_capture_id body-hash consistency globally, and expected_rows within the same scope.
    if plan.capture_id and expected_hash:
        try:
            cap_receipts = py_writer.scan_keys(
                OPS_DB,
                CORE_RECEIPTS_TABLE_NAME,
                ("source_body_hash", "expected_rows", "scope_values_json", "plan_sha256"),
                scope_filter={"source_capture_id": plan.capture_id, "entity": plan.entity},
            )
        except Exception as exc:
            if is_missing_iceberg_table_error(exc):
                cap_receipts = None
            else:
                raise
        if cap_receipts is not None and cap_receipts.num_rows > 0:
            resolved_plan_sha = (
                plan.plan_sha256()
                if plan.entity in native_writer._PAGE_OWNED_ROWS_ENTITIES
                else None
            )
            for row in cap_receipts.to_pylist():
                body_hash = row.get("source_body_hash")
                exp_rows = row.get("expected_rows")
                rec_scope = str(row.get("scope_values_json") or "")
                rec_plan_sha = str(row.get("plan_sha256") or "")
                if body_hash and str(body_hash) != str(expected_hash):
                    raise RuntimeError(
                        f"capture_evidence_conflict for {plan.capture_id} in {plan.table}"
                    )
                same_unit = rec_scope == scope_values_json and (
                    resolved_plan_sha is None or rec_plan_sha == resolved_plan_sha
                )
                if (
                    not plan.pages
                    and same_unit
                    and exp_rows is not None
                    and int(exp_rows) != len(plan.rows)
                ):
                    raise RuntimeError(
                        f"core replay differs from committed capture: {plan.table}"
                    )


def _readback_and_verify_plan(
    py_writer: PyIcebergBronzeWriter,
    plan: NativeWritePlan,
    *,
    write_result: WriteResult,
    committed_at: str,
) -> dict[str, Any]:
    """Read back target Bronze scope via PyIceberg and return verified physical proof."""
    scope_filter = dict(zip(plan.scope_columns, plan.scope_values, strict=True))
    scoped_arrow = py_writer.scan_table(
        BRONZE_DB,
        plan.table,
        row_filter=scope_filter,
    )
    scoped_rows = [
        _canonical_entity_row_from_arrow(plan.entity, raw)
        for raw in scoped_arrow.to_pylist()
    ]

    if plan.write_mode == "replace":
        owned_rows = scoped_rows
    elif not plan.rows:
        owned_rows = [
            row
            for row in scoped_rows
            if row.get("source_capture_id") == plan.capture_id
        ]
    else:
        incoming_keys = {
            _normalize_key_tuple(row, plan.natural_keys) for row in plan.rows
        }
        owned_rows = [
            row
            for row in scoped_rows
            if _normalize_key_tuple(row, plan.natural_keys) in incoming_keys
        ]

    expected_rows = [dict(r) for r in plan.rows]
    ignore_cols = DEFAULT_COMPARE_IGNORE_COLUMNS if write_result.skipped_idempotent else ()
    if not _rows_match(owned_rows, expected_rows, ignore_columns=ignore_cols):
        raise RuntimeError(f"core physical readback differs: {plan.table}")

    return native_writer._proof_from_rows(plan, owned_rows, committed_at)


def _verify_receipt_and_pages_readback(
    py_writer: PyIcebergBronzeWriter,
    *,
    receipt_row: Mapping[str, Any],
    expected_pages_count: int,
) -> None:
    """Verify via PyIceberg scan_keys that ops receipt and page rows are persisted."""
    receipt_id = str(receipt_row["receipt_id"])
    rec_arrow = py_writer.scan_keys(
        OPS_DB,
        CORE_RECEIPTS_TABLE_NAME,
        (
            "receipt_id",
            "plan_sha256",
            "run_id",
            "entity",
            "source_capture_id",
            "expected_rows",
            "row_count",
            "committed_batch",
            "target_table",
            "physical_hash",
        ),
        scope_filter={"receipt_id": receipt_id},
    )
    if rec_arrow.num_rows != 1:
        raise RuntimeError(
            f"core receipt readback differs: expected 1 row for {receipt_id}, got {rec_arrow.num_rows}"
        )
    persisted = rec_arrow.to_pylist()[0]
    for field in (
        "receipt_id",
        "plan_sha256",
        "run_id",
        "entity",
        "source_capture_id",
        "committed_batch",
        "target_table",
        "physical_hash",
    ):
        if str(persisted[field]) != str(receipt_row[field]):
            raise RuntimeError(f"core receipt readback differs on {field} for {receipt_id}")
    if int(persisted["expected_rows"]) != int(receipt_row["expected_rows"]) or int(
        persisted["row_count"]
    ) != int(receipt_row["row_count"]):
        raise RuntimeError(f"core receipt row count differs for {receipt_id}")

    if expected_pages_count > 0:
        pages_arrow = py_writer.scan_keys(
            OPS_DB,
            CORE_PAGES_TABLE_NAME,
            ("receipt_id", "page_number", "pages_count", "source_capture_id"),
            scope_filter={"receipt_id": receipt_id},
        )
        if pages_arrow.num_rows != expected_pages_count:
            raise RuntimeError(
                f"core page manifest readback differs for {receipt_id}: "
                f"expected {expected_pages_count}, got {pages_arrow.num_rows}"
            )


def write_core_bundle_pyiceberg(
    py_writer: PyIcebergBronzeWriter,
    plans: Sequence[NativeWritePlan],
    *,
    run_id: str,
    universe_version: str,
    committed_at: str,
    min_replace_ratio: float = 0.9,
    lock_factory: Callable[[], AbstractContextManager[Any]] | None = None,
) -> dict[str, Any]:
    """Commit a bundle of validated NativeWritePlans via PyIceberg with 0 Trino queries."""
    if not plans:
        raise ValueError("plans must not be empty")
    native_writer._validate_bundle(plans, run_id, universe_version, committed_at)
    plan_hashes, bundle_digest = native_writer._bundle_identity(plans, run_id)
    committed_batch = native_writer._batch_id_for_run(run_id)
    include_pages = any(bool(plan.pages) for plan in plans)
    lock_ctx = lock_factory or transfermarkt_write_lock_context()

    proofs: list[dict[str, Any]] = []
    receipt_rows: list[dict[str, Any]] = []
    write_results: list[WriteResult] = []

    with lock_ctx():
        ensure_core_tables(
            py_writer,
            (plan.entity for plan in plans),
            include_pages=include_pages,
        )
        for plan in plans:
            _guard_plan_freshness_pyiceberg(py_writer, plan)

        for plan, plan_hash in zip(plans, plan_hashes, strict=True):
            batches, _provisional_proof, _provisional_receipt = plan_to_table_batches(
                plan,
                run_id=run_id,
                bundle_digest=bundle_digest,
                universe_version=universe_version,
                committed_at=committed_at,
                plan_hash=plan_hash,
                min_replace_ratio=min_replace_ratio,
            )
            bronze_batch = batches[0]
            bronze_res = py_writer.commit_batch(bronze_batch.rows, bronze_batch.spec)
            write_results.append(bronze_res)

            verified_proof = _readback_and_verify_plan(
                py_writer,
                plan,
                write_result=bronze_res,
                committed_at=committed_at,
            )
            proofs.append(verified_proof)

            if plan.pages:
                pages_batch = batches[1]
                pages_res = py_writer.commit_batch(pages_batch.rows, pages_batch.spec)
                write_results.append(pages_res)

            final_receipt = native_writer._plan_receipt(
                plan,
                verified_proof,
                plan_hash,
                bundle_digest,
                run_id,
                universe_version,
                committed_batch,
                committed_at,
            )
            receipt_spec = batches[-1].spec
            rec_res = py_writer.commit_batch((final_receipt,), receipt_spec)
            write_results.append(rec_res)
            _verify_receipt_and_pages_readback(
                py_writer,
                receipt_row=final_receipt,
                expected_pages_count=len(plan.pages),
            )
            receipt_rows.append(final_receipt)

    return {
        "verified": True,
        "receipt_readback": True,
        "run_id": run_id,
        "universe_version": universe_version,
        "plan_sha256": bundle_digest,
        "committed_batch": committed_batch,
        "committed_at": committed_at,
        "plans": proofs,
        "identity": {
            "digest": bundle_digest,
            "plan_hashes": list(plan_hashes),
        },
        "receipt_ids": [row["receipt_id"] for row in receipt_rows],
    }



__all__ = [
    "BRONZE_DB",
    "CAREER_TABLES",
    "CORE_PAGES_TABLE_NAME",
    "CORE_RECEIPTS_TABLE_NAME",
    "CommittingConnection",
    "CommittingCursor",
    "CompletenessGuardError",
    "DISCOVERY_COMPETITIONS_TABLE_NAME",
    "DISCOVERY_COMPETITION_COLUMNS",
    "DISCOVERY_EDITIONS_TABLE_NAME",
    "DISCOVERY_EDITION_COLUMNS",
    "OPS_DB",
    "SILVER_DB",
    "StaleTransfermarktWrite",
    "TrinoConnection",
    "TrinoQueryError",
    "build_pages_rows",
    "core_pages_arrow_schema",
    "core_receipts_arrow_schema",
    "discovery_competitions_arrow_schema",
    "discovery_editions_arrow_schema",
    "ensure_core_tables",
    "ensure_discovery_tables",
    "entity_arrow_schema",
    "execute_statement",
    "is_missing_iceberg_table_error",
    "is_mutation",
    "locked_write",
    "plan_to_table_batches",
    "shared_writer_lock_ready",
    "transfermarkt_write_lock_context",
    "write_core_bundle_pyiceberg",
    "write_is_journalled",
    "writer_deadline",
    "writer_lock",
]
