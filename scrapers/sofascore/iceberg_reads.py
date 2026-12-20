"""Zero-Trino PyIceberg read and telemetry helpers for SofaScore lanes (#2728)."""

from __future__ import annotations

import json
import logging
import math
import os
from collections import defaultdict
from datetime import datetime, timezone
from itertools import islice, zip_longest
from typing import Any, Collection, Iterator, Mapping, Optional, Sequence

import pyarrow as pa

from scrapers.base.iceberg_writer import _pyiceberg_s3_properties
from scrapers.base.pyiceberg_writer import (
    PyIcebergBronzeWriter,
    WriteSpec,
    scope_filter_expression,
)
from scrapers.sofascore import iceberg_writer as _ss_writer
from scrapers.sofascore.iceberg_writer import (
    _ensure_and_evolve_pyiceberg_table,
    _is_null_like,
)
from scrapers.sofascore.match_deadline import match_deadline

logger = logging.getLogger(__name__)

_HISTORY_ENDPOINTS = frozenset({"event", "incidents", "lineups", "shotmap", "statistics"})
_HISTORY_ENDPOINT_BIT = {
    ep: 1 << idx
    for idx, ep in enumerate(("event", "incidents", "lineups", "shotmap", "statistics"))
}
_HISTORY_ALL_ENDPOINTS_MASK = (1 << len(_HISTORY_ENDPOINT_BIT)) - 1  # 0x1F
_HISTORY_TERMINAL = frozenset({"success", "legitimate_empty", "not_supported"})
_DEFAULT_TASK_BATCH_SIZE = 64
_UNPLAYED_OWED_EXCLUDED = frozenset({"postponed", "canceled"})
_SCHEDULE_PENDING_TERMINAL = frozenset({"finished", "postponed", "canceled"})
_HISTORY_DONE_STATUSES = frozenset({"finished", "canceled", "cancelled"})
_HISTORY_LIVE_STATUSES = frozenset({"inprogress", "interrupted"})
_PLAYER_SOURCE_TABLES = (
    "sofascore_lineups",
    "sofascore_event_player_stats",
    "sofascore_player_ratings",
)
_INCIDENT_PLAYER_COLUMNS = (
    "player_id",
    "player_in_id",
    "player_out_id",
    "assist1_id",
    "assist2_id",
)

_PROXY_TRAFFIC_ARROW_SCHEMA = pa.schema(
    [
        pa.field("run_ts", pa.timestamp("us"), nullable=True),
        pa.field("run_date", pa.date32(), nullable=True),
        pa.field("source", pa.string(), nullable=True),
        pa.field("dag_run_id", pa.string(), nullable=True),
        pa.field("total_mb", pa.float64(), nullable=True),
        pa.field("top_domains", pa.string(), nullable=True),
        pa.field("entity", pa.string(), nullable=True),
        pa.field("run_key", pa.string(), nullable=True),
        pa.field("gateway_id", pa.string(), nullable=True),
        pa.field("request_count", pa.int64(), nullable=True),
        pa.field("retry_count", pa.int64(), nullable=True),
        pa.field("failure_count", pa.int64(), nullable=True),
        pa.field("failed_attempt_count", pa.int64(), nullable=True),
        pa.field("decoded_response_body_bytes", pa.int64(), nullable=True),
        pa.field("decoded_response_body_mb", pa.float64(), nullable=True),
        pa.field("wire_mb", pa.float64(), nullable=True),
        pa.field("estimated_wire_response_mb", pa.float64(), nullable=True),
        pa.field("provider_metered_bytes", pa.int64(), nullable=True),
    ]
)


def _resolve_writer(pywriter: Optional[PyIcebergBronzeWriter]) -> PyIcebergBronzeWriter:
    return pywriter if pywriter is not None else _ss_writer.get_sofascore_pyiceberg_writer()


def _normalize_id_str(value: Any) -> Optional[str]:
    """Normalize varchar/bigint/double IDs without '.0' or scientific-notation drift."""
    if _is_null_like(value) or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        if value.is_integer():
            return str(int(value))
        return str(value)
    text = str(value).strip()
    return text or None


def _normalize_exact_int(value: Any) -> Optional[int]:
    """Parse an integer ID from int/float/str, rejecting fractional or non-numeric values."""
    if _is_null_like(value) or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            return None
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            num = float(text)
        except ValueError:
            return None
        if not math.isfinite(num) or not num.is_integer():
            return None
        return int(num)


def _normalize_float(value: Any) -> Optional[float]:
    if _is_null_like(value) or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num if math.isfinite(num) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        num = float(text)
    except ValueError:
        return None
    return num if math.isfinite(num) else None


def _to_naive_utc(value: Any) -> Optional[datetime]:
    if _is_null_like(value):
        return None
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is not None:
            return parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed
    return None


def _ingested_sort_key(value: Any) -> tuple[int, float]:
    """Comparable sort key for ``ORDER BY _ingested_at DESC`` deduplication."""
    if _is_null_like(value) or isinstance(value, bool):
        return (0, 0.0)
    if isinstance(value, (int, float)):
        num = float(value)
        return (1, num) if math.isfinite(num) else (0, 0.0)
    dt = _to_naive_utc(value)
    if dt is not None:
        return (1, dt.replace(tzinfo=timezone.utc).timestamp())
    return (0, 0.0)


def _coerce_filter_for_iceberg_field(value: Any, iceberg_type: Any) -> Any:
    from pyiceberg.types import (
        BooleanType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        StringType,
    )

    if isinstance(iceberg_type, StringType):
        return str(value)
    if isinstance(iceberg_type, (IntegerType, LongType)):
        if isinstance(value, bool):
            raise TypeError(f"Expected integer filter value, got bool {value!r}")
        return int(value)
    if isinstance(iceberg_type, (FloatType, DoubleType)):
        if isinstance(value, bool):
            raise TypeError(f"Expected float filter value, got bool {value!r}")
        return float(value)
    if isinstance(iceberg_type, BooleanType):
        if isinstance(value, bool):
            return value
        raise TypeError(f"Expected bool filter value, got {type(value).__name__}")
    return value


def _build_in_filter(
    fields_by_name: Mapping[str, Any],
    column: str,
    values: Collection[Any],
) -> tuple[bool, Any]:
    """Build a PyIceberg ``In`` expression coerced to *column*'s type.

    Returns ``(False, None)`` when *column* is absent or no value can match
    (caller can short-circuit an empty scan).
    """
    from pyiceberg.expressions import In

    field = fields_by_name.get(column)
    if field is None or not values:
        return False, None
    coerced: list[Any] = []
    seen: set[Any] = set()
    for raw in values:
        try:
            val = _coerce_filter_for_iceberg_field(raw, field.field_type)
        except (TypeError, ValueError):
            continue
        if val not in seen:
            seen.add(val)
            coerced.append(val)
    if not coerced:
        return False, None
    return True, In(column, coerced)


def _build_timestamp_lt_filter(
    fields_by_name: Mapping[str, Any],
    column: str,
    naive_utc_iso: str,
) -> Any:
    """Build ``LessThan(column, ...)`` when *column* is a native Iceberg timestamp."""
    from pyiceberg.expressions import LessThan
    from pyiceberg.types import TimestampType, TimestamptzType

    field = fields_by_name.get(column)
    if field is None:
        return None
    if isinstance(field.field_type, TimestampType):
        return LessThan(column, naive_utc_iso)
    if isinstance(field.field_type, TimestamptzType):
        return LessThan(column, f"{naive_utc_iso}+00:00")
    return None


def _release_arrow_memory() -> None:
    """Ask PyArrow's memory pool to return unused arena pages between chunked scans."""
    try:
        import pyarrow as pa

        pa.default_memory_pool().release_unused()
    except Exception:
        pass


def _iter_projected_batches(
    pywriter: PyIcebergBronzeWriter,
    database: str,
    table: str,
    columns: Sequence[str],
    *,
    scope_filter: Optional[Mapping[str, Any]] = None,
    extra_filter_expr: Any = None,
    task_batch_size: int = _DEFAULT_TASK_BATCH_SIZE,
) -> Optional[Iterator[tuple[int, dict[str, list[Any]]]]]:
    """Stream projected *columns* in bounded file chunks to cap RSS on large tables.

    Returns ``None`` if the Iceberg table does not exist; otherwise returns an
    iterator yielding ``(row_count, col_data)`` one Arrow ``RecordBatch`` at a time.
    Bounded ``plan_files()`` chunking prevents PyIceberg's ``ThreadPoolExecutor.map``
    from eagerly buffering tens of thousands of Parquet files in RAM simultaneously.
    """
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import AlwaysTrue, And

    try:
        target = pywriter.load_table(database, table)
    except NoSuchTableError:
        return None

    fields_by_name = {field.name: field for field in target.schema().fields}
    coerced_filter: Optional[dict[str, Any]] = None
    if scope_filter:
        coerced_filter = {}
        for col, raw_val in scope_filter.items():
            field = fields_by_name.get(col)
            if field is None:
                return iter(())
            coerced_filter[col] = _coerce_filter_for_iceberg_field(
                raw_val, field.field_type
            )

    present_cols = tuple(dict.fromkeys(c for c in columns if c in fields_by_name))
    selected = present_cols if present_cols else (next(iter(fields_by_name)),)
    req_cols = tuple(columns)

    row_filter: Any = AlwaysTrue()
    if coerced_filter and extra_filter_expr is not None:
        row_filter = And(scope_filter_expression(coerced_filter), extra_filter_expr)
    elif coerced_filter:
        row_filter = scope_filter_expression(coerced_filter)
    elif extra_filter_expr is not None:
        row_filter = extra_filter_expr

    chunk_limit = max(1, int(task_batch_size))

    def _stream() -> Iterator[tuple[int, dict[str, list[Any]]]]:
        if (
            hasattr(target, "metadata")
            and hasattr(target, "io")
            and hasattr(target, "scan")
        ):
            from pyiceberg.io.pyarrow import ArrowScan

            scan = target.scan(row_filter=row_filter, selected_fields=selected)
            if hasattr(scan, "plan_files"):
                tasks_iter = iter(scan.plan_files())
                projected_schema = scan.projection()
                while True:
                    chunk = list(islice(tasks_iter, chunk_limit))
                    if not chunk:
                        break
                    arrow_scan = ArrowScan(
                        target.metadata,
                        target.io,
                        projected_schema,
                        scan.row_filter,
                        scan.case_sensitive,
                        scan.limit,
                    )
                    for batch in arrow_scan.to_record_batches(chunk):
                        n = batch.num_rows
                        if n == 0:
                            continue
                        if not present_cols:
                            yield n, {c: [None] * n for c in req_cols}
                        else:
                            batch_names = set(batch.schema.names)
                            yield n, {
                                col: (
                                    batch.column(col).to_pylist()
                                    if col in batch_names
                                    else [None] * n
                                )
                                for col in req_cols
                            }
                    del chunk, arrow_scan
                    _release_arrow_memory()
                return

        # Fallback for minimal mock catalogs without real PyIceberg metadata/plan_files.
        arrow_table = pywriter.scan_keys(
            database, table, selected, scope_filter=coerced_filter
        )
        n = arrow_table.num_rows
        if n == 0:
            return
        if not present_cols:
            yield n, {c: [None] * n for c in req_cols}
            return
        names = set(arrow_table.column_names)
        yield n, {
            col: arrow_table[col].to_pylist() if col in names else [None] * n
            for col in req_cols
        }

    return _stream()


def _scan_projected_columns(
    pywriter: PyIcebergBronzeWriter,
    database: str,
    table: str,
    columns: Sequence[str],
    *,
    scope_filter: Optional[Mapping[str, Any]] = None,
) -> Optional[tuple[int, dict[str, list[Any]]]]:
    """Collect streamed columns into one dict; kept for compatibility with callers."""
    batches = _iter_projected_batches(
        pywriter, database, table, columns, scope_filter=scope_filter
    )
    if batches is None:
        return None
    merged: dict[str, list[Any]] = {col: [] for col in columns}
    total = 0
    for count, cols in batches:
        total += count
        for col in columns:
            merged[col].extend(cols[col])
    return total, merged


def _schedule_partition_spec_info(target: Any) -> tuple[bool, Optional[int]]:
    """Return ``(can_dedup_per_partition, league_partition_index)`` for schedule scans.

    Deduplicating ``(league, season, game_id)`` per Iceberg partition is exact whenever
    every partition spec is an identity transform on a subset of ``{"league", "season"}``.
    """
    from pyiceberg.transforms import IdentityTransform

    metadata = getattr(target, "metadata", None)
    specs = getattr(metadata, "partition_specs", None) if metadata is not None else None
    if not specs or len(specs) != 1:
        return False, None
    spec = specs[0]
    if not spec.fields:
        return False, None
    id_to_name = {f.field_id: f.name for f in target.schema().fields}
    league_idx: Optional[int] = None
    for idx, pf in enumerate(spec.fields):
        src_name = id_to_name.get(pf.source_id)
        if not isinstance(pf.transform, IdentityTransform) or src_name not in {
            "league",
            "season",
        }:
            return False, None
        if src_name == "league":
            league_idx = idx
    return True, league_idx


def _iter_latest_schedule_records(
    pywriter: PyIcebergBronzeWriter,
    *,
    ss_only: bool,
    extra_columns: Sequence[str] = (),
    scope_filter: Optional[Mapping[str, Any]] = None,
    extra_filter_expr: Any = None,
    task_batch_size: int = _DEFAULT_TASK_BATCH_SIZE,
) -> Optional[Iterator[dict[str, Any]]]:
    """Stream deduplicated ``bronze.sofascore_schedule`` rows by ``(league, season, game_id)``.

    When ``bronze.sofascore_schedule`` is identity-partitioned on ``(league, season)``,
    ``FileScanTask``s are grouped by partition and flushed in bounded batches so peak
    working memory stays a few megabytes instead of holding millions of rows at once.
    """
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import AlwaysTrue, And

    base_cols = ("league", "season", "game_id", "_ingested_at")
    extra_tuple = tuple(extra_columns)
    all_cols = tuple(dict.fromkeys((*base_cols, *extra_tuple)))

    try:
        target = pywriter.load_table("bronze", "sofascore_schedule")
    except NoSuchTableError:
        return None

    def _consume_batch(
        best: dict[
            tuple[str, str, Optional[str]],
            tuple[tuple[int, float], Any, tuple[Any, ...]],
        ],
        row_count: int,
        cols: Mapping[str, list[Any]],
    ) -> None:
        leagues = cols["league"]
        seasons = cols["season"]
        game_ids = cols["game_id"]
        ingested = cols["_ingested_at"]
        extra_lists = tuple(cols[col] for col in extra_tuple)
        for idx in range(row_count):
            raw_lg = leagues[idx]
            raw_sn = seasons[idx]
            if _is_null_like(raw_lg) or _is_null_like(raw_sn):
                continue
            lg = str(raw_lg)
            if ss_only and not lg.startswith("SS-"):
                continue
            sn = str(raw_sn)
            gid = _normalize_id_str(game_ids[idx])
            key = (lg, sn, gid)
            ing_val = ingested[idx]
            sort_key = _ingested_sort_key(ing_val)
            prev = best.get(key)
            if prev is None or sort_key >= prev[0]:
                best[key] = (
                    sort_key,
                    ing_val,
                    tuple(el[idx] for el in extra_lists),
                )

    def _yield_best(
        best: dict[
            tuple[str, str, Optional[str]],
            tuple[tuple[int, float], Any, tuple[Any, ...]],
        ],
    ) -> Iterator[dict[str, Any]]:
        for (lg, sn, gid), (_sk, ing_val, extra_vals) in best.items():
            rec: dict[str, Any] = {
                "league": lg,
                "season": sn,
                "game_id": gid,
                "_ingested_at": ing_val,
            }
            for col, val in zip(extra_tuple, extra_vals):
                rec[col] = val
            yield rec

    can_part_dedup, league_part_idx = _schedule_partition_spec_info(target)
    if (
        can_part_dedup
        and hasattr(target, "metadata")
        and hasattr(target, "io")
        and hasattr(target, "scan")
    ):
        fields_by_name = {field.name: field for field in target.schema().fields}
        coerced_filter: Optional[dict[str, Any]] = None
        if scope_filter:
            coerced_filter = {}
            for col, raw_val in scope_filter.items():
                field = fields_by_name.get(col)
                if field is None:
                    return iter(())
                coerced_filter[col] = _coerce_filter_for_iceberg_field(
                    raw_val, field.field_type
                )
        present_cols = tuple(dict.fromkeys(c for c in all_cols if c in fields_by_name))
        selected = present_cols if present_cols else (next(iter(fields_by_name)),)

        row_filter: Any = AlwaysTrue()
        if coerced_filter and extra_filter_expr is not None:
            row_filter = And(scope_filter_expression(coerced_filter), extra_filter_expr)
        elif coerced_filter:
            row_filter = scope_filter_expression(coerced_filter)
        elif extra_filter_expr is not None:
            row_filter = extra_filter_expr

        scan = target.scan(row_filter=row_filter, selected_fields=selected)
        if hasattr(scan, "plan_files"):
            chunk_limit = max(1, int(task_batch_size))

            def _stream_by_partition() -> Iterator[dict[str, Any]]:
                from pyiceberg.io.pyarrow import ArrowScan

                by_part: dict[tuple[Any, ...], list[Any]] = defaultdict(list)
                for task in scan.plan_files():
                    part = task.file.partition
                    part_key = tuple(part[i] for i in range(len(part)))
                    if ss_only and league_part_idx is not None:
                        lg_val = part_key[league_part_idx]
                        if not isinstance(lg_val, str) or not lg_val.startswith("SS-"):
                            continue
                    by_part[part_key].append(task)

                projected_schema = scan.projection()

                def _flush_partition_group(tasks: list[Any]) -> Iterator[dict[str, Any]]:
                    best: dict[
                        tuple[str, str, Optional[str]],
                        tuple[tuple[int, float], Any, tuple[Any, ...]],
                    ] = {}
                    for start in range(0, len(tasks), chunk_limit):
                        sub_tasks = tasks[start : start + chunk_limit]
                        arrow_scan = ArrowScan(
                            target.metadata,
                            target.io,
                            projected_schema,
                            scan.row_filter,
                            scan.case_sensitive,
                            scan.limit,
                        )
                        for batch in arrow_scan.to_record_batches(sub_tasks):
                            n = batch.num_rows
                            if n == 0:
                                continue
                            if not present_cols:
                                cols = {c: [None] * n for c in all_cols}
                            else:
                                batch_names = set(batch.schema.names)
                                cols = {
                                    col: (
                                        batch.column(col).to_pylist()
                                        if col in batch_names
                                        else [None] * n
                                    )
                                    for col in all_cols
                                }
                            _consume_batch(best, n, cols)
                    yield from _yield_best(best)
                    best.clear()
                    _release_arrow_memory()

                pending_tasks: list[Any] = []
                for part_key in list(by_part.keys()):
                    part_tasks = by_part.pop(part_key)
                    if pending_tasks and len(pending_tasks) + len(part_tasks) > chunk_limit:
                        yield from _flush_partition_group(pending_tasks)
                        pending_tasks = []
                    if len(part_tasks) >= chunk_limit:
                        yield from _flush_partition_group(part_tasks)
                    else:
                        pending_tasks.extend(part_tasks)
                if pending_tasks:
                    yield from _flush_partition_group(pending_tasks)

            return _stream_by_partition()

    batches = _iter_projected_batches(
        pywriter,
        "bronze",
        "sofascore_schedule",
        all_cols,
        scope_filter=scope_filter,
        extra_filter_expr=extra_filter_expr,
        task_batch_size=task_batch_size,
    )
    if batches is None:
        return None

    def _stream_global() -> Iterator[dict[str, Any]]:
        best: dict[
            tuple[str, str, Optional[str]],
            tuple[tuple[int, float], Any, tuple[Any, ...]],
        ] = {}
        for row_count, cols in batches:
            _consume_batch(best, row_count, cols)
        yield from _yield_best(best)
        best.clear()

    return _stream_global()


def _latest_schedule_records(
    pywriter: PyIcebergBronzeWriter,
    *,
    ss_only: bool,
    extra_columns: Sequence[str] = (),
    scope_filter: Optional[Mapping[str, Any]] = None,
) -> Optional[list[dict[str, Any]]]:
    """Materialized wrapper around ``_iter_latest_schedule_records``."""
    stream = _iter_latest_schedule_records(
        pywriter,
        ss_only=ss_only,
        extra_columns=extra_columns,
        scope_filter=scope_filter,
    )
    return None if stream is None else list(stream)


def read_schedule_sweep_state(
    window_hours: int,
    *,
    seasons: Collection[str],
    grace_hours: int = 6,
    recent_days: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> tuple[
    dict[tuple[str, str], Optional[int]],
    set[tuple[str, str]],
    set[tuple[str, str]],
    dict[tuple[str, str], Optional[int]],
    dict[tuple[str, str], Optional[int]],
]:
    """Compute ``(known, due, played, overdue, recent_debt)`` in a single schedule pass."""
    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    allowed_seasons = {str(s) for s in seasons}
    records = _iter_latest_schedule_records(
        writer,
        ss_only=True,
        extra_columns=("status_type", "start_timestamp"),
    )
    if records is None:
        return {}, set(), set(), {}, {}

    grace_cutoff = now - float(grace_hours) * 3600.0
    due_low = now - float(int(window_hours)) * 3600.0
    due_high = now + 6.0 * 3600.0
    recent_cutoff = (
        now - float(recent_days) * 86400.0 if recent_days is not None else None
    )

    newest_by_part: dict[tuple[str, str], Optional[float]] = {}
    owed_by_part: dict[tuple[str, str], int] = defaultdict(int)
    seen_parts: set[tuple[str, str]] = set()
    due: set[tuple[str, str]] = set()
    oldest_overdue: dict[tuple[str, str], float] = {}
    oldest_recent: dict[tuple[str, str], float] = {}

    for rec in records:
        lg = rec["league"]
        sn = rec["season"]
        part = (lg, sn)
        seen_parts.add(part)
        newest_by_part.setdefault(part, None)

        raw_status = rec["status_type"]
        status = "unknown" if _is_null_like(raw_status) else str(raw_status)
        start_ts = _normalize_float(rec["start_timestamp"])

        if status == "finished" and start_ts is not None:
            prev_newest = newest_by_part[part]
            if prev_newest is None or start_ts > prev_newest:
                newest_by_part[part] = start_ts

        if (
            start_ts is None or start_ts < grace_cutoff
        ) and status not in _UNPLAYED_OWED_EXCLUDED:
            owed_by_part[part] += 1

        if start_ts is not None and due_low <= start_ts <= due_high:
            due.add(part)

        if (
            allowed_seasons
            and sn in allowed_seasons
            and start_ts is not None
            and start_ts < grace_cutoff
            and status != "finished"
            and status not in _UNPLAYED_OWED_EXCLUDED
        ):
            prev_ov = oldest_overdue.get(part)
            if prev_ov is None or start_ts < prev_ov:
                oldest_overdue[part] = start_ts
            if recent_cutoff is None or start_ts >= recent_cutoff:
                prev_rc = oldest_recent.get(part)
                if prev_rc is None or start_ts < prev_rc:
                    oldest_recent[part] = start_ts

    known: dict[tuple[str, str], Optional[int]] = {}
    played: set[tuple[str, str]] = set()
    for part in seen_parts:
        newest = newest_by_part.get(part)
        owed = owed_by_part.get(part, 0)
        if newest is not None or owed > 0:
            played.add(part)
            known[part] = int(newest) if newest is not None else None

    overdue = {part: int(ts) for part, ts in oldest_overdue.items()}
    recent_debt = (
        {part: int(ts) for part, ts in oldest_recent.items()}
        if overdue
        else {}
    )
    return known, due, played, overdue, recent_debt


def read_schedule_sweep_partitions(
    window_hours: int,
    *,
    grace_hours: int = 6,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> tuple[
    dict[tuple[str, str], Optional[int]],
    set[tuple[str, str]],
    set[tuple[str, str]],
]:
    """Return ``(known, due, played)`` partitions of ``bronze.sofascore_schedule``."""
    known, due, played, _overdue, _recent = read_schedule_sweep_state(
        window_hours,
        seasons=(),
        grace_hours=grace_hours,
        pywriter=pywriter,
        now_ts=now_ts,
    )
    return known, due, played


def read_overdue_schedule_partitions(
    *,
    seasons: Collection[str],
    grace_hours: int = 6,
    recent_days: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> dict[tuple[str, str], Optional[int]]:
    """Return ``(league, season) -> oldest_start_ts`` for overdue non-terminal games."""
    from pyiceberg.exceptions import NoSuchTableError

    writer = _resolve_writer(pywriter)
    allowed_seasons = {str(s) for s in seasons}
    if not allowed_seasons:
        return {}
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()

    season_filter: Any = None
    try:
        sched_target = writer.load_table("bronze", "sofascore_schedule")
    except NoSuchTableError:
        return {}
    sched_fields = {f.name: f for f in sched_target.schema().fields}
    ok_sn, sn_expr = _build_in_filter(sched_fields, "season", allowed_seasons)
    if not ok_sn:
        return {}
    season_filter = sn_expr

    records = _iter_latest_schedule_records(
        writer,
        ss_only=True,
        extra_columns=("status_type", "start_timestamp"),
        extra_filter_expr=season_filter,
    )
    if records is None:
        return {}

    grace_cutoff = now - float(grace_hours) * 3600.0
    recent_cutoff = (
        now - float(recent_days) * 86400.0 if recent_days is not None else None
    )

    oldest_by_part: dict[tuple[str, str], float] = {}
    for rec in records:
        sn = rec["season"]
        if sn not in allowed_seasons:
            continue
        start_ts = _normalize_float(rec["start_timestamp"])
        if start_ts is None or start_ts >= grace_cutoff:
            continue
        if recent_cutoff is not None and start_ts < recent_cutoff:
            continue
        raw_status = rec["status_type"]
        status = "unknown" if _is_null_like(raw_status) else str(raw_status)
        if status == "finished" or status in _UNPLAYED_OWED_EXCLUDED:
            continue
        part = (rec["league"], sn)
        prev = oldest_by_part.get(part)
        if prev is None or start_ts < prev:
            oldest_by_part[part] = start_ts

    return {part: int(ts) for part, ts in oldest_by_part.items()}


def read_pending_refresh_partitions(
    *,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> list[tuple[str, str, int, Optional[int], int, int, Optional[int]]]:
    """Return refresh census rows ``(league, season, pending, min_open, open_cnt, sid, max_overdue)``."""
    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()

    records = _iter_latest_schedule_records(
        writer,
        ss_only=True,
        extra_columns=(
            "season_id",
            "status_type",
            "start_timestamp",
            "changes_change_timestamp",
        ),
    )
    if records is None:
        return []

    completed: set[tuple[str, str, str]] = set()
    status_batches = _iter_projected_batches(
        writer,
        "bronze",
        "sofascore_match_capture_status",
        ("league", "season", "match_id", "capture_complete"),
        scope_filter={"capture_complete": True},
    )
    if status_batches is not None:
        for s_count, s_cols in status_batches:
            for idx in range(s_count):
                if s_cols["capture_complete"][idx] is not True:
                    continue
                lg = s_cols["league"][idx]
                sn = s_cols["season"][idx]
                mid = _normalize_id_str(s_cols["match_id"][idx])
                if not _is_null_like(lg) and not _is_null_like(sn) and mid is not None:
                    completed.add((str(lg), str(sn), mid))

    mismatched: set[tuple[str, str, str]] = set()
    rejected_batches = _iter_projected_batches(
        writer,
        "bronze",
        "sofascore_rejected_rows",
        ("league", "season", "reason_code", "natural_key"),
        scope_filter={"reason_code": "season_mismatch"},
    )
    if rejected_batches is not None:
        for r_count, r_cols in rejected_batches:
            for idx in range(r_count):
                if r_cols["reason_code"][idx] != "season_mismatch":
                    continue
                lg = r_cols["league"][idx]
                sn = r_cols["season"][idx]
                nk = r_cols["natural_key"][idx]
                if not _is_null_like(lg) and not _is_null_like(sn) and not _is_null_like(nk):
                    mismatched.add((str(lg), str(sn), str(nk)))

    grouped_deadlines: dict[tuple[str, str, int], list[Optional[int]]] = defaultdict(list)
    seen_distinct: set[tuple[str, str, str, int, Optional[int]]] = set()

    for rec in records:
        if rec["status_type"] != "finished":
            continue
        gid = rec["game_id"]
        sid = _normalize_exact_int(rec["season_id"])
        if gid is None or sid is None:
            continue
        lg = rec["league"]
        sn = rec["season"]
        if (lg, sn, gid) in completed:
            continue
        if (lg, sn, f"{sid}|{gid}") in mismatched:
            continue

        start_ts = _normalize_float(rec["start_timestamp"])
        change_ts = _normalize_float(rec["changes_change_timestamp"])
        dl = match_deadline(start_ts, change_ts)
        row_key = (lg, sn, gid, sid, dl)
        if row_key in seen_distinct:
            continue
        seen_distinct.add(row_key)
        grouped_deadlines[(lg, sn, sid)].append(dl)

    out: list[tuple[str, str, int, Optional[int], int, int, Optional[int]]] = []
    for (lg, sn, sid), deadlines in grouped_deadlines.items():
        open_dls = [dl for dl in deadlines if dl is not None and dl >= now]
        overdue_dls = [dl for dl in deadlines if dl is not None and dl < now]
        out.append(
            (
                lg,
                sn,
                len(deadlines),
                int(min(open_dls)) if open_dls else None,
                len(open_dls),
                int(sid),
                int(max(overdue_dls)) if overdue_dls else None,
            )
        )
    return out


def read_season_fields_census(
    *,
    window_hours: int,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> list[tuple[str, str, Any]]:
    """Return ``(league, season, last_ingested)`` for ongoing schedule partitions."""
    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    records = _iter_latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=("start_timestamp",),
    )
    if records is None:
        return []

    low = now - float(int(window_hours)) * 3600.0
    high = now + 6.0 * 3600.0
    ongoing: set[tuple[str, str]] = set()
    for rec in records:
        start_ts = _normalize_float(rec["start_timestamp"])
        if start_ts is not None and low <= start_ts <= high:
            ongoing.add((rec["league"], rec["season"]))

    if not ongoing:
        return []

    table_age: dict[tuple[str, str], tuple[tuple[int, float], Any]] = {}
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import And

    lt_filter: Any = None
    lt_can_match = True
    try:
        lt_target = writer.load_table("bronze", "sofascore_league_table")
    except NoSuchTableError:
        lt_target = None

    if lt_target is not None:
        lt_fields = {f.name: f for f in lt_target.schema().fields}
        ok_lg, lg_expr = _build_in_filter(
            lt_fields, "league", {lg for lg, _sn in ongoing}
        )
        ok_sn, sn_expr = _build_in_filter(
            lt_fields, "season", {sn for _lg, sn in ongoing}
        )
        if not ok_lg or not ok_sn:
            lt_can_match = False
        else:
            lt_filter = And(lg_expr, sn_expr)

    if lt_target is not None and lt_can_match:
        lt_batches = _iter_projected_batches(
            writer,
            "bronze",
            "sofascore_league_table",
            ("league", "season", "_ingested_at"),
            extra_filter_expr=lt_filter,
        )
        if lt_batches is not None:
            for lt_count, lt_cols in lt_batches:
                for idx in range(lt_count):
                    lg = lt_cols["league"][idx]
                    sn = lt_cols["season"][idx]
                    ing = lt_cols["_ingested_at"][idx]
                    if _is_null_like(lg) or _is_null_like(sn) or _is_null_like(ing):
                        continue
                    part = (str(lg), str(sn))
                    if part not in ongoing:
                        continue
                    sk = _ingested_sort_key(ing)
                    prev = table_age.get(part)
                    if prev is None or sk > prev[0]:
                        table_age[part] = (sk, ing)

    return [
        (lg, sn, table_age[(lg, sn)][1] if (lg, sn) in table_age else None)
        for lg, sn in sorted(ongoing)
    ]


def read_history_inventory_rows(
    *,
    aliases_map: Mapping[str, int],
    saved_cohort: Sequence[tuple[int, int, str, str]] = (),
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> tuple[list[tuple[int, int, int, int, int]], list[tuple[Any, ...]]]:
    """Compute ``(scope_rows, july_rows)`` for ``history_inventory.from_rows`` via PyIceberg."""
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import And

    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()

    # 1. Identify July 2026 cohort FIRST so manifest and capture_status scans only retain
    #    secondary lookup maps for July targets instead of all ~880k historical matches.
    july_targets: set[tuple[Optional[int], str, str]] = {
        (int(tid), str(season), str(mid)) for tid, _sid, mid, season in saved_cohort
    }

    # Exact mathematical pushdown: any row with _ingested_at >= 2026-08-01 cannot
    # pull min(_ingested_at) into July 2026 [2026-07-01, 2026-08-01).
    try:
        stats_target = writer.load_table("bronze", "sofascore_match_stats")
    except NoSuchTableError:
        stats_target = None

    if stats_target is not None:
        stats_fields = {f.name: f for f in stats_target.schema().fields}
        stats_filter = _build_timestamp_lt_filter(
            stats_fields, "_ingested_at", "2026-08-01T00:00:00"
        )
        stats_batches = _iter_projected_batches(
            writer,
            "bronze",
            "sofascore_match_stats",
            ("league", "season", "match_id", "_ingested_at"),
            extra_filter_expr=stats_filter,
        )
        if stats_batches is not None:
            first_ingested: dict[tuple[str, str, str], datetime] = {}
            for st_count, st_cols in stats_batches:
                for idx in range(st_count):
                    raw_lg = st_cols["league"][idx]
                    raw_sn = st_cols["season"][idx]
                    mid = _normalize_id_str(st_cols["match_id"][idx])
                    dt = _to_naive_utc(st_cols["_ingested_at"][idx])
                    if _is_null_like(raw_lg) or _is_null_like(raw_sn) or mid is None or dt is None:
                        continue
                    key = (str(raw_lg), str(raw_sn), mid)
                    prev_dt = first_ingested.get(key)
                    if prev_dt is None or dt < prev_dt:
                        first_ingested[key] = dt

            july_start = datetime(2026, 7, 1, 0, 0, 0)
            july_end = datetime(2026, 8, 1, 0, 0, 0)
            for (lg, sn, mid), dt in first_ingested.items():
                if july_start <= dt < july_end:
                    july_targets.add((aliases_map.get(lg), sn, mid))
            del first_ingested

    july_tid_mids: set[tuple[int, str]] = {
        (tid, mid) for tid, _sn, mid in july_targets if tid is not None
    }

    # 2. Pack both terminal (bits 0..4) and raw-present (bits 5..9) endpoint presence
    #    into a single small Python int per (tid, sid, mid) to avoid millions of sets.
    ep_masks: dict[tuple[int, int, str], int] = {}
    manifest_batches = _iter_projected_batches(
        writer,
        "ops",
        "sofascore_capture_manifest",
        (
            "source_tournament_id",
            "source_season_id",
            "target_type",
            "target_id",
            "endpoint",
            "freshness_key",
            "status",
            "raw_blob_key",
        ),
        scope_filter={"target_type": "event", "freshness_key": "final"},
    )
    if manifest_batches is not None:
        for m_count, m_cols in manifest_batches:
            t_types = m_cols["target_type"]
            f_keys = m_cols["freshness_key"]
            endpoints = m_cols["endpoint"]
            tids = m_cols["source_tournament_id"]
            sids = m_cols["source_season_id"]
            mids = m_cols["target_id"]
            statuses = m_cols["status"]
            blobs = m_cols["raw_blob_key"]
            for idx in range(m_count):
                if t_types[idx] != "event" or f_keys[idx] != "final":
                    continue
                bit = _HISTORY_ENDPOINT_BIT.get(endpoints[idx])
                if bit is None:
                    continue
                tid = _normalize_exact_int(tids[idx])
                sid = _normalize_exact_int(sids[idx])
                mid = _normalize_id_str(mids[idx])
                if tid is None or sid is None or mid is None:
                    continue
                st = statuses[idx]
                blob = blobs[idx]
                delta = 0
                if st in _HISTORY_TERMINAL:
                    delta |= bit
                if (not _is_null_like(blob) and str(blob).strip() != "") or st == "not_supported":
                    delta |= bit << 5
                if delta:
                    triple = (tid, sid, mid)
                    ep_masks[triple] = ep_masks.get(triple, 0) | delta

    terminal_triples: set[tuple[int, int, str]] = set()
    term_sids_by_tid_mid: dict[tuple[int, str], set[int]] = defaultdict(set)
    raw_sids_by_tid_mid: dict[tuple[int, str], set[int]] = defaultdict(set)
    for (tid, sid, mid), mask in ep_masks.items():
        is_term = (mask & _HISTORY_ALL_ENDPOINTS_MASK) == _HISTORY_ALL_ENDPOINTS_MASK
        if is_term:
            terminal_triples.add((tid, sid, mid))
        if july_tid_mids and (tid, mid) in july_tid_mids:
            if is_term:
                term_sids_by_tid_mid[(tid, mid)].add(sid)
            if ((mask >> 5) & _HISTORY_ALL_ENDPOINTS_MASK) == _HISTORY_ALL_ENDPOINTS_MASK:
                raw_sids_by_tid_mid[(tid, mid)].add(sid)
    del ep_masks

    # 3. Stream published match_capture_status; keep alias lookup only for July targets.
    published: set[tuple[str, str, str]] = set()
    published_aliases: set[tuple[int, str, str]] = set()
    pub_batches = _iter_projected_batches(
        writer,
        "bronze",
        "sofascore_match_capture_status",
        ("league", "season", "match_id", "capture_complete"),
        scope_filter={"capture_complete": True},
    )
    if pub_batches is not None:
        for p_count, p_cols in pub_batches:
            for idx in range(p_count):
                if p_cols["capture_complete"][idx] is not True:
                    continue
                raw_lg = p_cols["league"][idx]
                raw_sn = p_cols["season"][idx]
                mid = _normalize_id_str(p_cols["match_id"][idx])
                if _is_null_like(raw_lg) or _is_null_like(raw_sn) or mid is None:
                    continue
                lg = str(raw_lg)
                sn = str(raw_sn)
                published.add((lg, sn, mid))
                if july_targets:
                    alias_tid = aliases_map.get(lg)
                    if alias_tid is not None and (alias_tid, sn, mid) in july_targets:
                        published_aliases.add((alias_tid, sn, mid))

    # 4. Stream deduplicated schedule partition-by-partition.
    sched_records = _iter_latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=("season_id", "status_type", "start_timestamp"),
    )
    finished_by_pair: dict[tuple[int, int], set[str]] = defaultdict(set)
    closed_by_pair: dict[tuple[int, int], set[str]] = defaultdict(set)
    future_by_pair: dict[tuple[int, int], int] = defaultdict(int)
    seen_pairs: set[tuple[int, int]] = set()

    if sched_records is not None:
        for rec in sched_records:
            lg = rec["league"]
            tid = aliases_map.get(lg)
            if tid is None:
                continue
            sid = _normalize_exact_int(rec["season_id"])
            if sid is None:
                continue
            pair = (tid, sid)
            seen_pairs.add(pair)

            raw_status = rec["status_type"]
            status = None if _is_null_like(raw_status) else str(raw_status)
            gid = rec["game_id"]
            sn = rec["season"]

            if status == "finished" and gid is not None:
                finished_by_pair[pair].add(gid)
                if (lg, sn, gid) in published and (tid, sid, gid) in terminal_triples:
                    closed_by_pair[pair].add(gid)

            start_ts = _normalize_float(rec["start_timestamp"])
            if (
                status is not None
                and status not in _HISTORY_DONE_STATUSES
                and (
                    (start_ts is not None and start_ts >= now)
                    or status in _HISTORY_LIVE_STATUSES
                )
            ):
                future_by_pair[pair] += 1

    scope_rows = [
        (
            tid,
            sid,
            len(finished_by_pair[pair]),
            len(closed_by_pair[pair]),
            future_by_pair[pair],
        )
        for pair in sorted(seen_pairs)
        for tid, sid in (pair,)
    ]
    del finished_by_pair, closed_by_pair, future_by_pair, seen_pairs
    del published, terminal_triples

    # 5. Resolve July cohort event presence using partition-pruned events scan.
    july_rows: list[tuple[Any, ...]] = []
    if july_targets:
        events_aliases: set[tuple[int, str, str]] = set()
        target_tids = {tid for tid, _sn, _mid in july_targets if tid is not None}
        target_leagues = {
            lg for lg, mapped_tid in aliases_map.items() if mapped_tid in target_tids
        }
        target_seasons = {sn for tid, sn, _mid in july_targets if tid is not None}

        if target_leagues and target_seasons:
            try:
                ev_target = writer.load_table("bronze", "sofascore_events")
            except NoSuchTableError:
                ev_target = None

            if ev_target is not None:
                ev_fields = {f.name: f for f in ev_target.schema().fields}
                ok_lg, lg_expr = _build_in_filter(ev_fields, "league", target_leagues)
                ok_sn, sn_expr = _build_in_filter(ev_fields, "season", target_seasons)
                if ok_lg and ok_sn:
                    ev_batches = _iter_projected_batches(
                        writer,
                        "bronze",
                        "sofascore_events",
                        ("league", "season", "match_id"),
                        extra_filter_expr=And(lg_expr, sn_expr),
                    )
                    if ev_batches is not None:
                        for ev_count, ev_cols in ev_batches:
                            for idx in range(ev_count):
                                raw_lg = ev_cols["league"][idx]
                                raw_sn = ev_cols["season"][idx]
                                mid = _normalize_id_str(ev_cols["match_id"][idx])
                                if _is_null_like(raw_lg) or _is_null_like(raw_sn) or mid is None:
                                    continue
                                alias_tid = aliases_map.get(str(raw_lg))
                                if alias_tid is not None:
                                    events_aliases.add((alias_tid, str(raw_sn), mid))

        for tid, sn, mid in sorted(
            july_targets, key=lambda item: (-1 if item[0] is None else item[0], item[1], item[2])
        ):
            has_event = tid is not None and (tid, sn, mid) in events_aliases
            is_pub = tid is not None and (tid, sn, mid) in published_aliases
            raw_sids = sorted(raw_sids_by_tid_mid.get((tid, mid), ())) if tid is not None else []
            term_sids = sorted(term_sids_by_tid_mid.get((tid, mid), ())) if tid is not None else []
            if not raw_sids and not term_sids:
                july_rows.append((tid, sn, mid, has_event, is_pub, None, None))
            else:
                for r_sid, t_sid in zip_longest(raw_sids, term_sids, fillvalue=None):
                    july_rows.append((tid, sn, mid, has_event, is_pub, r_sid, t_sid))

    return scope_rows, july_rows


def read_finished_schedule_matches(
    league: str,
    season: str,
    *,
    source_season_id: Optional[int] = None,
    limit: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> tuple[list[str], dict[str, Optional[int]]]:
    """Read finished match IDs (ordered by ``max(start_timestamp) DESC NULLS LAST``) and deadlines."""
    writer = _resolve_writer(pywriter)
    records = _iter_latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=(
            "season_id",
            "status_type",
            "start_timestamp",
            "changes_change_timestamp",
        ),
        scope_filter={"league": str(league), "season": str(season)},
    )
    if records is None:
        return [], {}

    expected_sid = int(source_season_id) if source_season_id is not None else None
    max_start_by_gid: dict[str, Optional[float]] = {}
    deadlines: dict[str, Optional[int]] = {}

    for rec in records:
        if rec["status_type"] != "finished":
            continue
        gid = rec["game_id"]
        if gid is None:
            continue
        if expected_sid is not None:
            row_sid = _normalize_exact_int(rec["season_id"])
            if row_sid != expected_sid:
                continue

        start_ts = _normalize_float(rec["start_timestamp"])
        change_ts = _normalize_float(rec["changes_change_timestamp"])
        if gid not in max_start_by_gid:
            max_start_by_gid[gid] = start_ts
        elif start_ts is not None:
            prev_ts = max_start_by_gid[gid]
            if prev_ts is None or start_ts > prev_ts:
                max_start_by_gid[gid] = start_ts

        dl = match_deadline(start_ts, change_ts)
        prev_dl = deadlines.get(gid)
        if gid not in deadlines or prev_dl is None or (dl is not None and dl < prev_dl):
            deadlines[gid] = dl

    ordered = sorted(
        max_start_by_gid.keys(),
        key=lambda gid: (
            max_start_by_gid[gid] is not None,
            max_start_by_gid[gid] if max_start_by_gid[gid] is not None else float("-inf"),
            _normalize_exact_int(gid) or 0,
        ),
        reverse=True,
    )
    if limit:
        ordered = ordered[: int(limit)]
    return ordered, deadlines


def read_schedule_is_pending(
    league: str,
    season: str,
    *,
    grace_hours: int = 6,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> bool:
    """True when the partition has schedule rows and zero overdue unplayed matches."""
    writer = _resolve_writer(pywriter)
    records = _iter_latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=("status_type", "start_timestamp"),
        scope_filter={"league": str(league), "season": str(season)},
    )
    if records is None:
        return False

    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    cutoff = now - float(grace_hours) * 3600.0
    has_any = False
    for rec in records:
        has_any = True
        raw_status = rec["status_type"]
        status = "unknown" if _is_null_like(raw_status) else str(raw_status)
        if status in _SCHEDULE_PENDING_TERMINAL:
            continue
        start_ts = _normalize_float(rec["start_timestamp"])
        if start_ts is None or start_ts < cutoff:
            return False
    return has_any


def read_published_capture_status_ids(
    league: str,
    season: str,
    match_ids: Collection[str],
    *,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> set[str]:
    """Return subset of *match_ids* with ``capture_complete = True`` in Bronze."""
    wanted = {str(mid) for mid in match_ids}
    if not wanted:
        return set()
    writer = _resolve_writer(pywriter)
    batches = _iter_projected_batches(
        writer,
        "bronze",
        "sofascore_match_capture_status",
        ("match_id", "capture_complete"),
        scope_filter={
            "league": str(league),
            "season": str(season),
            "capture_complete": True,
        },
    )
    if batches is None:
        return set()
    published: set[str] = set()
    for count, cols in batches:
        for idx in range(count):
            if cols["capture_complete"][idx] is not True:
                continue
            mid = _normalize_id_str(cols["match_id"][idx])
            if mid is not None and mid in wanted:
                published.add(mid)
    return published


def read_observed_player_ids(
    league: str,
    season: str,
    *,
    limit: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> list[str]:
    """Resolve distinct participant player IDs across match Bronze tables via PyIceberg."""
    from pyiceberg.exceptions import NoSuchTableError

    writer = _resolve_writer(pywriter)
    player_ids: set[str] = set()
    found_any_table = False
    partition_filter = {"league": str(league), "season": str(season)}

    for table_name in _PLAYER_SOURCE_TABLES:
        try:
            target = writer.load_table("bronze", table_name)
        except NoSuchTableError:
            continue
        field_names = {field.name for field in target.schema().fields}
        if "player_id" not in field_names:
            continue
        found_any_table = True
        batches = _iter_projected_batches(
            writer,
            "bronze",
            table_name,
            ("player_id",),
            scope_filter=partition_filter,
        )
        if batches is None:
            continue
        for _count, cols in batches:
            for raw_pid in cols["player_id"]:
                pid = _normalize_id_str(raw_pid)
                if pid is not None:
                    player_ids.add(pid)

    try:
        inc_target = writer.load_table("bronze", "sofascore_incidents")
    except NoSuchTableError:
        inc_target = None

    if inc_target is not None:
        inc_fields = {field.name for field in inc_target.schema().fields}
        present_inc_cols = tuple(
            col for col in _INCIDENT_PLAYER_COLUMNS if col in inc_fields
        )
        if present_inc_cols:
            found_any_table = True
            batches = _iter_projected_batches(
                writer,
                "bronze",
                "sofascore_incidents",
                present_inc_cols,
                scope_filter=partition_filter,
            )
            if batches is not None:
                for _count, cols in batches:
                    for col in present_inc_cols:
                        for raw_pid in cols[col]:
                            pid = _normalize_id_str(raw_pid)
                            if pid is not None:
                                player_ids.add(pid)

    if not found_any_table:
        logger.warning("No SofaScore match-player Bronze tables exist yet")
        return []

    ordered = sorted(player_ids)
    if limit:
        ordered = ordered[: int(limit)]
    return ordered


def record_sofascore_traffic_pyiceberg(
    summary: Mapping[str, Any],
    *,
    dag_run_id: str = "",
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> bool:
    """Persist one passive residential-traffic row to ``ops.proxy_traffic_runs`` via PyIceberg."""
    MIB = 1024 * 1024
    try:
        raw_provider = summary.get("provider_metered_bytes")
        provider_bytes: Optional[int] = None
        if raw_provider is not None and not isinstance(raw_provider, bool):
            parsed_provider = int(raw_provider)
            if parsed_provider >= 0:
                provider_bytes = parsed_provider

        raw_total_mb = summary.get("total_mb")
        has_decoded = (
            bool(summary.get("telemetry_available", raw_total_mb is not None))
            and raw_total_mb is not None
        )
        if has_decoded:
            total_mb = float(raw_total_mb)
        elif provider_bytes is not None:
            total_mb = round(provider_bytes / MIB, 4)
        else:
            raise ValueError("decoded proxy traffic telemetry is unavailable")

        decoded_bytes = summary.get("decoded_response_body_bytes")
        decoded_mb = summary.get("decoded_response_body_mb")
        wire_mb = summary.get("wire_mb")
        estimated_wire_mb = summary.get("estimated_wire_response_mb")
        failures = int(summary.get("failures") or 0)
        top = summary.get("top_domains") or []
        top_str = ", ".join(
            f"{d.get('host')}={d.get('mb')}" for d in top if isinstance(d, Mapping) and d.get("host")
        )
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        run_date = now.date()

        row = {
            "run_ts": now,
            "run_date": run_date,
            "source": str(summary.get("source") or "sofascore"),
            "dag_run_id": str(dag_run_id),
            "total_mb": total_mb,
            "top_domains": top_str,
            "entity": str(summary.get("entity") or ""),
            "run_key": str(summary.get("run_key") or ""),
            "gateway_id": str(summary.get("gateway_id") or ""),
            "request_count": int(summary.get("requests") or 0),
            "retry_count": int(summary.get("retries") or 0),
            "failure_count": failures,
            "failed_attempt_count": int(summary.get("failed_attempts") or failures),
            "decoded_response_body_bytes": int(decoded_bytes) if decoded_bytes is not None else None,
            "decoded_response_body_mb": float(decoded_mb) if decoded_mb is not None else None,
            "wire_mb": float(wire_mb) if wire_mb is not None else None,
            "estimated_wire_response_mb": float(estimated_wire_mb) if estimated_wire_mb is not None else None,
            "provider_metered_bytes": provider_bytes,
        }

        writer = _resolve_writer(pywriter)
        if getattr(writer, "_catalog_factory", None) is None:
            _pyiceberg_s3_properties(os.environ)
        _ensure_and_evolve_pyiceberg_table(
            writer,
            "ops",
            "proxy_traffic_runs",
            _PROXY_TRAFFIC_ARROW_SCHEMA,
            ("run_date",),
        )
        writer.commit_batch(
            [row],
            WriteSpec(
                database="ops",
                table="proxy_traffic_runs",
                mode="append",
                natural_key=(),
                scope_filter={"run_date": run_date},
                source="sofascore",
            ),
        )
        logger.info(
            "PROXY_TRAFFIC persisted via PyIceberg source=%s total=%.2f MB run=%s",
            row["source"],
            total_mb,
            dag_run_id or "?",
        )
        return True
    except Exception as exc:  # noqa: BLE001 — telemetry must never fail an ingest
        logger.warning(
            "proxy_traffic: PyIceberg record_traffic_run skipped (non-fatal): %s", exc
        )
        return False


def _is_contiguous_league_season_schedule(target: Any) -> bool:
    """True only when ``_iter_latest_schedule_records`` streams one ``(league, season)`` at a time."""
    from pyiceberg.transforms import IdentityTransform

    can_dedup, _ = _schedule_partition_spec_info(target)
    if not can_dedup or not hasattr(target, "io"):
        return False
    specs = getattr(getattr(target, "metadata", None), "partition_specs", None)
    if not specs or len(specs) != 1:
        return False
    id_to_name = {f.field_id: f.name for f in target.schema().fields}
    field_names = {
        id_to_name.get(pf.source_id)
        for pf in specs[0].fields
        if isinstance(pf.transform, IdentityTransform)
    }
    if field_names != {"league", "season"}:
        return False
    return callable(getattr(target.scan(), "plan_files", None))


def _extract_rejected_match_id(
    league: str,
    season: str,
    natural_key: str,
    row_json: Any,
) -> Optional[str]:
    """Extract canonical ``match_id`` from a match-phase rejected row without over-tokenizing."""
    if not _is_null_like(row_json):
        try:
            payload = json.loads(str(row_json))
        except (TypeError, ValueError):
            payload = None
        if isinstance(payload, Mapping):
            raw_mid = payload.get("match_id")
            if raw_mid is None:
                raw_mid = payload.get("game_id")
            mid = _normalize_id_str(raw_mid)
            if mid is not None:
                return mid
    parts = [part.strip() for part in natural_key.split("|")]
    if len(parts) >= 3 and parts[0] == league and parts[1] == season and parts[2].isdigit():
        return parts[2]
    if parts and parts[0].isdigit():
        return parts[0]
    return None


def _rejected_match_ids(
    writer: PyIcebergBronzeWriter,
) -> tuple[set[tuple[str, str, str]], set[tuple[str, str, str]]]:
    """Return ``(season_mismatch_keys, rejected_match_keys)`` from ``bronze.sofascore_rejected_rows``."""
    from pyiceberg.exceptions import NoSuchTableError

    season_mismatch: set[tuple[str, str, str]] = set()
    rejected_matches: set[tuple[str, str, str]] = set()
    try:
        rej_target = writer.load_table("bronze", "sofascore_rejected_rows")
    except NoSuchTableError:
        return season_mismatch, rejected_matches
    available_cols = {f.name for f in rej_target.schema().fields}
    want_cols = [
        col
        for col in ("league", "season", "phase", "reason_code", "natural_key", "row_json")
        if col in available_cols
    ]
    if not {"league", "season", "reason_code", "natural_key"}.issubset(available_cols):
        return season_mismatch, rejected_matches
    rejected_batches = _iter_projected_batches(
        writer,
        "bronze",
        "sofascore_rejected_rows",
        tuple(want_cols),
    )
    if rejected_batches is None:
        return season_mismatch, rejected_matches
    has_phase = "phase" in available_cols
    has_row_json = "row_json" in available_cols
    for r_count, r_cols in rejected_batches:
        for idx in range(r_count):
            lg = r_cols["league"][idx]
            sn = r_cols["season"][idx]
            nk = r_cols["natural_key"][idx]
            rc = r_cols["reason_code"][idx]
            if _is_null_like(lg) or _is_null_like(sn) or _is_null_like(nk):
                continue
            if has_phase and r_cols["phase"][idx] == "players":
                continue
            rc_s = "" if _is_null_like(rc) else str(rc)
            if rc_s == "duplicate_natural_key":
                continue
            lg_s, sn_s, nk_s = str(lg), str(sn), str(nk)
            if rc_s == "season_mismatch":
                season_mismatch.add((lg_s, sn_s, nk_s))
                continue
            rj = r_cols["row_json"][idx] if has_row_json else None
            mid = _extract_rejected_match_id(lg_s, sn_s, nk_s, rj)
            if mid is not None:
                rejected_matches.add((lg_s, sn_s, mid))
    return season_mismatch, rejected_matches


def read_late_postmatch_candidates(
    *,
    maturity_hours: int = 48,
    lookback_days: Optional[int] = 14,
    leagues: Optional[Collection[str]] = None,
    seasons: Optional[Collection[str]] = None,
    max_matches_per_scope: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> list[Any]:
    """Find mature finished matches prematurely closed with HTTP 404 before maturity (#2768).

    Streams ``bronze.sofascore_schedule`` partition-by-partition and pushes down
    ``source_season_id`` onto ``ops.sofascore_capture_manifest`` so routine
    14-day checks touch only active scopes with zero Trino queries and low
    peak memory.
    """
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import And

    from scrapers.sofascore.late_postmatch_recheck import (
        LATE_RECHECK_ENDPOINTS,
        LateRecheckManifestRow,
        LateRecheckScheduleRow,
        parse_iso_timestamp,
        select_late_postmatch_candidates,
    )

    if maturity_hours <= 0:
        raise ValueError("maturity_hours must be positive")
    if lookback_days is not None and lookback_days <= 0:
        raise ValueError("lookback_days must be positive or None")

    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    maturity_cutoff = now - float(maturity_hours) * 3600.0
    lookback_cutoff = (
        now - float(lookback_days) * 86400.0 if lookback_days is not None else None
    )

    allowed_leagues = {str(item) for item in leagues} if leagues else None
    allowed_seasons = {str(item) for item in seasons} if seasons else None

    sched_filter: Any = None
    try:
        sched_target = writer.load_table("bronze", "sofascore_schedule")
    except NoSuchTableError:
        return []
    sched_fields = {f.name: f for f in sched_target.schema().fields}
    filter_parts: list[Any] = []
    if allowed_leagues:
        ok_lg, lg_expr = _build_in_filter(sched_fields, "league", allowed_leagues)
        if not ok_lg:
            return []
        filter_parts.append(lg_expr)
    if allowed_seasons:
        ok_sn, sn_expr = _build_in_filter(sched_fields, "season", allowed_seasons)
        if not ok_sn:
            return []
        filter_parts.append(sn_expr)
    if len(filter_parts) == 1:
        sched_filter = filter_parts[0]
    elif len(filter_parts) == 2:
        sched_filter = And(filter_parts[0], filter_parts[1])

    records = _iter_latest_schedule_records(
        writer,
        ss_only=True,
        extra_columns=("season_id", "status_type", "start_timestamp"),
        extra_filter_expr=sched_filter,
    )
    if records is None:
        return []

    # Buffer schedule rows per (league, season) partition ONLY when the table
    # guarantees contiguous single-spec (league, season) identity streaming.
    # Otherwise accumulate per partition so no scope is ever split mid-stream.
    is_partitioned_schedule = _is_contiguous_league_season_schedule(sched_target)
    kept_schedule_rows: list[LateRecheckScheduleRow] = []
    eligible_sids: set[int] = set()
    eligible_scopes: set[tuple[int, int]] = set()

    current_part: Optional[tuple[str, str]] = None
    part_rows: list[LateRecheckScheduleRow] = []
    part_has_window_match = False
    unpartitioned_rows: dict[tuple[str, str], list[LateRecheckScheduleRow]] = defaultdict(list)
    unpartitioned_eligible: set[tuple[str, str]] = set()

    def _flush_part() -> None:
        nonlocal part_rows, part_has_window_match
        if part_rows and part_has_window_match:
            kept_schedule_rows.extend(part_rows)
            for row in part_rows:
                eligible_sids.add(row.source_season_id)
                eligible_scopes.add((row.source_tournament_id, row.source_season_id))
        part_rows = []
        part_has_window_match = False

    for rec in records:
        if rec["status_type"] != "finished":
            continue
        lg = str(rec["league"])
        sn = str(rec["season"])
        if allowed_leagues and lg not in allowed_leagues:
            continue
        if allowed_seasons and sn not in allowed_seasons:
            continue
        if not lg.startswith("SS-") or not lg[3:].isdigit():
            continue
        tid = int(lg[3:])
        sid = _normalize_exact_int(rec["season_id"])
        gid = rec["game_id"]
        start_ts = _normalize_float(rec["start_timestamp"])
        if sid is None or gid is None or start_ts is None:
            continue

        part = (lg, sn)
        row = LateRecheckScheduleRow(
            league=lg,
            season=sn,
            source_tournament_id=tid,
            source_season_id=sid,
            match_id=str(gid),
            start_timestamp=start_ts,
        )
        in_window = start_ts <= maturity_cutoff and (
            lookback_cutoff is None or start_ts >= lookback_cutoff
        )
        if is_partitioned_schedule:
            if current_part is not None and part != current_part:
                _flush_part()
            current_part = part
            part_rows.append(row)
            if in_window:
                part_has_window_match = True
        else:
            unpartitioned_rows[part].append(row)
            if in_window:
                unpartitioned_eligible.add(part)
    if is_partitioned_schedule:
        _flush_part()
    else:
        for part in unpartitioned_eligible:
            rows_for_part = unpartitioned_rows[part]
            kept_schedule_rows.extend(rows_for_part)
            for row in rows_for_part:
                eligible_sids.add(row.source_season_id)
                eligible_scopes.add((row.source_tournament_id, row.source_season_id))

    if not kept_schedule_rows or not eligible_sids:
        return []

    # Exclude matches quarantined in bronze.sofascore_rejected_rows (both
    # season_mismatch #1778 and any row-level DQ/schema rejection #1352 so a
    # rejected match cannot loop on paid proxy across runs).
    mismatched, rejected_tokens = _rejected_match_ids(writer)
    if mismatched or rejected_tokens:
        kept_schedule_rows = [
            row
            for row in kept_schedule_rows
            if (row.league, row.season, f"{row.source_season_id}|{row.match_id}")
            not in mismatched
            and (row.league, row.season, row.match_id) not in rejected_tokens
        ]
        if not kept_schedule_rows:
            return []

    # Push down exact season_id filter to ops.sofascore_capture_manifest.
    # Scan all event endpoints (still scoped only to active eligible_sids) so a
    # mature post-48h repair-* schema_error on event/lineups/incidents is caught
    # even when statistics/shotmap stayed 404.
    try:
        manifest_target = writer.load_table("ops", "sofascore_capture_manifest")
    except NoSuchTableError:
        return []
    manifest_fields = {f.name: f for f in manifest_target.schema().fields}
    ok_sid, sid_expr = _build_in_filter(
        manifest_fields, "source_season_id", {str(sid) for sid in eligible_sids}
    )
    if not ok_sid:
        return []
    manifest_extra_filter = sid_expr

    start_ts_by_match: dict[tuple[int, int, str], float] = {}
    for srow in kept_schedule_rows:
        mkey = (srow.source_tournament_id, srow.source_season_id, srow.match_id)
        prev_st = start_ts_by_match.get(mkey)
        if prev_st is None or srow.start_timestamp > prev_st:
            start_ts_by_match[mkey] = srow.start_timestamp

    maturity_s = float(maturity_hours) * 3600.0
    manifest_rows: list[LateRecheckManifestRow] = []
    mature_repair_excluded: set[tuple[int, int, str]] = set()
    manifest_batches = _iter_projected_batches(
        writer,
        "ops",
        "sofascore_capture_manifest",
        (
            "source_tournament_id",
            "source_season_id",
            "target_type",
            "target_id",
            "endpoint",
            "freshness_key",
            "status",
            "http_status",
            "updated_at",
        ),
        scope_filter={"target_type": "event"},
        extra_filter_expr=manifest_extra_filter,
    )
    if manifest_batches is None:
        return []
    allowed_eps = frozenset(LATE_RECHECK_ENDPOINTS)
    for m_count, m_cols in manifest_batches:
        t_types = m_cols["target_type"]
        f_keys = m_cols["freshness_key"]
        eps = m_cols["endpoint"]
        tids = m_cols["source_tournament_id"]
        sids = m_cols["source_season_id"]
        mids = m_cols["target_id"]
        statuses = m_cols["status"]
        http_statuses = m_cols["http_status"]
        updated_ats = m_cols["updated_at"]
        for idx in range(m_count):
            if t_types[idx] != "event":
                continue
            fk = str(f_keys[idx]) if not _is_null_like(f_keys[idx]) else ""
            if fk != "final" and not fk.startswith("repair-"):
                continue
            tid = _normalize_exact_int(tids[idx])
            sid = _normalize_exact_int(sids[idx])
            mid = _normalize_id_str(mids[idx])
            if tid is None or sid is None or mid is None:
                continue
            if (tid, sid) not in eligible_scopes:
                continue
            status = statuses[idx]
            if _is_null_like(status):
                continue
            updated_ts = parse_iso_timestamp(updated_ats[idx])
            if updated_ts is None:
                continue
            if fk.startswith("repair-"):
                start_ts = start_ts_by_match.get((tid, sid, mid))
                if (
                    start_ts is not None
                    and updated_ts >= start_ts + maturity_s
                    and str(status) == "schema_error"
                ):
                    mature_repair_excluded.add((tid, sid, mid))
                continue
            ep = eps[idx]
            if ep not in allowed_eps:
                continue
            http_code = _normalize_exact_int(http_statuses[idx])
            manifest_rows.append(
                LateRecheckManifestRow(
                    source_tournament_id=tid,
                    source_season_id=sid,
                    match_id=mid,
                    endpoint=str(ep),
                    status=str(status),
                    http_status=http_code,
                    updated_at_ts=updated_ts,
                )
            )

    return select_late_postmatch_candidates(
        kept_schedule_rows,
        manifest_rows,
        now_ts=now,
        maturity_hours=maturity_hours,
        lookback_days=lookback_days,
        max_matches_per_scope=max_matches_per_scope,
        excluded_matches=mature_repair_excluded,
    )
