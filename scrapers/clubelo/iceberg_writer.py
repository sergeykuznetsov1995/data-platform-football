"""Pure-PyIceberg Bronze writer for ClubElo (#2732, zero Trino dependencies)."""

from __future__ import annotations

import base64
from datetime import date, datetime, timezone
import json
import logging
import math
import random
import time
from typing import Any, Callable, Mapping, Optional, Sequence
import uuid
import warnings

import pyarrow as pa

from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
    deduplicate_rows,
    rows_to_aligned_arrow,
)

logger = logging.getLogger(__name__)

SNAPSHOT_SOURCE = "clubelo"
SNAPSHOT_STAMP = {"dpf.source": SNAPSHOT_SOURCE, "dpf.operation": "bulk-arrow-append"}


class ClubEloIcebergWriter(PyIcebergBronzeWriter):
    """Zero-Trino Bronze Iceberg writer for ClubElo (#2732)."""

    source: str = SNAPSHOT_SOURCE

    def __init__(
        self,
        *,
        catalog_factory: Optional[Callable[[], Any]] = None,
        catalog_name: str = "clubelo_pyiceberg_writer",
        max_commit_retries: int = 5,
        retry_base_seconds: float = 0.5,
        retry_cap_seconds: float = 8.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(
            catalog_factory=catalog_factory,
            catalog_name=catalog_name,
            max_commit_retries=max_commit_retries,
            retry_base_seconds=retry_base_seconds,
            retry_cap_seconds=retry_cap_seconds,
            sleep=sleep,
        )

    def close(self) -> None:
        """No-op lifecycle hook (PyIceberg REST catalog uses stateless requests)."""


def _scalar_key(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"__bytes_b64__": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, datetime):
        dt = value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo is not None else value
        return dt.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    return value


def _canonical_rows(table: pa.Table, *, ignore_columns: Sequence[str]) -> list[str]:
    if table.num_rows == 0:
        return []
    ignored = frozenset(ignore_columns)
    cols = [name for name in table.column_names if name not in ignored]
    pycols = {col: table[col].to_pylist() for col in cols}
    rendered: list[str] = []
    for idx in range(table.num_rows):
        rec = {col: _scalar_key(pycols[col][idx]) for col in cols}
        rendered.append(json.dumps(rec, sort_keys=True, separators=(",", ":"), allow_nan=False))
    rendered.sort()
    return rendered


def _key_tuples(table: pa.Table, natural_key: Sequence[str]) -> list[tuple[Any, ...]]:
    key_cols = {col: table[col].to_pylist() for col in natural_key}
    keys: list[tuple[Any, ...]] = []
    for idx in range(table.num_rows):
        parts = []
        for col in natural_key:
            norm = _scalar_key(key_cols[col][idx])
            if norm is None:
                raise ValueError(f"Natural key column {col!r} must not be null/NaN")
            parts.append(norm)
        keys.append(tuple(parts))
    return keys


def upsert_scope_values(
    writer: PyIcebergBronzeWriter,
    *,
    database: str,
    table: str,
    rows: Sequence[Mapping[str, Any]],
    scope_column: str,
    scope_values: Sequence[Any],
    natural_key: Sequence[str],
    source: str = SNAPSHOT_SOURCE,
    batch_id: Optional[str] = None,
) -> WriteResult:
    """Atomically upsert *rows* across one or more values of *scope_column*."""
    if not scope_values:
        raise ValueError("scope_values must not be empty")
    if not natural_key:
        raise ValueError("upsert_scope_values requires a non-empty natural_key")

    dedup_scope: list[Any] = []
    seen_scope: set[Any] = set()
    for val in scope_values:
        norm = _scalar_key(val)
        if norm is None:
            raise ValueError(f"scope_values for {scope_column!r} must not contain null/NaN")
        if norm not in seen_scope:
            seen_scope.add(norm)
            dedup_scope.append(val)

    if len(dedup_scope) == 1:
        spec = WriteSpec(
            database=database,
            table=table,
            mode="upsert_scope",
            natural_key=tuple(natural_key),
            scope_filter={scope_column: dedup_scope[0]},
            source=source,
            batch_id=batch_id,
        )
        return writer.commit_batch(rows, spec)

    from pyiceberg.exceptions import CommitFailedException
    from pyiceberg.expressions import In
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    active_batch_id = batch_id or f"pyiceberg-{uuid.uuid4().hex[:16]}"
    table_fqn = f"iceberg.{database}.{table}"
    rows_input = len(rows)
    deduped = deduplicate_rows(rows, tuple(natural_key), policy="keep_last")
    if not deduped:
        target = writer.load_table(database, table)
        expr = In(scope_column, dedup_scope)
        existing_count = target.scan(row_filter=expr, selected_fields=tuple(natural_key)).to_arrow().num_rows
        snap = target.current_snapshot()
        return WriteResult(
            table_fqn=table_fqn,
            mode="upsert_scope",
            rows_input=rows_input,
            rows_deduped=0,
            rows_written=0,
            existing_scope_rows=existing_count,
            skipped_idempotent=True,
            snapshot_id=int(snap.snapshot_id) if snap is not None else None,
            batch_id=active_batch_id,
        )

    for idx, row in enumerate(deduped):
        if scope_column not in row:
            raise ValueError(f"upsert_scope_values row[{idx}] is missing scope column {scope_column!r}")
        if _scalar_key(row[scope_column]) not in seen_scope:
            raise ValueError(
                f"upsert_scope_values row[{idx}] {scope_column!r}={row[scope_column]!r} "
                f"not in scope_values"
            )

    max_retries = max(1, int(getattr(writer, "_max_commit_retries", 5)))
    base_s = float(getattr(writer, "_retry_base_seconds", 0.5))
    cap_s = float(getattr(writer, "_retry_cap_seconds", 8.0))
    sleep_fn = getattr(writer, "_sleep", time.sleep)
    expr = In(scope_column, dedup_scope)

    for attempt in range(max_retries):
        try:
            target = writer.load_table(database, table)
            target_pa_schema = schema_to_pyarrow(target.schema())
            incoming_arrow = rows_to_aligned_arrow(deduped, target_pa_schema)
            incoming_keys = _key_tuples(incoming_arrow, natural_key)
            if len(set(incoming_keys)) != incoming_arrow.num_rows:
                # Re-deduplicate if Arrow coercion collapsed distinct inputs.
                last_idx: dict[tuple[Any, ...], int] = {}
                order: list[tuple[Any, ...]] = []
                for idx, key in enumerate(incoming_keys):
                    if key not in last_idx:
                        order.append(key)
                    last_idx[key] = idx
                incoming_arrow = incoming_arrow.take(pa.array([last_idx[k] for k in order], type=pa.int64()))
                incoming_keys = order
            incoming_key_set = set(incoming_keys)

            existing_raw = target.scan(row_filter=expr).to_arrow()
            existing_count = existing_raw.num_rows
            if existing_count == 0:
                merged_arrow = incoming_arrow
            else:
                existing_aligned = existing_raw.select(target_pa_schema.names).cast(target_pa_schema)
                ext_keys = _key_tuples(existing_aligned, natural_key)
                keep_indices: list[int] = []
                replace_indices: list[int] = []
                matched_keys: set[tuple[Any, ...]] = set()
                for idx, key in enumerate(ext_keys):
                    if key in incoming_key_set:
                        replace_indices.append(idx)
                        matched_keys.add(key)
                    else:
                        keep_indices.append(idx)

                if (
                    len(replace_indices) == incoming_arrow.num_rows
                    and len(matched_keys) == incoming_arrow.num_rows
                ):
                    replaced = existing_aligned.take(pa.array(replace_indices, type=pa.int64()))
                    if _canonical_rows(
                        replaced, ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS
                    ) == _canonical_rows(
                        incoming_arrow, ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS
                    ):
                        snap = target.current_snapshot()
                        return WriteResult(
                            table_fqn=table_fqn,
                            mode="upsert_scope",
                            rows_input=rows_input,
                            rows_deduped=incoming_arrow.num_rows,
                            rows_written=0,
                            existing_scope_rows=existing_count,
                            skipped_idempotent=True,
                            snapshot_id=int(snap.snapshot_id) if snap is not None else None,
                            batch_id=active_batch_id,
                        )

                if not keep_indices:
                    merged_arrow = incoming_arrow
                else:
                    kept = existing_aligned.take(pa.array(keep_indices, type=pa.int64()))
                    merged_arrow = pa.concat_tables([kept, incoming_arrow])

            props = {
                "dpf.source": source,
                "dpf.operation": "upsert-scope",
                "dpf.batch_id": active_batch_id,
            }
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore",
                    message="Delete operation did not match any records",
                    category=UserWarning,
                )
                target.overwrite(
                    merged_arrow,
                    overwrite_filter=expr,
                    snapshot_properties=props,
                )

            refreshed = writer.load_table(database, table)
            snap = refreshed.current_snapshot()
            return WriteResult(
                table_fqn=table_fqn,
                mode="upsert_scope",
                rows_input=rows_input,
                rows_deduped=incoming_arrow.num_rows,
                rows_written=incoming_arrow.num_rows,
                existing_scope_rows=existing_count,
                skipped_idempotent=False,
                snapshot_id=int(snap.snapshot_id) if snap is not None else None,
                batch_id=active_batch_id,
            )
        except CommitFailedException as exc:
            if attempt >= max_retries - 1:
                raise
            delay = min(cap_s, base_s * (2**attempt)) + random.uniform(0.0, base_s)
            logger.warning(
                "Iceberg multi-scope commit conflict for %s (attempt %d/%d), retrying in %.2fs: %s",
                table_fqn,
                attempt + 1,
                max_retries,
                delay,
                exc,
            )
            sleep_fn(delay)

    raise RuntimeError(f"Exhausted commit retries for {table_fqn}")  # pragma: no cover
