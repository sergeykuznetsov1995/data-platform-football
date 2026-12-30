"""Zero-Trino Bronze Iceberg writer built directly on PyIceberg and PyArrow."""

from __future__ import annotations

import base64
import functools
import json
import logging
import math
import os
import random
import threading
import time
import uuid
import warnings
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Callable, Literal, Mapping, Sequence

import pyarrow as pa
import pyarrow.compute as pc

from scrapers.base.iceberg_writer import _pyiceberg_s3_properties

logger = logging.getLogger(__name__)

WriteMode = Literal["append", "replace_scope", "upsert_scope"]
DedupPolicy = Literal["keep_last", "fail_on_conflict"]

DEFAULT_COMPARE_IGNORE_COLUMNS: tuple[str, ...] = (
    "_ingested_at",
    "extracted_at",
    "_batch_id",
    "run_id",
    "acknowledged_at",
    "committed_at",
)


class CompletenessGuardError(RuntimeError):
    """Raised when a scoped replacement violates completeness thresholds."""


class NaturalKeyConflictError(ValueError):
    """Raised when duplicate natural keys carry conflicting row payloads."""


@dataclass(frozen=True)
class WriteSpec:
    """Declarative write contract for one Bronze or ops Iceberg commit."""

    database: str
    table: str
    mode: WriteMode
    natural_key: tuple[str, ...]
    scope_filter: Mapping[str, Any]
    source: str
    batch_id: str | None = None
    min_replace_ratio: float = 0.9
    allow_empty_replace: bool = False
    dedup_policy: DedupPolicy = "keep_last"
    compare_ignore_columns: tuple[str, ...] = DEFAULT_COMPARE_IGNORE_COLUMNS

    def __post_init__(self) -> None:
        if not self.database or not self.database.strip():
            raise ValueError("database must not be empty")
        if not self.table or not self.table.strip():
            raise ValueError("table must not be empty")
        if self.mode not in {"append", "replace_scope", "upsert_scope"}:
            raise ValueError(f"Unsupported write mode: {self.mode!r}")
        if self.dedup_policy not in {"keep_last", "fail_on_conflict"}:
            raise ValueError(f"Unsupported dedup_policy: {self.dedup_policy!r}")
        if not self.source or not self.source.strip():
            raise ValueError("source must not be empty")
        if (
            isinstance(self.min_replace_ratio, bool)
            or not isinstance(self.min_replace_ratio, (int, float))
            or not math.isfinite(self.min_replace_ratio)
            or not 0.0 < float(self.min_replace_ratio) <= 1.0
        ):
            raise ValueError("min_replace_ratio must be finite in (0.0, 1.0]")
        if self.mode in {"replace_scope", "upsert_scope"} and not self.scope_filter:
            raise ValueError(f"{self.mode} requires a non-empty scope_filter")
        if self.mode == "upsert_scope" and not self.natural_key:
            raise ValueError("upsert_scope requires a non-empty natural_key")
        if any(not col or not col.strip() for col in self.natural_key):
            raise ValueError("natural_key must not contain empty column names")


@dataclass(frozen=True)
class WriteResult:
    """Outcome of a single PyIcebergBronzeWriter.commit_batch call."""

    table_fqn: str
    mode: str
    rows_input: int
    rows_deduped: int
    rows_written: int
    existing_scope_rows: int
    skipped_idempotent: bool
    snapshot_id: int | None
    batch_id: str

    @property
    def committed(self) -> bool:
        """True when an Iceberg snapshot was committed (not skipped idempotently)."""
        return not self.skipped_idempotent


def _parse_iso_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        return datetime.fromisoformat(text)
    raise TypeError(f"Expected datetime or ISO-8601 string, got {type(value).__name__}")


def _to_naive_utc_datetime(value: Any) -> datetime:
    dt = _parse_iso_datetime(value)
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _to_aware_utc_datetime(value: Any) -> datetime:
    dt = _parse_iso_datetime(value)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return date.fromisoformat(value.strip()[:10])
    raise TypeError(f"Expected date or ISO-8601 date string, got {type(value).__name__}")


def _normalize_scalar(value: Any) -> Any:
    """Normalize scalars so Python rows and PyArrow readbacks compare identically."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"__bytes_b64__": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, datetime):
        return _to_naive_utc_datetime(value).isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        # Canonicalize ISO-8601 timestamps when used in natural keys or comparisons.
        if len(value) >= 19 and ("T" in value or " " in value):
            try:
                parsed = _parse_iso_datetime(value)
                return _to_naive_utc_datetime(parsed).isoformat(timespec="microseconds")
            except ValueError:
                return value
        return value
    return value


def _normalize_key_tuple(row: Mapping[str, Any], natural_key: Sequence[str]) -> tuple[Any, ...]:
    parts: list[Any] = []
    for col in natural_key:
        if col not in row or row[col] is None:
            raise ValueError(f"Natural key column {col!r} must be present and non-null")
        normalized = _normalize_scalar(row[col])
        if normalized is None:
            raise ValueError(f"Natural key column {col!r} must not be null/NaN")
        parts.append(normalized)
    return tuple(parts)


def deduplicate_rows(
    rows: Sequence[Mapping[str, Any]],
    natural_key: Sequence[str],
    *,
    policy: DedupPolicy = "keep_last",
    ignore_columns: Sequence[str] = DEFAULT_COMPARE_IGNORE_COLUMNS,
) -> list[dict[str, Any]]:
    """Deterministically deduplicate rows by *natural_key* before Arrow conversion."""
    if policy not in {"keep_last", "fail_on_conflict"}:
        raise ValueError(f"Unsupported dedup policy: {policy!r}")
    if not rows:
        return []
    if not natural_key:
        return [dict(row) for row in rows]

    ignored = frozenset(ignore_columns)
    ordered_keys: list[tuple[Any, ...]] = []
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    fingerprints: dict[tuple[Any, ...], dict[str, Any]] = {}

    for raw in rows:
        row = dict(raw)
        key = _normalize_key_tuple(row, natural_key)
        comparable = {
            k: _normalize_scalar(v) for k, v in row.items() if k not in ignored
        }
        if key not in by_key:
            ordered_keys.append(key)
            by_key[key] = row
            fingerprints[key] = comparable
            continue
        if policy == "fail_on_conflict" and fingerprints[key] != comparable:
            raise NaturalKeyConflictError(
                f"Conflicting payloads for natural key {natural_key}={key}"
            )
        by_key[key] = row
        fingerprints[key] = comparable

    return [by_key[key] for key in ordered_keys]


def scope_filter_expression(scope_filter: Mapping[str, Any]):
    """Build a PyIceberg BooleanExpression from an equality scope mapping."""
    from pyiceberg.expressions import And, EqualTo

    if not scope_filter:
        raise ValueError("scope_filter must not be empty")
    predicates = []
    for col in sorted(scope_filter):
        value = scope_filter[col]
        if value is None or (isinstance(value, float) and math.isnan(value)):
            raise ValueError(f"scope_filter column {col!r} must not be None or NaN")
        if isinstance(value, datetime):
            value = _to_naive_utc_datetime(value)
        elif isinstance(value, date):
            value = value.isoformat()
        predicates.append(EqualTo(col, value))
    expr = predicates[0]
    for nxt in predicates[1:]:
        expr = And(expr, nxt)
    return expr


def _or_expressions(expressions: Sequence[Any]):
    """Fold *expressions* into a balanced binary PyIceberg ``Or`` tree."""
    from pyiceberg.expressions import Or

    if not expressions:
        raise ValueError("_or_expressions requires at least one expression")
    level = list(expressions)
    while len(level) > 1:
        nxt: list[Any] = []
        for idx in range(0, len(level), 2):
            if idx + 1 < len(level):
                nxt.append(Or(level[idx], level[idx + 1]))
            else:
                nxt.append(level[idx])
        level = nxt
    return level[0]


def _convert_column_values(values: list[Any], field: pa.Field) -> pa.Array:
    """Convert a list of Python values strictly into *field.type*."""
    target_type = field.type
    size = len(values)
    if all(val is None or (isinstance(val, float) and math.isnan(val)) for val in values):
        return pa.nulls(size, type=target_type)

    if pa.types.is_timestamp(target_type):
        if target_type.tz is None:
            converted = [
                None if v is None else _to_naive_utc_datetime(v) for v in values
            ]
            return pa.array(converted, type=pa.timestamp(target_type.unit))
        converted = [None if v is None else _to_aware_utc_datetime(v) for v in values]
        return pa.array(converted, type=pa.timestamp(target_type.unit, tz=target_type.tz))

    if pa.types.is_date(target_type):
        converted = [None if v is None else _to_date(v) for v in values]
        return pa.array(converted, type=pa.date32()).cast(target_type, safe=False)

    if pa.types.is_boolean(target_type):
        converted = []
        for v in values:
            if v is None:
                converted.append(None)
            elif isinstance(v, bool):
                converted.append(v)
            else:
                raise TypeError(f"Column {field.name!r} expects bool, got {type(v).__name__}")
        return pa.array(converted, type=target_type)

    if pa.types.is_integer(target_type):
        converted = []
        for v in values:
            if v is None:
                converted.append(None)
            elif isinstance(v, bool):
                raise TypeError(f"Column {field.name!r} expects integer, got bool")
            elif isinstance(v, int):
                converted.append(v)
            elif isinstance(v, str) and v.strip():
                converted.append(int(v.strip()))
            else:
                raise TypeError(f"Column {field.name!r} expects integer, got {type(v).__name__}")
        return pa.array(converted, type=target_type)

    if pa.types.is_floating(target_type):
        converted = []
        for v in values:
            if v is None or (isinstance(v, float) and math.isnan(v)):
                converted.append(None)
            elif isinstance(v, bool):
                raise TypeError(f"Column {field.name!r} expects float, got bool")
            else:
                num = float(v)
                if not math.isfinite(num):
                    raise ValueError(f"Column {field.name!r} received non-finite float")
                converted.append(num)
        return pa.array(converted, type=target_type)

    if pa.types.is_string(target_type) or pa.types.is_large_string(target_type):
        converted = [
            None if (v is None or (isinstance(v, float) and math.isnan(v))) else str(v)
            for v in values
        ]
        return pa.array(converted, type=target_type)

    if pa.types.is_binary(target_type) or pa.types.is_large_binary(target_type):
        return pa.array(values, type=target_type)

    return pa.array(values, type=target_type)


def rows_to_aligned_arrow(
    rows: Sequence[Mapping[str, Any]], target_schema: pa.Schema
) -> pa.Table:
    """Convert *rows* into a PyArrow Table strictly matching *target_schema*."""
    arrays = []
    for field in target_schema:
        col_values = [row.get(field.name) for row in rows]
        arrays.append(_convert_column_values(col_values, field))
    return pa.Table.from_arrays(arrays, schema=target_schema)


def _strip_tz_to_naive_utc(col: pa.Array | pa.ChunkedArray, unit: str) -> pa.Array:
    """Convert a timestamp column to UTC and strip timezone metadata."""
    utc_col = pc.cast(col, pa.timestamp(unit, tz="UTC"), safe=False)
    flat = utc_col.combine_chunks() if isinstance(utc_col, pa.ChunkedArray) else utc_col
    return pa.Array.from_buffers(
        pa.timestamp(unit),
        len(flat),
        flat.buffers(),
        flat.null_count,
        flat.offset,
    )


def _align_arrow_column(col: pa.ChunkedArray | pa.Array, field: pa.Field) -> pa.Array | pa.ChunkedArray:
    """Align an Arrow column to *field.type*, matching `_convert_column_values`."""
    target_type = field.type
    size = len(col)
    if size == 0:
        return pa.nulls(0, type=target_type)
    src_type = col.type

    if pa.types.is_null(src_type) or col.null_count == size:
        return pa.nulls(size, type=target_type)

    if pa.types.is_floating(src_type):
        all_nan_or_null = bool(pc.all(pc.fill_null(pc.is_nan(col), True)).as_py())
        if all_nan_or_null:
            return pa.nulls(size, type=target_type)

    if pa.types.is_timestamp(target_type) and pa.types.is_timestamp(src_type):
        try:
            work = col
            if target_type.tz is None:
                if src_type.tz is not None:
                    work = _strip_tz_to_naive_utc(work, src_type.unit)
                return pc.cast(work, pa.timestamp(target_type.unit), safe=False)
            if src_type.tz is None:
                work = pc.assume_timezone(work, "UTC")
            return pc.cast(
                work,
                pa.timestamp(target_type.unit, tz=target_type.tz),
                safe=False,
            )
        except Exception:
            return _convert_column_values(col.to_pylist(), field)

    if pa.types.is_date(target_type):
        if pa.types.is_date(src_type):
            return pc.cast(col, target_type, safe=False)
        if pa.types.is_timestamp(src_type):
            try:
                work = (
                    _strip_tz_to_naive_utc(col, src_type.unit)
                    if src_type.tz is not None
                    else col
                )
                return pc.cast(pc.cast(work, pa.date32(), safe=False), target_type, safe=False)
            except Exception:
                return _convert_column_values(col.to_pylist(), field)

    if pa.types.is_boolean(target_type):
        if pa.types.is_boolean(src_type):
            return pc.cast(col, target_type, safe=False)
        return _convert_column_values(col.to_pylist(), field)

    if pa.types.is_integer(target_type):
        if pa.types.is_integer(src_type):
            try:
                return pc.cast(col, target_type, safe=True)
            except Exception:
                return _convert_column_values(col.to_pylist(), field)
        return _convert_column_values(col.to_pylist(), field)

    if pa.types.is_floating(target_type):
        if pa.types.is_floating(src_type):
            cleaned = pc.if_else(
                pc.fill_null(pc.is_nan(col), False),
                pa.scalar(None, type=src_type),
                col,
            )
            if bool(pc.any(pc.fill_null(pc.is_inf(cleaned), False)).as_py()):
                raise ValueError(f"Column {field.name!r} received non-finite float")
            return pc.cast(cleaned, target_type, safe=False)
        if pa.types.is_integer(src_type):
            return pc.cast(col, target_type, safe=False)
        return _convert_column_values(col.to_pylist(), field)

    if pa.types.is_string(target_type) or pa.types.is_large_string(target_type):
        if pa.types.is_string(src_type) or pa.types.is_large_string(src_type):
            return pc.cast(col, target_type, safe=False)
        return _convert_column_values(col.to_pylist(), field)

    if pa.types.is_binary(target_type) or pa.types.is_large_binary(target_type):
        if pa.types.is_binary(src_type) or pa.types.is_large_binary(src_type):
            return pc.cast(col, target_type, safe=False)
        return _convert_column_values(col.to_pylist(), field)

    return _convert_column_values(col.to_pylist(), field)


def align_arrow_table_to_schema(
    arrow_table: pa.Table, target_schema: pa.Schema
) -> pa.Table:
    """Align an Arrow Table to *target_schema* without row-wise Python round-trips."""
    available = set(arrow_table.column_names)
    arrays: list[pa.Array | pa.ChunkedArray] = []
    num_rows = arrow_table.num_rows
    for field in target_schema:
        if field.name not in available:
            arrays.append(pa.nulls(num_rows, type=field.type))
        else:
            arrays.append(_align_arrow_column(arrow_table.column(field.name), field))
    return pa.Table.from_arrays(arrays, schema=target_schema)


def _canonical_arrow_rows(
    table: pa.Table,
    *,
    ignore_columns: Sequence[str],
) -> list[str]:
    """Return sorted canonical JSON fingerprints for rows in *table*."""
    ignored = frozenset(ignore_columns)
    cols = [name for name in table.column_names if name not in ignored]
    if table.num_rows == 0:
        return []
    pycols = {col: table[col].to_pylist() for col in cols}
    rendered: list[str] = []
    for idx in range(table.num_rows):
        record = {col: _normalize_scalar(pycols[col][idx]) for col in cols}
        rendered.append(
            json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)
        )
    rendered.sort()
    return rendered


def _deduplicate_aligned_arrow(
    table: pa.Table,
    natural_key: Sequence[str],
    *,
    policy: DedupPolicy,
    ignore_columns: Sequence[str],
) -> tuple[pa.Table, set[tuple[Any, ...]]]:
    """Ensure natural keys remain unique after Arrow schema coercion."""
    row_count = table.num_rows
    if row_count == 0:
        return table, set()
    key_cols = {col: table[col].to_pylist() for col in natural_key}
    keys: list[tuple[Any, ...]] = []
    for idx in range(row_count):
        parts: list[Any] = []
        for col in natural_key:
            norm = _normalize_scalar(key_cols[col][idx])
            if norm is None:
                raise ValueError(f"Natural key column {col!r} must not be null/NaN")
            parts.append(norm)
        keys.append(tuple(parts))

    key_set = set(keys)
    if len(key_set) == row_count:
        return table, key_set

    ignored = frozenset(ignore_columns)
    comp_cols = [name for name in table.column_names if name not in ignored]
    comp_data = {col: table[col].to_pylist() for col in comp_cols}
    ordered_keys: list[tuple[Any, ...]] = []
    idx_by_key: dict[tuple[Any, ...], int] = {}
    fp_by_key: dict[tuple[Any, ...], dict[str, Any]] = {}

    for idx, key in enumerate(keys):
        comparable = {col: _normalize_scalar(comp_data[col][idx]) for col in comp_cols}
        if key not in idx_by_key:
            ordered_keys.append(key)
            idx_by_key[key] = idx
            fp_by_key[key] = comparable
            continue
        if policy == "fail_on_conflict" and fp_by_key[key] != comparable:
            raise NaturalKeyConflictError(
                f"Conflicting payloads for natural key {tuple(natural_key)}={key}"
            )
        idx_by_key[key] = idx
        fp_by_key[key] = comparable

    chosen = [idx_by_key[key] for key in ordered_keys]
    return table.take(pa.array(chosen, type=pa.int64())), key_set


_DELETE_COMPAT_LOCK = threading.Lock()
_DELETE_COMPAT_INSTALLED = False


def _ensure_pyiceberg_delta_delete_compat() -> None:
    """Install a thread-safe fallback for Trino-written Parquet positional delete files.

    Trino / Iceberg Java encodes ``file_path`` in Iceberg positional delete files with
    Parquet v2 ``DELTA_LENGTH_BYTE_ARRAY`` or ``DELTA_BYTE_ARRAY``. PyIceberg 0.11.1 passes
    ``dictionary_columns=("file_path",)`` inside ``pyiceberg.io.pyarrow._read_deletes``,
    which triggers a PyArrow 18.1.0 crash (``OSError: Not yet implemented: DecodeArrow of
    DictAccumulator for Delta*ByteArrayDecoder``). Falling back to a plain non-dictionary
    Parquet read matches PyIceberg's own ORC delete-file path and preserves exact deleted
    row positions.
    """
    global _DELETE_COMPAT_INSTALLED
    if _DELETE_COMPAT_INSTALLED:
        return
    with _DELETE_COMPAT_LOCK:
        if _DELETE_COMPAT_INSTALLED:
            return
        try:
            import pyarrow.compute as pc
            import pyarrow.dataset as ds
            import pyiceberg.io.pyarrow as pio
            from pyiceberg.manifest import FileFormat
        except ImportError:
            return

        orig_read_deletes = getattr(pio, "_read_deletes", None)
        if orig_read_deletes is None or getattr(
            orig_read_deletes, "_dpf_delta_delete_compat", False
        ):
            _DELETE_COMPAT_INSTALLED = True
            return

        @functools.wraps(orig_read_deletes)
        def _read_deletes_with_delta_fallback(io, data_file, *args, **kwargs):
            try:
                return orig_read_deletes(io, data_file, *args, **kwargs)
            except OSError as exc:
                if (
                    data_file.file_format != FileFormat.PARQUET
                    or "DecodeArrow of DictAccumulator" not in str(exc)
                ):
                    raise
                buf_size = getattr(pio, "ONE_MEGABYTE", 1024 * 1024)
                get_fmt = getattr(pio, "_get_file_format", None)
                with io.new_input(data_file.file_path).open() as fi:
                    if callable(get_fmt):
                        file_format = get_fmt(
                            data_file.file_format,
                            pre_buffer=True,
                            buffer_size=buf_size,
                        )
                    else:
                        file_format = ds.ParquetFileFormat(
                            pre_buffer=True,
                            buffer_size=buf_size,
                        )
                    delete_fragment = file_format.make_fragment(fi)
                    table = ds.Scanner.from_fragment(fragment=delete_fragment).to_table()
                if table.num_rows == 0:
                    return {}
                return {
                    path.as_py(): table.filter(pc.field("file_path") == path).column("pos")
                    for path in table.column("file_path").unique()
                    if path.is_valid
                }

        _read_deletes_with_delta_fallback._dpf_delta_delete_compat = True
        pio._read_deletes = _read_deletes_with_delta_fallback
        _DELETE_COMPAT_INSTALLED = True


class PyIcebergBronzeWriter:
    """Direct PyIceberg writer with completeness guard, dedup, and idempotent commits."""

    def __init__(
        self,
        *,
        catalog_factory: Callable[[], Any] | None = None,
        catalog_name: str = "football_pyiceberg_writer",
        max_commit_retries: int = 5,
        retry_base_seconds: float = 0.5,
        retry_cap_seconds: float = 8.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_commit_retries < 1:
            raise ValueError("max_commit_retries must be >= 1")
        self._catalog_factory = catalog_factory
        self._catalog_name = catalog_name
        self._max_commit_retries = max_commit_retries
        self._retry_base_seconds = retry_base_seconds
        self._retry_cap_seconds = retry_cap_seconds
        self._sleep = sleep
        self._catalog_lock = threading.RLock()
        self._cached_catalog: Any = None
        self._cached_catalog_key: tuple[str, str, str] | None = None
        self._cached_file_io: Any = None
        self._cached_file_io_sig: tuple[tuple[str, str], ...] | None = None

    def invalidate_catalog_cache(self) -> None:
        """Drop cached REST catalog and PyArrowFileIO instances."""
        with self._catalog_lock:
            self._cached_catalog = None
            self._cached_catalog_key = None
            self._cached_file_io = None
            self._cached_file_io_sig = None

    def _open_catalog(self):
        if self._catalog_factory is not None:
            return self._catalog_factory()

        from pyiceberg.catalog import load_catalog

        rest_warehouse = os.environ.get("ICEBERG_REST_WAREHOUSE", "football").strip()
        if not rest_warehouse:
            raise RuntimeError("ICEBERG_REST_WAREHOUSE is required")
        rest_uri = os.environ.get("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog")
        cache_key = (self._catalog_name, rest_uri, rest_warehouse)
        with self._catalog_lock:
            if self._cached_catalog is None or self._cached_catalog_key != cache_key:
                self._cached_catalog = load_catalog(
                    self._catalog_name,
                    type="rest",
                    uri=rest_uri,
                    warehouse=rest_warehouse,
                )
                self._cached_catalog_key = cache_key
            return self._cached_catalog

    def _get_rest_file_io(self):
        props = _pyiceberg_s3_properties(os.environ)
        sig = tuple(sorted((str(k), str(v)) for k, v in props.items()))
        with self._catalog_lock:
            if self._cached_file_io is None or self._cached_file_io_sig != sig:
                from pyiceberg.io.pyarrow import PyArrowFileIO

                self._cached_file_io = PyArrowFileIO(props)
                self._cached_file_io_sig = sig
            return self._cached_file_io

    def load_table(self, database: str, table: str):
        """Load one Iceberg table; bind explicit S3 FileIO for REST catalog writes."""
        _ensure_pyiceberg_delta_delete_compat()
        ident = f"{database}.{table}"
        if self._catalog_factory is not None:
            catalog = self._open_catalog()
            return catalog.load_table(ident)

        from pyiceberg.exceptions import NoSuchTableError

        try:
            catalog = self._open_catalog()
            target = catalog.load_table(ident)
        except NoSuchTableError:
            raise
        except Exception:
            self.invalidate_catalog_cache()
            catalog = self._open_catalog()
            target = catalog.load_table(ident)
        target.io = self._get_rest_file_io()
        return target

    @staticmethod
    def _arrow_schema_to_iceberg(arrow_schema: pa.Schema):
        from pyiceberg.schema import Schema
        from pyiceberg.types import (
            BinaryType,
            BooleanType,
            DateType,
            DoubleType,
            FloatType,
            IntegerType,
            LongType,
            NestedField,
            StringType,
            TimestampType,
            TimestamptzType,
        )

        def convert_type(pa_type: pa.DataType):
            if pa.types.is_string(pa_type) or pa.types.is_large_string(pa_type):
                return StringType()
            if pa.types.is_boolean(pa_type):
                return BooleanType()
            if pa.types.is_int32(pa_type):
                return IntegerType()
            if pa.types.is_int64(pa_type) or pa.types.is_integer(pa_type):
                return LongType()
            if pa.types.is_float32(pa_type):
                return FloatType()
            if pa.types.is_floating(pa_type):
                return DoubleType()
            if pa.types.is_date(pa_type):
                return DateType()
            if pa.types.is_timestamp(pa_type):
                return TimestamptzType() if pa_type.tz is not None else TimestampType()
            if pa.types.is_binary(pa_type) or pa.types.is_large_binary(pa_type):
                return BinaryType()
            raise TypeError(f"Unsupported Arrow field type for Iceberg schema: {pa_type!r}")

        fields = [
            NestedField(
                field_id=idx,
                name=field.name,
                field_type=convert_type(field.type),
                required=not field.nullable,
            )
            for idx, field in enumerate(arrow_schema, start=1)
        ]
        return Schema(*fields)

    def ensure_table(
        self,
        database: str,
        table: str,
        arrow_schema: pa.Schema,
        *,
        partition_columns: Sequence[str] = (),
    ) -> None:
        """Create namespace and Iceberg table directly via PyIceberg (zero Trino)."""
        from pyiceberg.partitioning import PartitionField, PartitionSpec
        from pyiceberg.transforms import IdentityTransform

        catalog = self._open_catalog()
        catalog.create_namespace_if_not_exists(database)
        iceberg_schema = self._arrow_schema_to_iceberg(arrow_schema)
        if partition_columns:
            fields = []
            for idx, col in enumerate(partition_columns, start=1000):
                source_field = iceberg_schema.find_field(col)
                fields.append(
                    PartitionField(
                        source_id=source_field.field_id,
                        field_id=idx,
                        transform=IdentityTransform(),
                        name=col,
                    )
                )
            spec = PartitionSpec(*fields)
            catalog.create_table_if_not_exists(
                f"{database}.{table}",
                schema=iceberg_schema,
                partition_spec=spec,
            )
        else:
            catalog.create_table_if_not_exists(
                f"{database}.{table}",
                schema=iceberg_schema,
            )

    def scan_table(
        self,
        database: str,
        table: str,
        *,
        row_filter: Mapping[str, Any] | None = None,
        selected_fields: tuple[str, ...] = ("*",),
    ) -> pa.Table:
        """Read rows from an Iceberg table directly via PyIceberg scan."""
        target = self.load_table(database, table)
        if row_filter:
            return target.scan(
                row_filter=scope_filter_expression(row_filter),
                selected_fields=selected_fields,
            ).to_arrow()
        return target.scan(selected_fields=selected_fields).to_arrow()

    def scan_keys(
        self,
        database: str,
        table: str,
        columns: Sequence[str],
        scope_filter: Mapping[str, Any] | None = None,
    ) -> pa.Table:
        """Project only requested *columns* via PyIceberg scan for fast manifest/key loading."""
        if isinstance(columns, (str, bytes)):
            raise TypeError("columns must be a sequence of column names, not str/bytes")
        if not columns:
            raise ValueError("columns must not be empty")
        normalized: list[str] = []
        seen: set[str] = set()
        for col in columns:
            if not isinstance(col, str) or not col.strip():
                raise ValueError("columns must contain non-empty column name strings")
            if col.strip() == "*":
                raise ValueError("scan_keys requires explicit column names, not '*'")
            if col not in seen:
                seen.add(col)
                normalized.append(col)
        projected = tuple(normalized)
        arrow_table = self.scan_table(
            database,
            table,
            row_filter=scope_filter,
            selected_fields=projected,
        )
        return arrow_table.select(normalized)

    def _current_snapshot_id(self, target) -> int | None:
        snapshot = target.current_snapshot()
        return int(snapshot.snapshot_id) if snapshot is not None else None

    def _run_with_commit_retries(
        self,
        table_fqn: str,
        fn: Callable[[], WriteResult],
    ) -> WriteResult:
        """Execute a catalog commit operation with exponential backoff on conflicts."""
        from pyiceberg.exceptions import CommitFailedException

        for attempt in range(self._max_commit_retries):
            try:
                return fn()
            except CommitFailedException as exc:
                self.invalidate_catalog_cache()
                if attempt >= self._max_commit_retries - 1:
                    raise
                delay = min(
                    self._retry_cap_seconds,
                    self._retry_base_seconds * (2**attempt),
                )
                delay += random.uniform(0.0, self._retry_base_seconds)
                logger.warning(
                    "Iceberg commit conflict for %s (attempt %d/%d), retrying in %.2fs: %s",
                    table_fqn,
                    attempt + 1,
                    self._max_commit_retries,
                    delay,
                    exc,
                )
                self._sleep(delay)

        raise RuntimeError(f"Exhausted commit retries for {table_fqn}")  # pragma: no cover

    def commit_batch(
        self,
        rows: Sequence[Mapping[str, Any]],
        spec: WriteSpec,
    ) -> WriteResult:
        """Commit one batch of rows to Iceberg without Trino."""
        batch_id = spec.batch_id or f"pyiceberg-{uuid.uuid4().hex[:16]}"
        deduped = deduplicate_rows(
            rows,
            spec.natural_key,
            policy=spec.dedup_policy,
            ignore_columns=spec.compare_ignore_columns,
        )
        rows_input = len(rows)
        rows_deduped = len(deduped)
        table_fqn = f"iceberg.{spec.database}.{spec.table}"

        def _once() -> WriteResult:
            if spec.mode == "replace_scope":
                return self._commit_replace_scope(
                    deduped,
                    spec=spec,
                    rows_input=rows_input,
                    rows_deduped=rows_deduped,
                    batch_id=batch_id,
                    table_fqn=table_fqn,
                )
            if spec.mode == "upsert_scope":
                return self._commit_upsert_scope(
                    deduped,
                    spec=spec,
                    rows_input=rows_input,
                    rows_deduped=rows_deduped,
                    batch_id=batch_id,
                    table_fqn=table_fqn,
                )
            return self._commit_append(
                deduped,
                spec=spec,
                rows_input=rows_input,
                rows_deduped=rows_deduped,
                batch_id=batch_id,
                table_fqn=table_fqn,
            )

        return self._run_with_commit_retries(table_fqn, _once)

    def commit_arrow_append(
        self,
        arrow_table: pa.Table,
        spec: WriteSpec,
    ) -> WriteResult:
        """Commit an Arrow Table directly in append mode without row-wise dicts."""
        if spec.mode != "append":
            raise ValueError(f"commit_arrow_append requires mode='append', got {spec.mode!r}")
        if spec.natural_key:
            raise ValueError("commit_arrow_append requires empty natural_key")
        batch_id = spec.batch_id or f"pyiceberg-{uuid.uuid4().hex[:16]}"
        rows_input = arrow_table.num_rows
        table_fqn = f"iceberg.{spec.database}.{spec.table}"
        return self._run_with_commit_retries(
            table_fqn,
            lambda: self._commit_arrow_append_once(
                arrow_table,
                spec=spec,
                rows_input=rows_input,
                batch_id=batch_id,
                table_fqn=table_fqn,
            ),
        )

    def _commit_arrow_append_once(
        self,
        arrow_table: pa.Table,
        *,
        spec: WriteSpec,
        rows_input: int,
        batch_id: str,
        table_fqn: str,
    ) -> WriteResult:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        target = self.load_table(spec.database, spec.table)
        if rows_input == 0:
            return WriteResult(
                table_fqn=table_fqn,
                mode=spec.mode,
                rows_input=0,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=0,
                skipped_idempotent=True,
                snapshot_id=self._current_snapshot_id(target),
                batch_id=batch_id,
            )

        aligned_arrow = align_arrow_table_to_schema(
            arrow_table, schema_to_pyarrow(target.schema())
        )
        props = {
            "dpf.source": spec.source,
            "dpf.operation": "raw-first-append",
            "dpf.batch_id": batch_id,
        }
        target.append(aligned_arrow, snapshot_properties=props)
        return WriteResult(
            table_fqn=table_fqn,
            mode=spec.mode,
            rows_input=rows_input,
            rows_deduped=rows_input,
            rows_written=aligned_arrow.num_rows,
            existing_scope_rows=0,
            skipped_idempotent=False,
            snapshot_id=self._current_snapshot_id(target),
            batch_id=batch_id,
        )

    def commit_upsert_scopes(
        self,
        scopes: Sequence[tuple[Mapping[str, Any], Sequence[Mapping[str, Any]]]],
        *,
        database: str,
        table: str,
        natural_key: Sequence[str],
        source: str,
        batch_id: str | None = None,
        dedup_policy: DedupPolicy = "keep_last",
        compare_ignore_columns: Sequence[str] = DEFAULT_COMPARE_IGNORE_COLUMNS,
    ) -> WriteResult:
        """Atomically upsert multiple disjoint scopes in a single Iceberg snapshot.

        Eliminates N× per-partition catalog metadata deepcopies and manifest rewrites
        when refreshing dozens or hundreds of partitions (e.g. ``sofascore_schedule``).
        """
        from pyiceberg.exceptions import CommitFailedException

        if not database or not database.strip():
            raise ValueError("database must not be empty")
        if not table or not table.strip():
            raise ValueError("table must not be empty")
        if not source or not source.strip():
            raise ValueError("source must not be empty")
        nk_tuple = tuple(natural_key)
        if not nk_tuple:
            raise ValueError("upsert_scope requires a non-empty natural_key")
        if any(not col or not col.strip() for col in nk_tuple):
            raise ValueError("natural_key must not contain empty column names")
        if dedup_policy not in {"keep_last", "fail_on_conflict"}:
            raise ValueError(f"Unsupported dedup_policy: {dedup_policy!r}")

        effective_batch_id = batch_id or f"pyiceberg-{uuid.uuid4().hex[:16]}"
        table_fqn = f"iceberg.{database}.{table}"

        if not scopes:
            target = self.load_table(database, table)
            return WriteResult(
                table_fqn=table_fqn,
                mode="upsert_scope",
                rows_input=0,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=0,
                skipped_idempotent=True,
                snapshot_id=self._current_snapshot_id(target),
                batch_id=effective_batch_id,
            )

        if len(scopes) == 1:
            only_filter, only_rows = scopes[0]
            return self.commit_batch(
                only_rows,
                WriteSpec(
                    database=database,
                    table=table,
                    mode="upsert_scope",
                    natural_key=nk_tuple,
                    scope_filter=dict(only_filter),
                    source=source,
                    batch_id=effective_batch_id,
                    dedup_policy=dedup_policy,
                    compare_ignore_columns=tuple(compare_ignore_columns),
                ),
            )

        scope_cols: tuple[str, ...] | None = None
        prepared_scopes: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
        rows_input = 0
        for raw_filter, raw_rows in scopes:
            if not raw_filter:
                raise ValueError("upsert_scope requires a non-empty scope_filter")
            sf = dict(raw_filter)
            # Validate filter values upfront via scope_filter_expression.
            scope_filter_expression(sf)
            cols_here = tuple(sorted(sf))
            if scope_cols is None:
                scope_cols = cols_here
            elif cols_here != scope_cols:
                raise ValueError(
                    f"commit_upsert_scopes requires identical scope_filter columns "
                    f"across scopes: expected {scope_cols}, got {cols_here}"
                )
            rows_input += len(raw_rows)
            deduped = deduplicate_rows(
                raw_rows,
                nk_tuple,
                policy=dedup_policy,
                ignore_columns=compare_ignore_columns,
            )
            for idx, row in enumerate(deduped):
                for col in scope_cols:
                    if col not in row:
                        raise ValueError(
                            f"upsert_scope row[{idx}] is missing scope column {col!r}"
                        )
                    if _normalize_scalar(row[col]) is None:
                        raise ValueError(
                            f"upsert_scope row[{idx}] scope column {col!r} must not be null/NaN"
                        )
                _normalize_key_tuple(row, nk_tuple)
            prepared_scopes.append((sf, deduped))

        assert scope_cols is not None
        for attempt in range(self._max_commit_retries):
            try:
                return self._commit_upsert_scopes_once(
                    prepared_scopes,
                    scope_cols=scope_cols,
                    database=database,
                    table=table,
                    natural_key=nk_tuple,
                    source=source,
                    batch_id=effective_batch_id,
                    dedup_policy=dedup_policy,
                    compare_ignore_columns=tuple(compare_ignore_columns),
                    rows_input=rows_input,
                    table_fqn=table_fqn,
                )
            except CommitFailedException as exc:
                self.invalidate_catalog_cache()
                if attempt >= self._max_commit_retries - 1:
                    raise
                delay = min(
                    self._retry_cap_seconds,
                    self._retry_base_seconds * (2**attempt),
                )
                delay += random.uniform(0.0, self._retry_base_seconds)
                logger.warning(
                    "Iceberg commit conflict for %s (attempt %d/%d), retrying in %.2fs: %s",
                    table_fqn,
                    attempt + 1,
                    self._max_commit_retries,
                    delay,
                    exc,
                )
                self._sleep(delay)

        raise RuntimeError(f"Exhausted commit retries for {table_fqn}")  # pragma: no cover

    def _commit_upsert_scopes_once(
        self,
        prepared_scopes: Sequence[tuple[dict[str, Any], list[dict[str, Any]]]],
        *,
        scope_cols: tuple[str, ...],
        database: str,
        table: str,
        natural_key: tuple[str, ...],
        source: str,
        batch_id: str,
        dedup_policy: DedupPolicy,
        compare_ignore_columns: tuple[str, ...],
        rows_input: int,
        table_fqn: str,
    ) -> WriteResult:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        target = self.load_table(database, table)
        target_pa_schema = schema_to_pyarrow(target.schema())
        schema_cols = frozenset(target_pa_schema.names)

        missing_scope = [col for col in scope_cols if col not in schema_cols]
        if missing_scope:
            raise ValueError(
                f"upsert_scope scope_filter columns not in {table_fqn} schema: {missing_scope}"
            )
        missing_nk = [col for col in natural_key if col not in schema_cols]
        if missing_nk:
            raise ValueError(
                f"upsert_scope natural_key columns not in {table_fqn} schema: {missing_nk}"
            )

        # Normalize scope keys via target schema and reject duplicate scopes.
        seen_scope_keys: set[tuple[Any, ...]] = set()
        non_empty_entries: list[
            tuple[tuple[Any, ...], dict[str, Any], pa.Table, set[tuple[Any, ...]]]
        ] = []
        total_aligned_incoming = 0

        for sf, deduped in prepared_scopes:
            exp_vals: list[Any] = []
            for col in scope_cols:
                exp_norm = _normalize_scalar(
                    _convert_column_values(
                        [sf[col]], target_pa_schema.field(col)
                    ).to_pylist()[0]
                )
                if exp_norm is None:
                    raise ValueError(
                        f"scope_filter column {col!r} must not coerce to null/NaN"
                    )
                exp_vals.append(exp_norm)
            scope_key = tuple(exp_vals)
            if scope_key in seen_scope_keys:
                raise ValueError(
                    f"commit_upsert_scopes received duplicate scope_filter {sf!r}"
                )
            seen_scope_keys.add(scope_key)

            if not deduped:
                continue

            incoming_arrow = rows_to_aligned_arrow(deduped, target_pa_schema)
            for col, exp_norm in zip(scope_cols, exp_vals):
                actual_values = incoming_arrow[col].to_pylist()
                for idx, raw_act in enumerate(actual_values):
                    act_norm = _normalize_scalar(raw_act)
                    if act_norm is None or act_norm != exp_norm:
                        raise ValueError(
                            f"upsert_scope row[{idx}] column {col!r}={act_norm!r} "
                            f"does not match scope_filter={exp_norm!r}"
                        )

            incoming_arrow, incoming_key_set = _deduplicate_aligned_arrow(
                incoming_arrow,
                natural_key,
                policy=dedup_policy,
                ignore_columns=compare_ignore_columns,
            )
            total_aligned_incoming += incoming_arrow.num_rows
            non_empty_entries.append((scope_key, sf, incoming_arrow, incoming_key_set))

        if not non_empty_entries:
            all_expr = _or_expressions(
                [scope_filter_expression(sf) for sf, _ in prepared_scopes]
            )
            unique_nk = tuple(dict.fromkeys(natural_key))
            existing_count = (
                target.scan(row_filter=all_expr, selected_fields=unique_nk)
                .to_arrow()
                .num_rows
            )
            return WriteResult(
                table_fqn=table_fqn,
                mode="upsert_scope",
                rows_input=rows_input,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=existing_count,
                skipped_idempotent=True,
                snapshot_id=self._current_snapshot_id(target),
                batch_id=batch_id,
            )

        props = {
            "dpf.source": source,
            "dpf.operation": "upsert-scope",
            "dpf.batch_id": batch_id,
        }

        probe_cols = tuple(dict.fromkeys((*scope_cols, *natural_key)))
        batch_expr = _or_expressions(
            [scope_filter_expression(sf) for _, sf, _, _ in non_empty_entries]
        )
        existing_keys_arrow = target.scan(
            row_filter=batch_expr, selected_fields=probe_cols
        ).to_arrow()
        existing_count = existing_keys_arrow.num_rows

        entries_by_scope = {
            scope_key: (sf, inc_arrow, inc_keys)
            for scope_key, sf, inc_arrow, inc_keys in non_empty_entries
        }
        overlap_scope_keys: set[tuple[Any, ...]] = set()
        if existing_count > 0:
            probe_schema = pa.schema(
                [target_pa_schema.field(col) for col in probe_cols]
            )
            existing_keys_aligned = existing_keys_arrow.select(
                list(probe_cols)
            ).cast(probe_schema)
            probe_data = {
                col: existing_keys_aligned[col].to_pylist() for col in probe_cols
            }
            for idx in range(existing_count):
                sk = tuple(
                    _normalize_scalar(probe_data[col][idx]) for col in scope_cols
                )
                if sk in overlap_scope_keys:
                    continue
                entry = entries_by_scope.get(sk)
                if entry is None:
                    continue
                nk_val = tuple(
                    _normalize_scalar(probe_data[col][idx]) for col in natural_key
                )
                if nk_val in entry[2]:
                    overlap_scope_keys.add(sk)

        pure_insert_arrows: list[pa.Table] = []
        overlap_entries: list[
            tuple[tuple[Any, ...], dict[str, Any], pa.Table, set[tuple[Any, ...]]]
        ] = []
        for entry in non_empty_entries:
            if entry[0] in overlap_scope_keys:
                overlap_entries.append(entry)
            else:
                pure_insert_arrows.append(entry[2])

        if not overlap_entries:
            merged_append = (
                pure_insert_arrows[0]
                if len(pure_insert_arrows) == 1
                else pa.concat_tables(pure_insert_arrows)
            )
            target.append(merged_append, snapshot_properties=props)
            refreshed = self.load_table(database, table)
            return WriteResult(
                table_fqn=table_fqn,
                mode="upsert_scope",
                rows_input=rows_input,
                rows_deduped=total_aligned_incoming,
                rows_written=merged_append.num_rows,
                existing_scope_rows=existing_count,
                skipped_idempotent=False,
                snapshot_id=self._current_snapshot_id(refreshed),
                batch_id=batch_id,
            )

        overlap_expr = _or_expressions(
            [scope_filter_expression(sf) for _, sf, _, _ in overlap_entries]
        )
        existing_overlap_raw = target.scan(row_filter=overlap_expr).to_arrow()
        existing_overlap_aligned = existing_overlap_raw.select(
            target_pa_schema.names
        ).cast(target_pa_schema)

        existing_indices_by_scope: dict[tuple[Any, ...], list[int]] = {}
        if existing_overlap_aligned.num_rows > 0:
            ov_scope_cols = {
                col: existing_overlap_aligned[col].to_pylist() for col in scope_cols
            }
            for idx in range(existing_overlap_aligned.num_rows):
                sk = tuple(
                    _normalize_scalar(ov_scope_cols[col][idx]) for col in scope_cols
                )
                existing_indices_by_scope.setdefault(sk, []).append(idx)

        ext_nk_data = {
            col: existing_overlap_aligned[col].to_pylist()
            for col in tuple(dict.fromkeys(natural_key))
        }

        changed_overlap_sfs: list[dict[str, Any]] = []
        write_parts: list[pa.Table] = []
        rows_written = 0

        for sk, sf, inc_arrow, inc_key_set in overlap_entries:
            scope_indices = existing_indices_by_scope.get(sk, ())
            if not scope_indices:
                pure_insert_arrows.append(inc_arrow)
                continue

            keep_indices: list[int] = []
            replace_indices: list[int] = []
            matched_keys: set[tuple[Any, ...]] = set()
            for idx in scope_indices:
                key = tuple(
                    _normalize_scalar(ext_nk_data[col][idx]) for col in natural_key
                )
                if key in inc_key_set:
                    replace_indices.append(idx)
                    matched_keys.add(key)
                else:
                    keep_indices.append(idx)

            if (
                len(replace_indices) == inc_arrow.num_rows
                and len(matched_keys) == inc_arrow.num_rows
            ):
                replaced_existing = existing_overlap_aligned.take(
                    pa.array(replace_indices, type=pa.int64())
                )
                if _canonical_arrow_rows(
                    replaced_existing, ignore_columns=compare_ignore_columns
                ) == _canonical_arrow_rows(
                    inc_arrow, ignore_columns=compare_ignore_columns
                ):
                    continue

            changed_overlap_sfs.append(sf)
            if keep_indices:
                write_parts.append(
                    existing_overlap_aligned.take(
                        pa.array(keep_indices, type=pa.int64())
                    )
                )
            write_parts.append(inc_arrow)
            rows_written += inc_arrow.num_rows

        for pure_arrow in pure_insert_arrows:
            write_parts.append(pure_arrow)
            rows_written += pure_arrow.num_rows

        if not changed_overlap_sfs and not pure_insert_arrows:
            return WriteResult(
                table_fqn=table_fqn,
                mode="upsert_scope",
                rows_input=rows_input,
                rows_deduped=total_aligned_incoming,
                rows_written=0,
                existing_scope_rows=existing_count,
                skipped_idempotent=True,
                snapshot_id=self._current_snapshot_id(target),
                batch_id=batch_id,
            )

        merged_arrow = (
            write_parts[0] if len(write_parts) == 1 else pa.concat_tables(write_parts)
        )

        if not changed_overlap_sfs:
            target.append(merged_arrow, snapshot_properties=props)
        else:
            overwrite_expr = _or_expressions(
                [scope_filter_expression(sf) for sf in changed_overlap_sfs]
            )
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore",
                    message="Delete operation did not match any records",
                    category=UserWarning,
                )
                target.overwrite(
                    merged_arrow,
                    overwrite_filter=overwrite_expr,
                    snapshot_properties=props,
                )

        refreshed = self.load_table(database, table)
        return WriteResult(
            table_fqn=table_fqn,
            mode="upsert_scope",
            rows_input=rows_input,
            rows_deduped=total_aligned_incoming,
            rows_written=rows_written,
            existing_scope_rows=existing_count,
            skipped_idempotent=False,
            snapshot_id=self._current_snapshot_id(refreshed),
            batch_id=batch_id,
        )

    @staticmethod
    def _validate_replace_scope_alignment(
        rows: Sequence[Mapping[str, Any]],
        scope_filter: Mapping[str, Any],
    ) -> None:
        expected = {col: _normalize_scalar(val) for col, val in scope_filter.items()}
        for idx, row in enumerate(rows):
            for col, exp_val in expected.items():
                if col not in row:
                    raise ValueError(
                        f"replace_scope row[{idx}] is missing scope column {col!r}"
                    )
                actual = _normalize_scalar(row[col])
                if actual != exp_val:
                    raise ValueError(
                        f"replace_scope row[{idx}] column {col!r}={actual!r} "
                        f"does not match scope_filter={exp_val!r}"
                    )

    @staticmethod
    def _count_scope_rows(
        target,
        expr,
        *,
        natural_key: Sequence[str] = (),
    ) -> int:
        fields = tuple(field.name for field in target.schema().fields)
        if not fields:
            raise ValueError("Cannot count rows on a table with an empty schema")
        field_set = frozenset(fields)
        count_col = next((col for col in natural_key if col in field_set), fields[0])
        reader = target.scan(
            row_filter=expr,
            selected_fields=(count_col,),
        ).to_arrow_batch_reader()
        return sum(batch.num_rows for batch in reader)

    def _commit_replace_scope(
        self,
        deduped: list[dict[str, Any]],
        *,
        spec: WriteSpec,
        rows_input: int,
        rows_deduped: int,
        batch_id: str,
        table_fqn: str,
    ) -> WriteResult:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        if deduped:
            self._validate_replace_scope_alignment(deduped, spec.scope_filter)

        target = self.load_table(spec.database, spec.table)
        expr = scope_filter_expression(spec.scope_filter)
        existing_count = self._count_scope_rows(
            target, expr, natural_key=spec.natural_key
        )

        if rows_deduped == 0:
            if not spec.allow_empty_replace:
                raise CompletenessGuardError(
                    f"{table_fqn}: empty replacement refused for scope {dict(spec.scope_filter)}"
                )
            if existing_count == 0:
                return WriteResult(
                    table_fqn=table_fqn,
                    mode=spec.mode,
                    rows_input=rows_input,
                    rows_deduped=0,
                    rows_written=0,
                    existing_scope_rows=0,
                    skipped_idempotent=True,
                    snapshot_id=self._current_snapshot_id(target),
                    batch_id=batch_id,
                )
        elif existing_count > 0 and rows_deduped < spec.min_replace_ratio * existing_count:
            raise CompletenessGuardError(
                f"{table_fqn}: replacement has {rows_deduped} rows < "
                f"{spec.min_replace_ratio:.0%} of existing {existing_count} rows "
                f"for scope {dict(spec.scope_filter)}"
            )

        target_pa_schema = schema_to_pyarrow(target.schema())
        aligned_arrow = rows_to_aligned_arrow(deduped, target_pa_schema)

        if existing_count == rows_deduped and existing_count > 0:
            existing_arrow = target.scan(row_filter=expr).to_arrow()
            existing_canon = _canonical_arrow_rows(
                existing_arrow, ignore_columns=spec.compare_ignore_columns
            )
            incoming_canon = _canonical_arrow_rows(
                aligned_arrow, ignore_columns=spec.compare_ignore_columns
            )
            if existing_canon == incoming_canon:
                return WriteResult(
                    table_fqn=table_fqn,
                    mode=spec.mode,
                    rows_input=rows_input,
                    rows_deduped=rows_deduped,
                    rows_written=0,
                    existing_scope_rows=existing_count,
                    skipped_idempotent=True,
                    snapshot_id=self._current_snapshot_id(target),
                    batch_id=batch_id,
                )

        props = {
            "dpf.source": spec.source,
            "dpf.operation": "replace-scope",
            "dpf.batch_id": batch_id,
        }
        with target.transaction() as tx:
            if existing_count > 0:
                tx.delete(expr, snapshot_properties=props)
            if aligned_arrow.num_rows > 0:
                tx.append(aligned_arrow, snapshot_properties=props)

        refreshed = self.load_table(spec.database, spec.table)
        return WriteResult(
            table_fqn=table_fqn,
            mode=spec.mode,
            rows_input=rows_input,
            rows_deduped=rows_deduped,
            rows_written=aligned_arrow.num_rows,
            existing_scope_rows=existing_count,
            skipped_idempotent=False,
            snapshot_id=self._current_snapshot_id(refreshed),
            batch_id=batch_id,
        )

    def _commit_upsert_scope(
        self,
        deduped: list[dict[str, Any]],
        *,
        spec: WriteSpec,
        rows_input: int,
        rows_deduped: int,
        batch_id: str,
        table_fqn: str,
    ) -> WriteResult:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        expr = scope_filter_expression(spec.scope_filter)
        if deduped:
            for idx, row in enumerate(deduped):
                for col in spec.scope_filter:
                    if col not in row:
                        raise ValueError(
                            f"upsert_scope row[{idx}] is missing scope column {col!r}"
                        )
                    if _normalize_scalar(row[col]) is None:
                        raise ValueError(
                            f"upsert_scope row[{idx}] scope column {col!r} must not be null/NaN"
                        )
                _normalize_key_tuple(row, spec.natural_key)

        target = self.load_table(spec.database, spec.table)
        target_pa_schema = schema_to_pyarrow(target.schema())
        schema_cols = frozenset(target_pa_schema.names)

        missing_scope = [col for col in spec.scope_filter if col not in schema_cols]
        if missing_scope:
            raise ValueError(
                f"upsert_scope scope_filter columns not in {table_fqn} schema: {missing_scope}"
            )
        missing_nk = [col for col in spec.natural_key if col not in schema_cols]
        if missing_nk:
            raise ValueError(
                f"upsert_scope natural_key columns not in {table_fqn} schema: {missing_nk}"
            )

        if rows_deduped == 0:
            existing_count = self._count_scope_rows(
                target, expr, natural_key=spec.natural_key
            )
            return WriteResult(
                table_fqn=table_fqn,
                mode=spec.mode,
                rows_input=rows_input,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=existing_count,
                skipped_idempotent=True,
                snapshot_id=self._current_snapshot_id(target),
                batch_id=batch_id,
            )

        incoming_arrow = rows_to_aligned_arrow(deduped, target_pa_schema)
        for col, raw_exp in spec.scope_filter.items():
            exp_norm = _normalize_scalar(
                _convert_column_values(
                    [raw_exp], target_pa_schema.field(col)
                ).to_pylist()[0]
            )
            if exp_norm is None:
                raise ValueError(
                    f"scope_filter column {col!r} must not coerce to null/NaN"
                )
            actual_values = incoming_arrow[col].to_pylist()
            for idx, raw_act in enumerate(actual_values):
                act_norm = _normalize_scalar(raw_act)
                if act_norm is None or act_norm != exp_norm:
                    raise ValueError(
                        f"upsert_scope row[{idx}] column {col!r}={act_norm!r} "
                        f"does not match scope_filter={exp_norm!r}"
                    )

        incoming_arrow, incoming_key_set = _deduplicate_aligned_arrow(
            incoming_arrow,
            spec.natural_key,
            policy=spec.dedup_policy,
            ignore_columns=spec.compare_ignore_columns,
        )

        props = {
            "dpf.source": spec.source,
            "dpf.operation": "upsert-scope",
            "dpf.batch_id": batch_id,
        }

        unique_nk = tuple(dict.fromkeys(spec.natural_key))
        existing_keys_arrow = target.scan(
            row_filter=expr, selected_fields=unique_nk
        ).to_arrow()
        existing_count = existing_keys_arrow.num_rows

        has_key_overlap = False
        if existing_count > 0:
            key_pa_schema = pa.schema(
                [target_pa_schema.field(col) for col in unique_nk]
            )
            existing_keys_aligned = existing_keys_arrow.select(
                list(unique_nk)
            ).cast(key_pa_schema)
            probe_cols = {
                col: existing_keys_aligned[col].to_pylist()
                for col in unique_nk
            }
            for idx in range(existing_count):
                key = tuple(
                    _normalize_scalar(probe_cols[col][idx])
                    for col in spec.natural_key
                )
                if key in incoming_key_set:
                    has_key_overlap = True
                    break

        if not has_key_overlap:
            # Fast-append path: zero existing keys collide with incoming_arrow, so
            # appending is semantically identical to rewriting the whole scope while
            # avoiding full-width reads and manifest-wide target.overwrite() scans.
            # Iceberg's AssertRefSnapshotId OCC check still rejects concurrent commits
            # with CommitFailedException so the retry loop reloads and re-checks keys.
            target.append(incoming_arrow, snapshot_properties=props)
            refreshed = self.load_table(spec.database, spec.table)
            return WriteResult(
                table_fqn=table_fqn,
                mode=spec.mode,
                rows_input=rows_input,
                rows_deduped=incoming_arrow.num_rows,
                rows_written=incoming_arrow.num_rows,
                existing_scope_rows=existing_count,
                skipped_idempotent=False,
                snapshot_id=self._current_snapshot_id(refreshed),
                batch_id=batch_id,
            )

        existing_raw = target.scan(row_filter=expr).to_arrow()
        existing_count = existing_raw.num_rows

        if existing_count == 0:
            merged_arrow = incoming_arrow
        else:
            existing_aligned = existing_raw.select(target_pa_schema.names).cast(
                target_pa_schema
            )
            ext_key_cols = {
                col: existing_aligned[col].to_pylist() for col in spec.natural_key
            }
            keep_indices: list[int] = []
            replace_indices: list[int] = []
            matched_keys: set[tuple[Any, ...]] = set()
            for idx in range(existing_count):
                key = tuple(
                    _normalize_scalar(ext_key_cols[col][idx]) for col in spec.natural_key
                )
                if key in incoming_key_set:
                    replace_indices.append(idx)
                    matched_keys.add(key)
                else:
                    keep_indices.append(idx)

            if (
                len(replace_indices) == incoming_arrow.num_rows
                and len(matched_keys) == incoming_arrow.num_rows
            ):
                replaced_existing = existing_aligned.take(
                    pa.array(replace_indices, type=pa.int64())
                )
                if _canonical_arrow_rows(
                    replaced_existing, ignore_columns=spec.compare_ignore_columns
                ) == _canonical_arrow_rows(
                    incoming_arrow, ignore_columns=spec.compare_ignore_columns
                ):
                    return WriteResult(
                        table_fqn=table_fqn,
                        mode=spec.mode,
                        rows_input=rows_input,
                        rows_deduped=incoming_arrow.num_rows,
                        rows_written=0,
                        existing_scope_rows=existing_count,
                        skipped_idempotent=True,
                        snapshot_id=self._current_snapshot_id(target),
                        batch_id=batch_id,
                    )

            if not keep_indices:
                merged_arrow = incoming_arrow
            else:
                kept_existing = existing_aligned.take(
                    pa.array(keep_indices, type=pa.int64())
                )
                merged_arrow = pa.concat_tables([kept_existing, incoming_arrow])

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

        refreshed = self.load_table(spec.database, spec.table)
        return WriteResult(
            table_fqn=table_fqn,
            mode=spec.mode,
            rows_input=rows_input,
            rows_deduped=incoming_arrow.num_rows,
            rows_written=incoming_arrow.num_rows,
            existing_scope_rows=existing_count,
            skipped_idempotent=False,
            snapshot_id=self._current_snapshot_id(refreshed),
            batch_id=batch_id,
        )

    def _commit_append(
        self,
        deduped: list[dict[str, Any]],
        *,
        spec: WriteSpec,
        rows_input: int,
        rows_deduped: int,
        batch_id: str,
        table_fqn: str,
    ) -> WriteResult:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        target = self.load_table(spec.database, spec.table)
        if rows_deduped == 0:
            return WriteResult(
                table_fqn=table_fqn,
                mode=spec.mode,
                rows_input=rows_input,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=0,
                skipped_idempotent=True,
                snapshot_id=self._current_snapshot_id(target),
                batch_id=batch_id,
            )

        existing_count = 0
        to_write = deduped
        if spec.natural_key:
            scan_kwargs: dict[str, Any] = {"selected_fields": spec.natural_key}
            if spec.scope_filter:
                scan_kwargs["row_filter"] = scope_filter_expression(spec.scope_filter)
            existing_keys_arrow = target.scan(**scan_kwargs).to_arrow()
            existing_count = existing_keys_arrow.num_rows
            if existing_count > 0:
                key_cols = {
                    col: existing_keys_arrow[col].to_pylist()
                    for col in spec.natural_key
                }
                existing_key_set = {
                    tuple(_normalize_scalar(key_cols[col][idx]) for col in spec.natural_key)
                    for idx in range(existing_count)
                }
                to_write = [
                    row
                    for row in deduped
                    if _normalize_key_tuple(row, spec.natural_key) not in existing_key_set
                ]

        if not to_write:
            return WriteResult(
                table_fqn=table_fqn,
                mode=spec.mode,
                rows_input=rows_input,
                rows_deduped=rows_deduped,
                rows_written=0,
                existing_scope_rows=existing_count,
                skipped_idempotent=True,
                snapshot_id=self._current_snapshot_id(target),
                batch_id=batch_id,
            )

        aligned_arrow = rows_to_aligned_arrow(to_write, schema_to_pyarrow(target.schema()))
        props = {
            "dpf.source": spec.source,
            "dpf.operation": "raw-first-append",
            "dpf.batch_id": batch_id,
        }
        target.append(aligned_arrow, snapshot_properties=props)
        return WriteResult(
            table_fqn=table_fqn,
            mode=spec.mode,
            rows_input=rows_input,
            rows_deduped=rows_deduped,
            rows_written=aligned_arrow.num_rows,
            existing_scope_rows=existing_count,
            skipped_idempotent=False,
            snapshot_id=self._current_snapshot_id(target),
            batch_id=batch_id,
        )
