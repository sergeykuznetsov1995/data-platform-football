"""Partition-scoped Bronze MERGEs and optional zero-Trino PyIceberg Bronze writes."""

from __future__ import annotations

import base64
import logging
import math
import os
from datetime import date, datetime, timezone
from typing import Any, Callable, Mapping, Sequence

import pyarrow as pa

from scrapers.base.iceberg_writer import IcebergWriter, _pyiceberg_s3_properties
from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    CompletenessGuardError,
    PyIcebergBronzeWriter,
    WriteSpec,
    _canonical_arrow_rows,
    _normalize_scalar,
    _or_expressions,
    rows_to_aligned_arrow,
    scope_filter_expression,
)
from scrapers.base.trino_manager import TrinoTableManager
from scrapers.sofascore.partition_keys import assert_canonical_leagues

logger = logging.getLogger(__name__)

BRONZE_WRITER_ENV = "SOFASCORE_BRONZE_WRITER"
BRONZE_WRITER_TRINO = "trino"
BRONZE_WRITER_PYICEBERG = "pyiceberg"
_VALID_BRONZE_WRITERS = frozenset({BRONZE_WRITER_TRINO, BRONZE_WRITER_PYICEBERG})

REJECTED_ROWS_TABLE = "sofascore_rejected_rows"
OPS_MANIFEST_TABLE = "sofascore_capture_manifest"

# These tables use identity partitions (league, season) and include both
# columns in their natural keys. rejected_rows has a different natural key;
# the ops capture manifest has different partition columns. Neither is scoped.
PARTITION_SCOPED_TABLES = frozenset({
    "sofascore_schedule",
    "sofascore_league_table",
    "sofascore_match_stats",
    "sofascore_event_shotmap",
    "sofascore_venue",
    "sofascore_events",
    "sofascore_event_participants",
    "sofascore_incidents",
    "sofascore_lineups",
    "sofascore_event_player_stats",
    "sofascore_player_ratings",
    "sofascore_match_capture_status",
    "sofascore_player_universe",
    "sofascore_player_profile",
    "sofascore_player_season_stats",
    "sofascore_rounds",
    "sofascore_cup_trees",
    "sofascore_participants",
    "sofascore_referee_profile",
})

# All 20 SofaScore Bronze tables eligible for the PyIceberg writer path.
BRONZE_PYICEBERG_TABLES = PARTITION_SCOPED_TABLES | frozenset({REJECTED_ROWS_TABLE})

_DEFAULT_PARTITION_COLS = ("league", "season")
_OPS_MANIFEST_PARTITION_COLS = ("source_tournament_id", "source_season_id")


def sofascore_bronze_writer_backend(environ: Mapping[str, str] | None = None) -> str:
    """Return the configured SofaScore Bronze writer backend ('pyiceberg' default, or 'trino')."""
    env = os.environ if environ is None else environ
    raw = str(env.get(BRONZE_WRITER_ENV, "")).strip().lower()
    if not raw:
        return BRONZE_WRITER_PYICEBERG
    if raw not in _VALID_BRONZE_WRITERS:
        raise ValueError(
            f"Unsupported {BRONZE_WRITER_ENV} value: {raw!r}; "
            f"expected one of {sorted(_VALID_BRONZE_WRITERS)}"
        )
    return raw


def use_pyiceberg_bronze_writer(environ: Mapping[str, str] | None = None) -> bool:
    """Return True when SofaScore Bronze/manifest I/O should bypass Trino via PyIceberg."""
    return sofascore_bronze_writer_backend(environ) == BRONZE_WRITER_PYICEBERG


def get_sofascore_pyiceberg_writer(
    *,
    catalog_factory: Callable[[], Any] | None = None,
) -> PyIcebergBronzeWriter:
    """Construct a SofaScore PyIcebergBronzeWriter without touching Trino."""
    if catalog_factory is None:
        _pyiceberg_s3_properties(os.environ)
    return PyIcebergBronzeWriter(
        catalog_factory=catalog_factory,
        catalog_name="sofascore_pyiceberg_writer",
    )


def _is_null_like(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        import pandas as pd

        if value is pd.NaT or pd.isna(value):
            return True
    except Exception:
        pass
    return False


def _sanitize_arrow_type(arrow_type: pa.DataType) -> pa.DataType:
    if pa.types.is_null(arrow_type):
        return pa.string()
    if pa.types.is_large_string(arrow_type):
        return pa.string()
    if pa.types.is_large_binary(arrow_type):
        return pa.binary()
    if pa.types.is_int32(arrow_type):
        return pa.int32()
    if (
        pa.types.is_int8(arrow_type)
        or pa.types.is_int16(arrow_type)
        or pa.types.is_uint8(arrow_type)
        or pa.types.is_uint16(arrow_type)
        or pa.types.is_uint32(arrow_type)
        or pa.types.is_uint64(arrow_type)
        or pa.types.is_int64(arrow_type)
    ):
        return pa.int64()
    if pa.types.is_float32(arrow_type):
        return pa.float32()
    if pa.types.is_float16(arrow_type) or pa.types.is_floating(arrow_type):
        return pa.float64()
    if pa.types.is_timestamp(arrow_type):
        return pa.timestamp("us", tz=arrow_type.tz)
    if pa.types.is_date(arrow_type):
        return pa.date32()
    if pa.types.is_boolean(arrow_type):
        return pa.bool_()
    if pa.types.is_string(arrow_type):
        return pa.string()
    if pa.types.is_binary(arrow_type):
        return pa.binary()
    return arrow_type


def _sanitize_arrow_schema_for_iceberg(arrow_schema: pa.Schema) -> pa.Schema:
    """Normalize Arrow column types into nullable Iceberg-compatible Arrow fields."""
    fields = [
        pa.field(field.name, _sanitize_arrow_type(field.type), nullable=True)
        for field in arrow_schema
    ]
    return pa.schema(fields)


def _coerce_row_value_for_arrow_type(value: Any, target_type: pa.DataType) -> Any:
    """Coerce a Python/pandas cell value to match the target Iceberg Arrow type."""
    if _is_null_like(value):
        return None
    if pa.types.is_timestamp(target_type):
        if hasattr(value, "to_pydatetime"):
            value = value.to_pydatetime()
        return value
    if pa.types.is_date(target_type):
        if hasattr(value, "to_pydatetime"):
            value = value.to_pydatetime().date()
        elif isinstance(value, datetime):
            return value.date()
        return value
    if pa.types.is_integer(target_type):
        if isinstance(value, bool):
            return value
        if isinstance(value, float) and value.is_integer():
            return int(value)
        return value
    if pa.types.is_floating(target_type):
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return float(value)
        return value
    if pa.types.is_string(target_type) or pa.types.is_large_string(target_type):
        return str(value)
    return value


def _normalize_rows_for_schema(
    rows: Sequence[Mapping[str, Any]],
    target_schema: pa.Schema,
) -> list[dict[str, Any]]:
    field_types = {field.name: field.type for field in target_schema}
    normalized: list[dict[str, Any]] = []
    for raw in rows:
        row: dict[str, Any] = {}
        for col, val in raw.items():
            target_type = field_types.get(col)
            if target_type is not None:
                row[col] = _coerce_row_value_for_arrow_type(val, target_type)
            else:
                row[col] = None if _is_null_like(val) else val
        normalized.append(row)
    return normalized


def _parse_iso_datetime_safe(value: str) -> datetime | None:
    if len(value) < 19 or ("T" not in value and " " not in value):
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def _normalize_compare_value(value: Any) -> Any:
    if _is_null_like(value):
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return ("bytes", base64.b64encode(bytes(value)).decode("ascii"))
    if isinstance(value, datetime):
        dt = value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
        return ("dt", dt.isoformat(timespec="microseconds"))
    if isinstance(value, date):
        return ("date", value.isoformat())
    if isinstance(value, str):
        parsed = _parse_iso_datetime_safe(value)
        if parsed is not None:
            dt = (
                parsed.astimezone(timezone.utc).replace(tzinfo=None)
                if parsed.tzinfo
                else parsed
            )
            return ("dt", dt.isoformat(timespec="microseconds"))
        return value
    return value


def _coerce_scope_value(value: Any, target_type: pa.DataType, col: str) -> Any:
    coerced = _coerce_row_value_for_arrow_type(value, target_type)
    if coerced is None:
        raise ValueError(f"Scope column {col!r} must not be null/NaN")
    if isinstance(coerced, datetime):
        return coerced.astimezone(timezone.utc).replace(tzinfo=None) if coerced.tzinfo else coerced
    return coerced


def _group_rows_by_scope(
    rows: Sequence[dict[str, Any]],
    scope_cols: Sequence[str],
    target_schema: pa.Schema,
) -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
    if not scope_cols:
        raise ValueError("scope_cols must not be empty")
    field_types = {field.name: field.type for field in target_schema}
    for col in scope_cols:
        if col not in field_types:
            raise ValueError(f"Scope column {col!r} is missing from target Iceberg schema")

    grouped: dict[tuple[Any, ...], tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    ordered_keys: list[tuple[Any, ...]] = []
    for row in rows:
        scope_map: dict[str, Any] = {}
        key_parts: list[Any] = []
        for col in scope_cols:
            if col not in row:
                raise ValueError(f"Row is missing required partition/scope column {col!r}")
            coerced = _coerce_scope_value(row[col], field_types[col], col)
            scope_map[col] = coerced
            key_parts.append(coerced)
        scope_key = tuple(key_parts)
        if scope_key not in grouped:
            ordered_keys.append(scope_key)
            grouped[scope_key] = (scope_map, [])
        grouped[scope_key][1].append(row)
    return [grouped[key] for key in ordered_keys]


def _ensure_and_evolve_pyiceberg_table(
    pywriter: PyIcebergBronzeWriter,
    database: str,
    table: str,
    sanitized_schema: pa.Schema,
    partition_cols: Sequence[str],
):
    from pyiceberg.exceptions import CommitFailedException, NoSuchTableError

    try:
        target = pywriter.load_table(database, table)
    except NoSuchTableError:
        pywriter.ensure_table(
            database,
            table,
            sanitized_schema,
            partition_columns=tuple(partition_cols),
        )
        target = pywriter.load_table(database, table)

    for attempt in range(pywriter._max_commit_retries):
        existing_cols = {field.name.lower() for field in target.schema().fields}
        missing_fields = [
            field for field in sanitized_schema if field.name.lower() not in existing_cols
        ]
        if not missing_fields:
            return target
        try:
            with target.update_schema() as update:
                for field in missing_fields:
                    iceberg_field = PyIcebergBronzeWriter._arrow_schema_to_iceberg(
                        pa.schema([field])
                    ).fields[0]
                    update.add_column(
                        field.name,
                        iceberg_field.field_type,
                        required=False,
                    )
            return pywriter.load_table(database, table)
        except CommitFailedException:
            if attempt >= pywriter._max_commit_retries - 1:
                raise
            target = pywriter.load_table(database, table)
    return target


class SofaScoreTrinoTableManager(TrinoTableManager):
    def insert_dataframe_atomic(self, schema, table, df, **kwargs):
        if schema == "bronze" and table in PARTITION_SCOPED_TABLES and kwargs.get("merge_keys"):
            assert_canonical_leagues(df)
            kwargs["merge_partition_cols"] = ["league", "season"]
        return super().insert_dataframe_atomic(schema, table, df, **kwargs)


class SofaScoreIcebergWriter(IcebergWriter):
    def __init__(
        self,
        trino_host: str | None = None,
        trino_port: int | None = None,
        catalog: str = "iceberg",
        *,
        bronze_writer_backend: str | None = None,
        pyiceberg_writer: PyIcebergBronzeWriter | None = None,
        catalog_factory=None,
    ):
        if bronze_writer_backend is not None:
            normalized = str(bronze_writer_backend).strip().lower()
            if normalized not in _VALID_BRONZE_WRITERS:
                raise ValueError(
                    f"Unsupported bronze_writer_backend={bronze_writer_backend!r}; "
                    f"expected one of {sorted(_VALID_BRONZE_WRITERS)}"
                )
            self._bronze_writer_backend: str | None = normalized
        else:
            self._bronze_writer_backend = None
        self._pyiceberg_writer = pyiceberg_writer
        self._catalog_factory = catalog_factory
        super().__init__(trino_host=trino_host, trino_port=trino_port, catalog=catalog)

    def _get_trino_manager(self):
        if self._trino_manager is None:
            self._trino_manager = SofaScoreTrinoTableManager(
                host=self.trino_host,
                port=self.trino_port,
                catalog=self.catalog,
            )
        return self._trino_manager

    def uses_pyiceberg(self, *, database: str, table: str) -> bool:
        """Return True if writes to ``database.table`` should use PyIceberg."""
        supported = (
            (database == "bronze" and table in BRONZE_PYICEBERG_TABLES)
            or (database == "ops" and table == OPS_MANIFEST_TABLE)
        )
        if not supported:
            return False
        if self._bronze_writer_backend is not None:
            return self._bronze_writer_backend == BRONZE_WRITER_PYICEBERG
        return use_pyiceberg_bronze_writer()

    def _get_pyiceberg_writer(self) -> PyIcebergBronzeWriter:
        if self._pyiceberg_writer is None:
            self._pyiceberg_writer = get_sofascore_pyiceberg_writer(
                catalog_factory=self._catalog_factory,
            )
        return self._pyiceberg_writer

    def write_dataframe(
        self,
        df,
        database: str,
        table: str,
        partition_spec=None,
        mode: str = "append",
        add_metadata: bool = True,
        source: str | None = None,
        delete_filter: str | None = None,
        merge_keys: Sequence[str] | None = None,
        bulk_arrow: bool = False,
        *,
        replace_partitions: Sequence[str] | None = None,
        min_replace_ratio: float | None = None,
        replace_guard_key: str | None = None,
    ) -> str:
        if not self.uses_pyiceberg(database=database, table=table):
            if (
                replace_partitions is not None
                or min_replace_ratio is not None
                or replace_guard_key is not None
            ):
                raise ValueError(
                    "replace_partitions/min_replace_ratio/replace_guard_key are only "
                    "handled by SofaScoreIcebergWriter in pyiceberg mode"
                )
            return super().write_dataframe(
                df=df,
                database=database,
                table=table,
                partition_spec=partition_spec,
                mode=mode,
                add_metadata=add_metadata,
                source=source,
                delete_filter=delete_filter,
                merge_keys=merge_keys,
                bulk_arrow=bulk_arrow,
            )

        return self._write_dataframe_pyiceberg(
            df=df,
            database=database,
            table=table,
            partition_spec=partition_spec,
            mode=mode,
            add_metadata=add_metadata,
            source=source,
            delete_filter=delete_filter,
            merge_keys=merge_keys,
            bulk_arrow=bulk_arrow,
            replace_partitions=replace_partitions,
            min_replace_ratio=min_replace_ratio,
            replace_guard_key=replace_guard_key,
        )

    def _write_dataframe_pyiceberg(
        self,
        *,
        df,
        database: str,
        table: str,
        partition_spec,
        mode: str,
        add_metadata: bool,
        source: str | None,
        delete_filter: str | None,
        merge_keys: Sequence[str] | None,
        bulk_arrow: bool,
        replace_partitions: Sequence[str] | None,
        min_replace_ratio: float | None,
        replace_guard_key: str | None,
    ) -> str:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        if mode != "append":
            raise ValueError(
                f"SofaScore PyIceberg Bronze writer only supports mode='append', got {mode!r}"
            )
        if delete_filter is not None or bulk_arrow:
            raise ValueError(
                "SofaScore PyIceberg Bronze writer does not accept raw SQL delete_filter or bulk_arrow"
            )
        if merge_keys and replace_partitions:
            raise ValueError("merge_keys and replace_partitions are mutually exclusive")
        if df.empty:
            logger.warning("Empty DataFrame, skipping write to %s.%s", database, table)
            return f"{self.catalog}.{database}.{table}"

        if database == "bronze" and table in PARTITION_SCOPED_TABLES:
            assert_canonical_leagues(df)

        if add_metadata:
            df = self._add_metadata_columns(df, source or table)

        default_partitions = (
            _OPS_MANIFEST_PARTITION_COLS
            if database == "ops" and table == OPS_MANIFEST_TABLE
            else _DEFAULT_PARTITION_COLS
        )
        partition_cols = (
            [col for col, _ in partition_spec]
            if partition_spec
            else list(default_partitions)
        )
        arrow_table = self._pandas_to_arrow(df)
        sanitized_schema = _sanitize_arrow_schema_for_iceberg(arrow_table.schema)

        pywriter = self._get_pyiceberg_writer()
        target = _ensure_and_evolve_pyiceberg_table(
            pywriter,
            database,
            table,
            sanitized_schema,
            partition_cols,
        )
        target_pa_schema = schema_to_pyarrow(target.schema())
        normalized_rows = _normalize_rows_for_schema(
            arrow_table.to_pylist(),
            target_pa_schema,
        )

        scope_cols = tuple(replace_partitions) if replace_partitions else tuple(partition_cols)
        scoped_batches = _group_rows_by_scope(normalized_rows, scope_cols, target_pa_schema)
        effective_source = source or "sofascore"

        if merge_keys and len(scoped_batches) > 1:
            compare_ignore = (
                ()
                if database == "ops" and table == OPS_MANIFEST_TABLE
                else DEFAULT_COMPARE_IGNORE_COLUMNS
            )
            pywriter.commit_upsert_scopes(
                scoped_batches,
                database=database,
                table=table,
                natural_key=tuple(merge_keys),
                source=effective_source,
                compare_ignore_columns=compare_ignore,
            )
            return f"{self.catalog}.{database}.{table}"

        if replace_partitions and len(scoped_batches) > 1:
            self._commit_replace_scopes(
                pywriter=pywriter,
                database=database,
                table=table,
                scoped_batches=scoped_batches,
                scope_cols=scope_cols,
                source=effective_source,
                min_replace_ratio=min_replace_ratio,
                replace_guard_key=replace_guard_key,
            )
            return f"{self.catalog}.{database}.{table}"

        for scope_filter, scope_rows in scoped_batches:
            if replace_partitions:
                self._commit_replace_scope(
                    pywriter=pywriter,
                    database=database,
                    table=table,
                    scope_filter=scope_filter,
                    scope_rows=scope_rows,
                    source=effective_source,
                    min_replace_ratio=min_replace_ratio,
                    replace_guard_key=replace_guard_key,
                )
            elif merge_keys:
                compare_ignore = (
                    ()
                    if database == "ops" and table == OPS_MANIFEST_TABLE
                    else DEFAULT_COMPARE_IGNORE_COLUMNS
                )
                spec = WriteSpec(
                    database=database,
                    table=table,
                    mode="upsert_scope",
                    natural_key=tuple(merge_keys),
                    scope_filter=scope_filter,
                    source=effective_source,
                    compare_ignore_columns=compare_ignore,
                )
                pywriter.commit_batch(scope_rows, spec)
            else:
                spec = WriteSpec(
                    database=database,
                    table=table,
                    mode="append",
                    natural_key=(),
                    scope_filter=scope_filter,
                    source=effective_source,
                )
                pywriter.commit_batch(scope_rows, spec)

        return f"{self.catalog}.{database}.{table}"

    @staticmethod
    def _commit_replace_scope(
        *,
        pywriter: PyIcebergBronzeWriter,
        database: str,
        table: str,
        scope_filter: dict[str, Any],
        scope_rows: list[dict[str, Any]],
        source: str,
        min_replace_ratio: float | None,
        replace_guard_key: str | None,
    ) -> None:
        from scrapers.base.base_scraper import ReplaceGuardError

        if min_replace_ratio is not None and (
            isinstance(min_replace_ratio, bool)
            or not isinstance(min_replace_ratio, (int, float))
            or not math.isfinite(min_replace_ratio)
            or not 0.0 < float(min_replace_ratio) <= 1.0
        ):
            raise ValueError(
                f"min_replace_ratio must be in (0, 1], got {min_replace_ratio!r}"
            )

        if replace_guard_key is not None and min_replace_ratio is not None:
            existing_arrow = pywriter.scan_keys(
                database,
                table,
                (replace_guard_key,),
                scope_filter=scope_filter,
            )
            existing_values = {
                _normalize_compare_value(v)
                for v in existing_arrow[replace_guard_key].to_pylist()
                if not _is_null_like(v)
            }
            if existing_values:
                new_values = {
                    _normalize_compare_value(row.get(replace_guard_key))
                    for row in scope_rows
                    if not _is_null_like(row.get(replace_guard_key))
                }
                if len(new_values) < float(min_replace_ratio) * len(existing_values):
                    raise ReplaceGuardError(
                        f"new={len(new_values)} distinct {replace_guard_key} < "
                        f"{float(min_replace_ratio):.0%} of existing={len(existing_values)} "
                        f"for {database}.{table} ({scope_filter})"
                    )
            spec_ratio = 1e-9
        else:
            spec_ratio = float(min_replace_ratio) if min_replace_ratio is not None else 1e-9

        spec = WriteSpec(
            database=database,
            table=table,
            mode="replace_scope",
            natural_key=(),
            scope_filter=scope_filter,
            source=source,
            min_replace_ratio=spec_ratio,
        )
        try:
            pywriter.commit_batch(scope_rows, spec)
        except CompletenessGuardError as exc:
            raise ReplaceGuardError(str(exc)) from exc

    @staticmethod
    def _commit_replace_scopes(
        *,
        pywriter: PyIcebergBronzeWriter,
        database: str,
        table: str,
        scoped_batches: Sequence[tuple[dict[str, Any], list[dict[str, Any]]]],
        scope_cols: tuple[str, ...],
        source: str,
        min_replace_ratio: float | None,
        replace_guard_key: str | None,
    ) -> None:
        """Atomically replace multiple disjoint scopes in one Iceberg transaction."""
        import random
        import uuid
        from pyiceberg.exceptions import CommitFailedException
        from pyiceberg.io.pyarrow import schema_to_pyarrow
        from scrapers.base.base_scraper import ReplaceGuardError

        if min_replace_ratio is not None and (
            isinstance(min_replace_ratio, bool)
            or not isinstance(min_replace_ratio, (int, float))
            or not math.isfinite(min_replace_ratio)
            or not 0.0 < float(min_replace_ratio) <= 1.0
        ):
            raise ValueError(
                f"min_replace_ratio must be in (0, 1], got {min_replace_ratio!r}"
            )
        effective_ratio = float(min_replace_ratio) if min_replace_ratio is not None else None
        table_fqn = f"iceberg.{database}.{table}"
        batch_id = f"pyiceberg-{uuid.uuid4().hex[:16]}"

        for attempt in range(pywriter._max_commit_retries):
            try:
                target = pywriter.load_table(database, table)
                target_pa_schema = schema_to_pyarrow(target.schema())
                all_expr = _or_expressions(
                    [scope_filter_expression(sf) for sf, _ in scoped_batches]
                )
                existing_raw = target.scan(row_filter=all_expr).to_arrow()
                existing_aligned = existing_raw.select(target_pa_schema.names).cast(
                    target_pa_schema
                )
                indices_by_scope: dict[tuple[Any, ...], list[int]] = {}
                if existing_aligned.num_rows > 0:
                    col_lists = {col: existing_aligned[col].to_pylist() for col in scope_cols}
                    for idx in range(existing_aligned.num_rows):
                        sk = tuple(
                            _normalize_scalar(col_lists[col][idx]) for col in scope_cols
                        )
                        indices_by_scope.setdefault(sk, []).append(idx)

                delete_filters: list[dict[str, Any]] = []
                append_tables: list[pa.Table] = []

                for scope_filter, scope_rows in scoped_batches:
                    if not scope_rows:
                        raise ReplaceGuardError(
                            f"{table_fqn}: empty replacement refused for scope {dict(scope_filter)}"
                        )
                    sk = tuple(_normalize_scalar(scope_filter[col]) for col in scope_cols)
                    ext_indices = indices_by_scope.get(sk, [])
                    existing_count = len(ext_indices)
                    ext_scope_arrow = (
                        existing_aligned.take(pa.array(ext_indices, type=pa.int64()))
                        if existing_count > 0
                        else None
                    )

                    if replace_guard_key is not None and effective_ratio is not None:
                        if ext_scope_arrow is not None:
                            existing_values = {
                                _normalize_compare_value(v)
                                for v in ext_scope_arrow[replace_guard_key].to_pylist()
                                if not _is_null_like(v)
                            }
                            if existing_values:
                                new_values = {
                                    _normalize_compare_value(row.get(replace_guard_key))
                                    for row in scope_rows
                                    if not _is_null_like(row.get(replace_guard_key))
                                }
                                if len(new_values) < effective_ratio * len(existing_values):
                                    raise ReplaceGuardError(
                                        f"new={len(new_values)} distinct {replace_guard_key} < "
                                        f"{effective_ratio:.0%} of existing={len(existing_values)} "
                                        f"for {database}.{table} ({scope_filter})"
                                    )
                    elif (
                        effective_ratio is not None
                        and existing_count > 0
                        and len(scope_rows) < effective_ratio * existing_count
                    ):
                        raise ReplaceGuardError(
                            f"{table_fqn}: replacement has {len(scope_rows)} rows < "
                            f"{effective_ratio:.0%} of existing {existing_count} rows "
                            f"for scope {dict(scope_filter)}"
                        )

                    inc_arrow = rows_to_aligned_arrow(scope_rows, target_pa_schema)
                    if (
                        ext_scope_arrow is not None
                        and existing_count == inc_arrow.num_rows
                        and _canonical_arrow_rows(
                            ext_scope_arrow,
                            ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS,
                        )
                        == _canonical_arrow_rows(
                            inc_arrow,
                            ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS,
                        )
                    ):
                        continue

                    if existing_count > 0:
                        delete_filters.append(scope_filter)
                    if inc_arrow.num_rows > 0:
                        append_tables.append(inc_arrow)

                if not delete_filters and not append_tables:
                    return

                props = {
                    "dpf.source": source,
                    "dpf.operation": "replace-scopes-batch",
                    "dpf.batch_id": batch_id,
                }
                with target.transaction() as tx:
                    if delete_filters:
                        del_expr = _or_expressions(
                            [scope_filter_expression(sf) for sf in delete_filters]
                        )
                        tx.delete(del_expr, snapshot_properties=props)
                    if append_tables:
                        merged_inc = (
                            append_tables[0]
                            if len(append_tables) == 1
                            else pa.concat_tables(append_tables)
                        )
                        tx.append(merged_inc, snapshot_properties=props)
                return
            except CommitFailedException as exc:
                if attempt >= pywriter._max_commit_retries - 1:
                    raise
                delay = min(
                    pywriter._retry_cap_seconds,
                    pywriter._retry_base_seconds * (2**attempt),
                ) + random.uniform(0.0, pywriter._retry_base_seconds)
                logger.warning(
                    "Iceberg commit conflict for %s (attempt %d/%d), retrying in %.2fs: %s",
                    table_fqn,
                    attempt + 1,
                    pywriter._max_commit_retries,
                    delay,
                    exc,
                )
                pywriter._sleep(delay)
