"""Idempotent generic Bronze persistence for lossless FBref page documents."""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Sequence

import pandas as pd
import pyarrow as pa

from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
)
from scrapers.fbref.page_document import PageDocument


PAGE_MANIFEST_TABLE = "fbref_page_manifest"
TABLE_INVENTORY_TABLE = "fbref_table_inventory"
TABLE_CELLS_TABLE = "fbref_table_cells"

GENERIC_TABLE_SCHEMAS: Dict[str, Dict[str, str]] = {
    PAGE_MANIFEST_TABLE: {
        "target_id": "VARCHAR",
        "canonical_url": "VARCHAR",
        "page_kind": "VARCHAR",
        "content_hash": "VARCHAR",
        "parser_version": "VARCHAR",
        "parse_status": "VARCHAR",
        "persist_status": "VARCHAR",
        "validation_status": "VARCHAR",
        "table_count": "BIGINT",
        "cell_count": "BIGINT",
        "errors_json": "VARCHAR",
        "run_id": "VARCHAR",
        "persisted_at": "TIMESTAMP(6)",
    },
    TABLE_INVENTORY_TABLE: {
        "target_id": "VARCHAR",
        "page_kind": "VARCHAR",
        "content_hash": "VARCHAR",
        "parser_version": "VARCHAR",
        "table_instance_id": "VARCHAR",
        "source_table_id": "VARCHAR",
        "table_id": "VARCHAR",
        "source_location": "VARCHAR",
        "source_ordinal": "BIGINT",
        "availability": "VARCHAR",
        "schema_signature": "VARCHAR",
        "content_signature": "VARCHAR",
        "duplicate_of": "VARCHAR",
        "caption": "VARCHAR",
        "row_count": "BIGINT",
        "reason": "VARCHAR",
        "run_id": "VARCHAR",
        "persisted_at": "TIMESTAMP(6)",
    },
    TABLE_CELLS_TABLE: {
        "target_id": "VARCHAR",
        "page_kind": "VARCHAR",
        "content_hash": "VARCHAR",
        "parser_version": "VARCHAR",
        "table_instance_id": "VARCHAR",
        "table_id": "VARCHAR",
        "row_id": "VARCHAR",
        "source_row_index": "BIGINT",
        "is_total": "BOOLEAN",
        "cell_id": "VARCHAR",
        "cell_index": "BIGINT",
        "data_stat": "VARCHAR",
        "raw_header_path": "VARCHAR",
        "raw_value": "VARCHAR",
        "entity_ids": "VARCHAR",
        "run_id": "VARCHAR",
        "persisted_at": "TIMESTAMP(6)",
    },
}

GENERIC_TABLE_KEYS = {
    PAGE_MANIFEST_TABLE: ("target_id", "content_hash", "parser_version"),
    TABLE_INVENTORY_TABLE: ("table_instance_id", "parser_version"),
    TABLE_CELLS_TABLE: (
        "table_instance_id", "row_id", "cell_id", "parser_version"
    ),
}

GENERIC_COMPARE_IGNORE_COLUMNS: tuple[str, ...] = (
    *DEFAULT_COMPARE_IGNORE_COLUMNS,
    "persisted_at",
)
_OBSERVATION_SCOPE_COLUMNS: tuple[str, ...] = (
    "page_kind",
    "target_id",
    "content_hash",
    "parser_version",
)


class FBrefIcebergIOError(OSError):
    """Wraps PyIceberg catalog/commit errors as OSError for pipeline infra fencing."""


class GenericPersistenceError(RuntimeError):
    """Generic Bronze was partial or could not be validated."""


class GenericBronzeBatchUnsupported(GenericPersistenceError):
    """The cohort must use the already-claimed sequential fallback."""


@dataclass(frozen=True)
class GenericPagePersistItem:
    """One already-parsed generic page ready for Bronze persistence."""

    page: PageDocument
    canonical_url: str
    run_id: str
    staging_identity: str


@dataclass(frozen=True)
class _ValidatedGenericPagePersistItem:
    item: GenericPagePersistItem
    cells: tuple[dict, ...]
    inventory: tuple[dict, ...]
    manifest: Mapping[str, object]


def _is_pyiceberg_error(exc: BaseException) -> bool:
    return any(
        cls.__module__.split(".", 1)[0] == "pyiceberg"
        for cls in type(exc).__mro__
    )


def call_pyiceberg_io(
    operation: str,
    fn: Callable[[], Any],
) -> Any:
    """Execute a PyIceberg operation, converting catalog/commit errors to OSError."""

    try:
        return fn()
    except FBrefIcebergIOError:
        raise
    except Exception as exc:
        if _is_pyiceberg_error(exc):
            raise FBrefIcebergIOError(f"{operation}: {exc}") from exc
        raise


def trino_type_to_arrow_type(column_type: str) -> pa.DataType:
    """Map canonical FBref Bronze SQL/Trino type names to nullable Arrow types."""

    upper = str(column_type).strip().upper()
    if upper in {"VARCHAR", "CHAR"} or upper.startswith(("VARCHAR(", "CHAR(")):
        return pa.string()
    if upper in {"BIGINT", "INTEGER", "INT", "SMALLINT", "TINYINT"}:
        return pa.int64()
    if upper in {"DOUBLE", "REAL", "FLOAT"}:
        return pa.float64()
    if upper == "BOOLEAN":
        return pa.bool_()
    if upper == "DATE":
        return pa.date32()
    if upper.startswith("TIMESTAMP"):
        if "WITH TIME ZONE" in upper:
            return pa.timestamp("us", tz="UTC")
        return pa.timestamp("us")
    if upper in {"VARBINARY", "BINARY"}:
        return pa.binary()
    raise ValueError(f"Unsupported FBref Bronze column type: {column_type!r}")


def arrow_type_to_trino_name(pa_type: pa.DataType) -> str:
    """Return canonical Trino/Iceberg SQL type name for an Arrow field type."""

    if pa.types.is_null(pa_type) or pa.types.is_string(pa_type) or pa.types.is_large_string(pa_type):
        return "VARCHAR"
    if pa.types.is_boolean(pa_type):
        return "BOOLEAN"
    if pa.types.is_integer(pa_type):
        return "BIGINT"
    if pa.types.is_floating(pa_type):
        return "DOUBLE"
    if pa.types.is_date(pa_type):
        return "DATE"
    if pa.types.is_timestamp(pa_type):
        return "TIMESTAMP(6) WITH TIME ZONE" if pa_type.tz is not None else "TIMESTAMP(6)"
    if pa.types.is_binary(pa_type) or pa.types.is_large_binary(pa_type):
        return "VARBINARY"
    return "VARCHAR"


def sanitize_arrow_type_for_fbref(pa_type: pa.DataType) -> pa.DataType:
    """Normalize Arrow types to FBref's canonical Iceberg types (BIGINT/DOUBLE/VARCHAR/TIMESTAMP(6))."""

    if pa.types.is_null(pa_type) or pa.types.is_string(pa_type) or pa.types.is_large_string(pa_type):
        return pa.string()
    if pa.types.is_boolean(pa_type):
        return pa.bool_()
    if pa.types.is_integer(pa_type):
        return pa.int64()
    if pa.types.is_floating(pa_type):
        return pa.float64()
    if pa.types.is_date(pa_type):
        return pa.date32()
    if pa.types.is_timestamp(pa_type):
        return pa.timestamp("us", tz=pa_type.tz)
    if pa.types.is_binary(pa_type) or pa.types.is_large_binary(pa_type):
        return pa.binary()
    return pa.string()


def columns_map_to_arrow_schema(columns: Mapping[str, str]) -> pa.Schema:
    """Build a nullable PyArrow schema from a `{column: SQL_TYPE}` mapping."""

    return pa.schema(
        [
            pa.field(name, trino_type_to_arrow_type(col_type), nullable=True)
            for name, col_type in columns.items()
        ]
    )


def _is_null_scalar(value: Any) -> bool:
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        result = pd.isna(value)
        if isinstance(result, bool) and result:
            return True
    except Exception:  # noqa: BLE001
        pass
    return False


def normalize_python_scalar(value: Any, target_type: Optional[pa.DataType] = None) -> Any:
    """Convert pandas/numpy scalars into clean Python scalars for PyIcebergBronzeWriter."""

    if _is_null_scalar(value):
        return None
    if hasattr(value, "item") and not isinstance(value, (bytes, bytearray, str, datetime, date)):
        try:
            value = value.item()
        except Exception:  # noqa: BLE001
            pass
        if _is_null_scalar(value):
            return None
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    if target_type is not None:
        if pa.types.is_timestamp(target_type):
            return value
        if pa.types.is_date(target_type):
            if isinstance(value, datetime):
                return value.date()
            return value
        if pa.types.is_boolean(target_type):
            if isinstance(value, bool):
                return value
            return value
        if pa.types.is_integer(target_type):
            if isinstance(value, bool):
                return value
            if isinstance(value, float):
                if math.isfinite(value) and value.is_integer():
                    return int(value)
                return value
            return value
        if pa.types.is_floating(target_type):
            if isinstance(value, bool):
                return value
            if isinstance(value, int):
                return float(value)
            return value
        if pa.types.is_string(target_type) or pa.types.is_large_string(target_type):
            return str(value)
    return value


def dataframe_to_normalized_rows(
    frame: pd.DataFrame,
    target_schema: Optional[pa.Schema] = None,
) -> list[dict[str, Any]]:
    """Convert a DataFrame to row dicts compatible with PyIcebergBronzeWriter."""

    if frame.empty:
        return []
    cols = list(frame.columns)
    col_series = {col: frame[col].tolist() for col in cols}
    row_count = len(frame)
    if target_schema is None:
        return [
            {col: normalize_python_scalar(col_series[col][idx]) for col in cols}
            for idx in range(row_count)
        ]

    casefold_to_src: dict[str, str] = {}
    for col in cols:
        casefold_to_src.setdefault(col.casefold(), col)

    target_bindings: list[tuple[str, Optional[str], pa.DataType]] = []
    bound_srcs: set[str] = set()
    for field in target_schema:
        src = field.name if field.name in col_series else casefold_to_src.get(field.name.casefold())
        if src is not None:
            bound_srcs.add(src)
        target_bindings.append((field.name, src, field.type))

    extra_cols = [col for col in cols if col not in bound_srcs]
    rows: list[dict[str, Any]] = []
    for idx in range(row_count):
        row: dict[str, Any] = {}
        for target_name, src, field_type in target_bindings:
            raw_val = None if src is None else col_series[src][idx]
            row[target_name] = normalize_python_scalar(raw_val, field_type)
        for col in extra_cols:
            row[col] = normalize_python_scalar(col_series[col][idx])
        rows.append(row)
    return rows


def pyiceberg_table_exists(
    pywriter: Any,
    database: str,
    table: str,
) -> tuple[bool, Optional[pa.Schema]]:
    """Return `(True, arrow_schema)` if `database.table` exists, `(False, None)` if absent."""

    probe = getattr(pywriter, "probe_table_schema", None)
    if callable(probe):
        schema = probe(database, table)
        return (schema is not None), schema

    def _load() -> tuple[bool, Optional[pa.Schema]]:
        from pyiceberg.exceptions import NoSuchTableError
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        try:
            target = pywriter.load_table(database, table)
        except NoSuchTableError:
            return False, None
        return True, schema_to_pyarrow(target.schema())

    return call_pyiceberg_io(f"probe {database}.{table}", _load)


def ensure_and_evolve_pyiceberg_table(
    pywriter: Any,
    database: str,
    table: str,
    desired_schema: pa.Schema,
    *,
    partition_columns: Sequence[str] = (),
    known_existing: bool = False,
) -> pa.Schema:
    """Ensure `database.table` exists and add any missing nullable columns."""

    nullable_desired = pa.schema(
        [
            pa.field(
                field.name,
                sanitize_arrow_type_for_fbref(field.type),
                nullable=True,
            )
            for field in desired_schema
        ]
    )

    evolve_hook = getattr(pywriter, "ensure_and_evolve_table", None)
    if callable(evolve_hook):
        return evolve_hook(
            database,
            table,
            nullable_desired,
            partition_columns=tuple(partition_columns),
            known_existing=known_existing,
        )

    def _ensure() -> pa.Schema:
        from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        try:
            target = pywriter.load_table(database, table)
        except NoSuchTableError:
            valid_partitions = tuple(
                col
                for col in partition_columns
                if col in nullable_desired.names
            )
            pywriter.ensure_table(
                database,
                table,
                nullable_desired,
                partition_columns=valid_partitions,
            )
            target = pywriter.load_table(database, table)

        max_retries = max(1, int(getattr(pywriter, "_max_commit_retries", 5)))
        for attempt in range(max_retries):
            existing_names = {
                field.name.casefold() for field in target.schema().fields
            }
            missing_fields = [
                field
                for field in nullable_desired
                if field.name.casefold() not in existing_names
            ]
            if not missing_fields:
                return schema_to_pyarrow(target.schema())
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
                target = pywriter.load_table(database, table)
                return schema_to_pyarrow(target.schema())
            except CommitFailedException:
                if attempt >= max_retries - 1:
                    raise
                target = pywriter.load_table(database, table)
        return schema_to_pyarrow(target.schema())

    return call_pyiceberg_io(f"ensure/evolve {database}.{table}", _ensure)


def scan_existing_tuples_for_in_filter(
    pywriter: Any,
    database: str,
    table: str,
    *,
    in_filters: Mapping[str, Sequence[Any]],
    select_columns: Sequence[str],
) -> set[tuple[Any, ...]]:
    """Return existing `select_columns` tuples matching `col IN values` predicates."""

    projected = tuple(select_columns)
    normalized_filters = {
        col: sorted({val for val in values if val is not None})
        for col, values in in_filters.items()
    }
    if any(not vals for vals in normalized_filters.values()):
        return set()

    if all(len(vals) == 1 for vals in normalized_filters.values()):
        scope = {col: vals[0] for col, vals in normalized_filters.items()}
        arrow_tbl = call_pyiceberg_io(
            f"scan_keys {database}.{table}",
            lambda: pywriter.scan_keys(
                database,
                table,
                projected,
                scope_filter=scope,
            ),
        )
        if arrow_tbl.num_rows == 0:
            return set()
        cols = {col: arrow_tbl[col].to_pylist() for col in projected}
        return {
            tuple(cols[col][idx] for col in projected)
            for idx in range(arrow_tbl.num_rows)
        }

    in_hook = getattr(pywriter, "scan_keys_in", None)
    if callable(in_hook):
        arrow_tbl = in_hook(
            database,
            table,
            projected,
            in_filters=normalized_filters,
        )
    else:

        def _scan() -> pa.Table:
            from pyiceberg.expressions import And, EqualTo, In

            predicates = []
            for col in sorted(normalized_filters):
                vals = normalized_filters[col]
                if len(vals) == 1:
                    predicates.append(EqualTo(col, vals[0]))
                else:
                    predicates.append(In(col, vals))
            expr = predicates[0]
            for nxt in predicates[1:]:
                expr = And(expr, nxt)
            target = pywriter.load_table(database, table)
            return target.scan(
                row_filter=expr,
                selected_fields=projected,
            ).to_arrow()

        arrow_tbl = call_pyiceberg_io(f"scan_in {database}.{table}", _scan)

    if arrow_tbl.num_rows == 0:
        return set()
    cols = {col: arrow_tbl[col].to_pylist() for col in projected}
    return {
        tuple(cols[col][idx] for col in projected)
        for idx in range(arrow_tbl.num_rows)
    }


def resolve_pyiceberg_writer(
    manager_or_writer: Optional[Any],
    *,
    pyiceberg_writer: Optional[PyIcebergBronzeWriter] = None,
    catalog_factory: Optional[Callable[[], Any]] = None,
) -> Any:
    """Bind an explicit PyIceberg writer or construct a zero-Trino default.

    ``FBrefPipeline.from_env()`` in the SHA-pinned ``pipeline.py`` constructs a
    lazy ``TrinoTableManager()`` (which opens zero sockets) and passes it
    positionally to ``FBrefGenericBronzeWriter(manager)`` and
    ``FBrefTypedBronzeWriter(manager)``. Ignoring any object that does not
    implement ``commit_batch`` switches production and replay transparently to
    ``PyIcebergBronzeWriter`` without touching ``pipeline.py``.
    """

    if pyiceberg_writer is not None:
        return pyiceberg_writer
    if manager_or_writer is not None and callable(
        getattr(manager_or_writer, "commit_batch", None)
    ):
        return manager_or_writer
    return PyIcebergBronzeWriter(
        catalog_factory=catalog_factory,
        catalog_name="fbref_pyiceberg_writer",
    )


def _token(value: Optional[str]) -> str:
    """Return a deterministic batch token for snapshot traceability."""

    identity = str(value or "").strip()
    try:
        return f"lr_{uuid.UUID(identity).hex}"
    except (AttributeError, TypeError, ValueError):
        digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]
        return f"id_{digest}"


def _batch_token(staging_identities: Iterable[str]) -> str:
    """Hash the complete sorted identity sequence without delimiter ambiguity."""

    encoded = json.dumps(
        sorted(str(identity) for identity in staging_identities),
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return f"batch_{hashlib.sha256(encoded).hexdigest()[:16]}"


class FBrefGenericBronzeWriter:
    """Persist a page in commit-marker order directly via PyIcebergBronzeWriter."""

    def __init__(
        self,
        manager: Optional[Any] = None,
        *,
        schema: str = "bronze",
        pyiceberg_writer: Optional[PyIcebergBronzeWriter] = None,
        catalog_factory: Optional[Callable[[], Any]] = None,
        enabled: bool = True,
    ) -> None:
        self.pyiceberg_writer = resolve_pyiceberg_writer(
            manager,
            pyiceberg_writer=pyiceberg_writer,
            catalog_factory=catalog_factory,
        )
        self.manager = None
        self.schema = schema
        self.enabled = bool(enabled)
        self._tables_ready = False
        self._table_schemas: Dict[str, pa.Schema] = {}

    def ensure_tables(self) -> None:
        if self._tables_ready:
            return
        resolved: Dict[str, pa.Schema] = {}
        for table, columns in GENERIC_TABLE_SCHEMAS.items():
            desired = columns_map_to_arrow_schema(columns)
            partitions = ("page_kind",) if "page_kind" in columns else ()
            resolved[table] = ensure_and_evolve_pyiceberg_table(
                self.pyiceberg_writer,
                self.schema,
                table,
                desired,
                partition_columns=partitions,
            )
        # Cache only a fully successful preflight.  A partial DDL failure must
        # retry every idempotent ensure/evolve on the next page rather than
        # turning a broken schema into process-local success.
        self._table_schemas.update(resolved)
        self._tables_ready = True

    def _merge_dataframe(
        self,
        table: str,
        frame: pd.DataFrame,
        *,
        keys: Sequence[str],
        staging_token: str,
    ) -> int:
        if frame.empty:
            return 0
        target_schema = self._table_schemas.get(table) or columns_map_to_arrow_schema(
            GENERIC_TABLE_SCHEMAS[table]
        )
        rows = dataframe_to_normalized_rows(frame, target_schema)

        # Group rows by their immutable observation scope:
        # (page_kind, target_id, content_hash, parser_version).
        grouped_by_scope: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
        ordered_scopes: list[tuple[str, str, str, str]] = []
        for row in rows:
            scope_parts: list[str] = []
            for col in _OBSERVATION_SCOPE_COLUMNS:
                raw_part = row.get(col)
                if raw_part is None or not str(raw_part).strip():
                    raise GenericPersistenceError(
                        f"Missing observation scope column {col!r} in {table}"
                    )
                scope_parts.append(str(raw_part))
            s_key = (
                scope_parts[0],
                scope_parts[1],
                scope_parts[2],
                scope_parts[3],
            )
            if s_key not in grouped_by_scope:
                ordered_scopes.append(s_key)
                grouped_by_scope[s_key] = []
            grouped_by_scope[s_key].append(row)

        existing_scopes = scan_existing_tuples_for_in_filter(
            self.pyiceberg_writer,
            self.schema,
            table,
            in_filters={
                "page_kind": [s[0] for s in ordered_scopes],
                "target_id": [s[1] for s in ordered_scopes],
                "content_hash": [s[2] for s in ordered_scopes],
                "parser_version": [s[3] for s in ordered_scopes],
            },
            select_columns=_OBSERVATION_SCOPE_COLUMNS,
        )

        new_rows: list[dict[str, Any]] = []
        upsert_scopes: list[tuple[str, str, str, str]] = []
        for s_key in ordered_scopes:
            if s_key in existing_scopes:
                upsert_scopes.append(s_key)
            else:
                new_rows.extend(grouped_by_scope[s_key])

        if new_rows:
            spec = WriteSpec(
                database=self.schema,
                table=table,
                mode="append",
                natural_key=(),
                scope_filter={},
                source="fbref",
                batch_id=staging_token,
                compare_ignore_columns=GENERIC_COMPARE_IGNORE_COLUMNS,
            )
            result: WriteResult = call_pyiceberg_io(
                f"append {self.schema}.{table}",
                lambda: self.pyiceberg_writer.commit_batch(new_rows, spec),
            )
            if not result.skipped_idempotent and result.rows_written != len(new_rows):
                raise GenericPersistenceError(
                    f"Row count mismatch for {table}: "
                    f"written={result.rows_written}, expected={len(new_rows)}"
                )

        natural_key = tuple(keys)
        for s_key in upsert_scopes:
            scope_rows = grouped_by_scope[s_key]
            scope_filter = dict(zip(_OBSERVATION_SCOPE_COLUMNS, s_key))
            spec = WriteSpec(
                database=self.schema,
                table=table,
                mode="upsert_scope",
                natural_key=natural_key,
                scope_filter=scope_filter,
                source="fbref",
                batch_id=staging_token,
                compare_ignore_columns=GENERIC_COMPARE_IGNORE_COLUMNS,
            )
            upsert_res: WriteResult = call_pyiceberg_io(
                f"upsert_scope {self.schema}.{table}",
                lambda r=scope_rows, sp=spec: self.pyiceberg_writer.commit_batch(r, sp),
            )
            if (
                not upsert_res.skipped_idempotent
                and upsert_res.rows_written < upsert_res.rows_deduped
            ):
                raise GenericPersistenceError(
                    f"Row count mismatch for {table}: "
                    f"written={upsert_res.rows_written}, expected>={upsert_res.rows_deduped}"
                )

        return len(rows)

    @staticmethod
    def _decorate(records: Iterable[dict], run_id: str, persisted_at) -> pd.DataFrame:
        materialized = []
        for record in records:
            materialized.append({
                **record,
                "run_id": run_id,
                "persisted_at": persisted_at,
            })
        return pd.DataFrame(materialized)

    def persist_page(
        self,
        page: PageDocument,
        *,
        canonical_url: str,
        run_id: str,
        staging_identity: Optional[str] = None,
    ) -> dict:
        """Write cells, table inventory, and the page commit marker last."""

        if page.errors:
            return self._persist_page_error_evidence(
                page,
                canonical_url=canonical_url,
                run_id=run_id,
                staging_identity=staging_identity,
            )
        return self.persist_pages(
            [
                GenericPagePersistItem(
                    page=page,
                    canonical_url=canonical_url,
                    run_id=run_id,
                    staging_identity=staging_identity or run_id,
                )
            ]
        )[0]

    def _persist_page_error_evidence(
        self,
        page: PageDocument,
        *,
        canonical_url: str,
        run_id: str,
        staging_identity: Optional[str],
    ) -> dict:
        """Preserve the legacy error manifest before raising to the caller."""

        if not self.enabled:
            if page.errors:
                raise GenericPersistenceError(
                    f"Page {page.target_id} contained parser errors: {page.errors[:3]}"
                )
            return {
                "cells": len(tuple(page.cell_records())),
                "tables": len(tuple(page.inventory_records())),
                "manifest": 1,
            }
        self.ensure_tables()
        persisted_at = datetime.now(timezone.utc).replace(tzinfo=None)
        base_token = _token(staging_identity or run_id)
        cells = self._decorate(page.cell_records(), run_id, persisted_at)
        inventory = self._decorate(
            page.inventory_records(), run_id, persisted_at
        )

        counts = {
            "cells": self._merge_dataframe(
                TABLE_CELLS_TABLE,
                cells,
                keys=GENERIC_TABLE_KEYS[TABLE_CELLS_TABLE],
                staging_token=f"{base_token}_c",
            ),
            "tables": self._merge_dataframe(
                TABLE_INVENTORY_TABLE,
                inventory,
                keys=GENERIC_TABLE_KEYS[TABLE_INVENTORY_TABLE],
                staging_token=f"{base_token}_t",
            ),
        }
        parse_status = "error" if page.errors else "success"
        manifest = pd.DataFrame([{
            "target_id": page.target_id,
            "canonical_url": canonical_url,
            "page_kind": page.page_kind,
            "content_hash": page.content_hash,
            "parser_version": page.parser_version,
            "parse_status": parse_status,
            "persist_status": "success",
            "validation_status": "error" if page.errors else "success",
            "table_count": len(page.tables),
            "cell_count": len(cells),
            "errors_json": json.dumps(page.errors, ensure_ascii=False),
            "run_id": run_id,
            "persisted_at": persisted_at,
        }])
        counts["manifest"] = self._merge_dataframe(
            PAGE_MANIFEST_TABLE,
            manifest,
            keys=GENERIC_TABLE_KEYS[PAGE_MANIFEST_TABLE],
            staging_token=f"{base_token}_m",
        )
        if page.errors:
            raise GenericPersistenceError(
                f"Page {page.target_id} contained parser errors: {page.errors[:3]}"
            )
        return counts

    @staticmethod
    def _validate_page_batch(
        items: Sequence[GenericPagePersistItem],
    ) -> tuple[_ValidatedGenericPagePersistItem, ...]:
        error_targets = [
            item.page.target_id for item in items if item.page.errors
        ]
        if error_targets:
            raise GenericBronzeBatchUnsupported(
                "generic persistence batch contains parser errors for "
                f"{error_targets[:3]}"
            )

        validated: list[_ValidatedGenericPagePersistItem] = []
        for item in items:
            cells = tuple(item.page.cell_records())
            inventory = tuple(item.page.inventory_records())
            validated.append(
                _ValidatedGenericPagePersistItem(
                    item=item,
                    cells=cells,
                    inventory=inventory,
                    manifest={
                        "target_id": item.page.target_id,
                        "canonical_url": item.canonical_url,
                        "page_kind": item.page.page_kind,
                        "content_hash": item.page.content_hash,
                        "parser_version": item.page.parser_version,
                        "parse_status": "success",
                        "persist_status": "success",
                        "validation_status": "success",
                        "table_count": len(item.page.tables),
                        "cell_count": len(cells),
                        "errors_json": json.dumps(
                            item.page.errors, ensure_ascii=False
                        ),
                    },
                )
            )

        records_by_table = {
            TABLE_CELLS_TABLE: tuple(
                record for item in validated for record in item.cells
            ),
            TABLE_INVENTORY_TABLE: tuple(
                record for item in validated for record in item.inventory
            ),
            PAGE_MANIFEST_TABLE: tuple(item.manifest for item in validated),
        }
        for table, records in records_by_table.items():
            keys = GENERIC_TABLE_KEYS[table]
            seen: set[tuple[object, ...]] = set()
            for record in records:
                identity = tuple(record[key] for key in keys)
                if identity in seen:
                    raise GenericBronzeBatchUnsupported(
                        f"duplicate {table} merge key in generic batch: "
                        f"{identity!r}"
                    )
                seen.add(identity)
        return tuple(validated)

    def _persist_validated_page_batch(
        self, items: Sequence[_ValidatedGenericPagePersistItem]
    ) -> list[dict[str, int]]:
        persisted_at = datetime.now(timezone.utc).replace(tzinfo=None)
        base_token = (
            _token(items[0].item.staging_identity)
            if len(items) == 1
            else _batch_token(item.item.staging_identity for item in items)
        )

        cell_frames = [
            self._decorate(item.cells, item.item.run_id, persisted_at)
            for item in items
            if item.cells
        ]
        inventory_frames = [
            self._decorate(item.inventory, item.item.run_id, persisted_at)
            for item in items
            if item.inventory
        ]
        manifest_frames = [
            self._decorate(
                (dict(item.manifest),), item.item.run_id, persisted_at
            )
            for item in items
        ]
        cells = (
            pd.concat(cell_frames, ignore_index=True, sort=False)
            if cell_frames
            else pd.DataFrame()
        )
        inventory = (
            pd.concat(inventory_frames, ignore_index=True, sort=False)
            if inventory_frames
            else pd.DataFrame()
        )
        manifests = pd.concat(
            manifest_frames, ignore_index=True, sort=False
        )

        # Finish every local transformation before the first DDL. This keeps a
        # malformed late page/frame from leaving preflight or earlier-table
        # side effects behind.
        self.ensure_tables()

        # The manifest is the generic completion marker and therefore remains
        # the final commit even when either preceding frame is empty.
        self._merge_dataframe(
            TABLE_CELLS_TABLE,
            cells,
            keys=GENERIC_TABLE_KEYS[TABLE_CELLS_TABLE],
            staging_token=f"{base_token}_c",
        )
        self._merge_dataframe(
            TABLE_INVENTORY_TABLE,
            inventory,
            keys=GENERIC_TABLE_KEYS[TABLE_INVENTORY_TABLE],
            staging_token=f"{base_token}_t",
        )
        self._merge_dataframe(
            PAGE_MANIFEST_TABLE,
            manifests,
            keys=GENERIC_TABLE_KEYS[PAGE_MANIFEST_TABLE],
            staging_token=f"{base_token}_m",
        )
        return [
            {
                "cells": len(item.cells),
                "tables": len(item.inventory),
                "manifest": 1,
            }
            for item in items
        ]

    def persist_pages(
        self, items: Sequence[GenericPagePersistItem]
    ) -> list[dict[str, int]]:
        """Persist a validated page cohort with one commit per generic table."""

        materialized = tuple(items)
        if not materialized:
            return []
        validated = self._validate_page_batch(materialized)
        if not self.enabled:
            return [
                {
                    "cells": len(item.cells),
                    "tables": len(item.inventory),
                    "manifest": 1,
                }
                for item in validated
            ]
        return self._persist_validated_page_batch(validated)


__all__ = [
    "FBrefGenericBronzeWriter",
    "FBrefIcebergIOError",
    "GENERIC_COMPARE_IGNORE_COLUMNS",
    "GENERIC_TABLE_KEYS",
    "GENERIC_TABLE_SCHEMAS",
    "GenericBronzeBatchUnsupported",
    "GenericPagePersistItem",
    "GenericPersistenceError",
    "PAGE_MANIFEST_TABLE",
    "TABLE_CELLS_TABLE",
    "TABLE_INVENTORY_TABLE",
    "arrow_type_to_trino_name",
    "call_pyiceberg_io",
    "columns_map_to_arrow_schema",
    "dataframe_to_normalized_rows",
    "ensure_and_evolve_pyiceberg_table",
    "normalize_python_scalar",
    "pyiceberg_table_exists",
    "resolve_pyiceberg_writer",
    "sanitize_arrow_type_for_fbref",
    "scan_existing_tuples_for_in_filter",
    "trino_type_to_arrow_type",
]
