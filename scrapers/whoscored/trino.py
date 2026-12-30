"""Trino and PyIceberg clients used by WhoScored lanes and DQ checks."""

from __future__ import annotations

import logging
import math
import os
import re
import tempfile
import uuid
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

import pandas as pd
import pyarrow as pa

from scrapers.base.iceberg_writer import IcebergWriter
from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    DedupPolicy,
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
)
from scrapers.base.trino_manager import (
    TrinoAmbiguousWriteError,
    TrinoError,
    TrinoTableManager,
    _is_definite_iceberg_commit_conflict,
)
from scrapers.whoscored.trino_budget import TrinoBudget, WRITE_TIMEOUT

logger = logging.getLogger(__name__)

BRONZE_WRITER_ENV = "WHOSCORED_BRONZE_WRITER"
BRONZE_WRITER_PYICEBERG = "pyiceberg"
BRONZE_WRITER_TRINO = "trino"
_VALID_BRONZE_WRITERS = frozenset({BRONZE_WRITER_PYICEBERG, BRONZE_WRITER_TRINO})
_BUCKET_SPEC_RE = re.compile(r"^bucket\(\s*([1-9][0-9]*)\s*\)$", re.I)

_SQL_TO_ARROW_TYPES: dict[str, pa.DataType] = {
    "varchar": pa.string(),
    "bigint": pa.int64(),
    "integer": pa.int32(),
    "int": pa.int32(),
    "double": pa.float64(),
    "real": pa.float32(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "timestamp(6)": pa.timestamp("us"),
    "timestamp": pa.timestamp("us"),
}


def whoscored_bronze_writer_backend(
    environ: Mapping[str, str] | None = None,
) -> str:
    """Return configured WhoScored Bronze writer backend (default 'pyiceberg')."""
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


def use_pyiceberg_bronze_writer(
    environ: Mapping[str, str] | None = None,
) -> bool:
    """Return True when WhoScored Bronze writes/reads bypass Trino via PyIceberg."""
    return whoscored_bronze_writer_backend(environ) == BRONZE_WRITER_PYICEBERG


def _ensure_pyiceberg_bucket_pyarrow_support() -> None:
    """Register pure-Python Murmur3 bucket transform fallback when pyiceberg_core is absent."""
    import pyiceberg.transforms as transforms
    from pyiceberg.exceptions import NotInstalledError

    current = transforms.BucketTransform.pyarrow_transform
    if getattr(current, "_whoscored_pure_python_fallback", False):
        return

    def _pyarrow_transform_with_fallback(self, source):
        try:
            return current(self, source)
        except NotInstalledError:
            scalar_fn = self.transform(source)
            return transforms._pyiceberg_transform_wrapper(
                lambda arr: pa.array(
                    [scalar_fn(v) for v in arr.to_pylist()],
                    type=pa.int32(),
                )
            )

    _pyarrow_transform_with_fallback._whoscored_pure_python_fallback = True  # type: ignore[attr-defined]
    transforms.BucketTransform.pyarrow_transform = _pyarrow_transform_with_fallback


def contracts_to_arrow_schema(column_contracts: Mapping[str, str]) -> pa.Schema:
    """Convert a WhoScored SQL column-contract mapping to an exact nullable Arrow schema."""
    fields: list[pa.Field] = []
    for name, raw_type in column_contracts.items():
        key = str(raw_type).replace(" ", "").lower()
        pa_type = _SQL_TO_ARROW_TYPES.get(key)
        if pa_type is None:
            raise ValueError(
                f"Unsupported WhoScored SQL contract type {raw_type!r} for column {name!r}"
            )
        fields.append(pa.field(str(name), pa_type, nullable=True))
    return pa.schema(fields)


def _iceberg_type_to_sql(iceberg_type: Any) -> str:
    from pyiceberg.types import (
        BinaryType,
        BooleanType,
        DateType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        StringType,
        TimestampType,
        TimestamptzType,
    )

    if isinstance(iceberg_type, StringType):
        return "VARCHAR"
    if isinstance(iceberg_type, LongType):
        return "BIGINT"
    if isinstance(iceberg_type, IntegerType):
        return "INTEGER"
    if isinstance(iceberg_type, DoubleType):
        return "DOUBLE"
    if isinstance(iceberg_type, FloatType):
        return "REAL"
    if isinstance(iceberg_type, BooleanType):
        return "BOOLEAN"
    if isinstance(iceberg_type, DateType):
        return "DATE"
    if isinstance(iceberg_type, TimestampType):
        return "TIMESTAMP(6)"
    if isinstance(iceberg_type, TimestamptzType):
        return "TIMESTAMP(6) WITH TIME ZONE"
    if isinstance(iceberg_type, BinaryType):
        return "VARBINARY"
    return str(iceberg_type).upper()


def _sanitize_arrow_schema_for_iceberg(arrow_schema: pa.Schema) -> pa.Schema:
    fields: list[pa.Field] = []
    for field in arrow_schema:
        t = field.type
        if pa.types.is_null(t) or pa.types.is_large_string(t) or pa.types.is_string(t):
            norm = pa.string()
        elif pa.types.is_large_binary(t) or pa.types.is_binary(t):
            norm = pa.binary()
        elif pa.types.is_int32(t):
            norm = pa.int32()
        elif pa.types.is_integer(t):
            norm = pa.int64()
        elif pa.types.is_float32(t):
            norm = pa.float32()
        elif pa.types.is_floating(t):
            norm = pa.float64()
        elif pa.types.is_timestamp(t):
            norm = pa.timestamp("us", tz=t.tz)
        elif pa.types.is_date(t):
            norm = pa.date32()
        elif pa.types.is_boolean(t):
            norm = pa.bool_()
        else:
            norm = t
        fields.append(pa.field(field.name, norm, nullable=True))
    return pa.schema(fields)


def _is_null_like(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    if value is pd.NaT:
        return True
    try:
        res = pd.isna(value)
        if isinstance(res, bool) and res:
            return True
    except Exception:
        pass
    return False


def _coerce_value_for_arrow_type(value: Any, target_type: pa.DataType) -> Any:
    if _is_null_like(value):
        return None
    if pa.types.is_timestamp(target_type):
        if hasattr(value, "to_pydatetime"):
            value = value.to_pydatetime()
        if isinstance(value, datetime) and target_type.tz is None and value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if pa.types.is_date(target_type):
        if hasattr(value, "to_pydatetime"):
            return value.to_pydatetime().date()
        if isinstance(value, datetime):
            return value.date()
        return value
    if pa.types.is_boolean(target_type):
        if isinstance(value, bool):
            return value
        if hasattr(value, "item"):
            item = value.item()
            if isinstance(item, bool):
                return item
        return value
    if pa.types.is_integer(target_type):
        if isinstance(value, bool):
            return value
        if hasattr(value, "item") and not isinstance(value, (int, float, str, bytes)):
            value = value.item()
        if isinstance(value, float) and math.isfinite(value) and value.is_integer():
            return int(value)
        return value
    if pa.types.is_floating(target_type):
        if isinstance(value, bool):
            return value
        if hasattr(value, "item") and not isinstance(value, (int, float, str, bytes)):
            value = value.item()
        if isinstance(value, (int, float)):
            return float(value)
        return value
    if pa.types.is_string(target_type) or pa.types.is_large_string(target_type):
        return str(value)
    return value


def normalize_rows_for_arrow_schema(
    rows: Sequence[Mapping[str, Any]],
    target_schema: pa.Schema,
) -> list[dict[str, Any]]:
    """Normalize row dicts into clean Python scalars matching *target_schema*."""
    field_types = {field.name: field.type for field in target_schema}
    normalized: list[dict[str, Any]] = []
    for raw in rows:
        row: dict[str, Any] = {}
        for col, val in raw.items():
            target_type = field_types.get(col)
            if target_type is not None:
                row[col] = _coerce_value_for_arrow_type(val, target_type)
            else:
                row[col] = None if _is_null_like(val) else val
        normalized.append(row)
    return normalized


def shared_budget():
    locks = Path(
        os.environ.get(
            "WHOSCORED_LOCK_DIR", Path(tempfile.gettempdir()) / "whoscored_commit_locks"
        )
    )
    return TrinoBudget(locks / "trino")


def shared_dq_budget():
    locks = Path(
        os.environ.get(
            "WHOSCORED_LOCK_DIR", Path(tempfile.gettempdir()) / "whoscored_commit_locks"
        )
    )
    return TrinoBudget(locks / "trino", poll_interval=0)


# These patterns cover the SQL emitted by the repository and IcebergWriter.
# Ignore literals and comments: a source string may itself contain SQL text.
_NOISE = re.compile(r"'(?:''|[^'])*'|--[^\n]*|/\*.*?\*/", re.S)
_IDENT = r'(?:"[^"]+"|[a-z_]\w*)'
_RELATION = rf"{_IDENT}(?:\s*\.\s*{_IDENT}){{0,2}}"
_WRITE = re.compile(
    rf"^\s*(?:insert\s+into|merge\s+into|delete\s+from|update|truncate\s+table|"
    rf"create\s+table(?:\s+if\s+not\s+exists)?|alter\s+table|drop\s+table(?:\s+if\s+exists)?)\s+({_RELATION})",
    re.I,
)
_READ = re.compile(rf"\b(?:from|join|using)\s+({_RELATION})", re.I)


def _relation(name, catalog):
    parts = [part.strip().strip('"').lower() for part in name.split(".")]
    if len(parts) == 1:
        return catalog.lower(), "bronze", parts[0]
    if len(parts) == 2:
        return catalog.lower(), parts[0], parts[1]
    return tuple(parts)


def _manifests(table):
    # Import lazily: the repository also constructs these clients.
    from scrapers.whoscored.repository import (
        CATALOG_MANIFEST_TABLE,
        MATCH_DATASET_TABLES,
        MATCH_MANIFEST_TABLE,
        PREVIEW_DATASET_TABLES,
        PREVIEW_MANIFEST_TABLE,
        PROFILE_MANIFEST_TABLE,
        SCOPE_DATASET_TABLES,
        SCOPE_MANIFEST_TABLE,
    )

    if table.endswith(("_manifest", "_journal")):
        return (table,)
    if table == "whoscored_player_roster":
        return (MATCH_MANIFEST_TABLE, SCOPE_MANIFEST_TABLE, PREVIEW_MANIFEST_TABLE)
    for prefix, manifest in (
        ("whoscored_match_ingest_latest", MATCH_MANIFEST_TABLE),
        ("whoscored_preview_ingest_latest", PREVIEW_MANIFEST_TABLE),
        ("whoscored_scope_ingest_latest", SCOPE_MANIFEST_TABLE),
        ("whoscored_catalog_latest", CATALOG_MANIFEST_TABLE),
    ):
        if table in (prefix, prefix + "_success"):
            return (manifest,)
    if table.endswith("_current"):
        physical = table.removesuffix("_current")
        if physical in SCOPE_DATASET_TABLES:
            return (SCOPE_MANIFEST_TABLE,)
        if physical in MATCH_DATASET_TABLES.values():
            return (MATCH_MANIFEST_TABLE,)
        if physical in PREVIEW_DATASET_TABLES.values():
            return (PREVIEW_MANIFEST_TABLE,)
        if physical in (
            "whoscored_competitions",
            "whoscored_seasons",
            "whoscored_stages",
        ):
            return (CATALOG_MANIFEST_TABLE,)
        if physical in (
            "whoscored_player_profile",
            "whoscored_player_stage_participations",
            "whoscored_player_characteristics",
        ):
            return (PROFILE_MANIFEST_TABLE,)
    return ()


def statement_keys(sql, catalog):
    statement = _NOISE.sub(" ", sql).strip()
    target = _WRITE.match(statement)
    keys = set()
    if target:
        # Empty schema DDL and DROP do not commit a data snapshot.
        if re.match(r"^(alter|drop)\b", statement, re.I) or (
            re.match(r"^create\b", statement, re.I)
            and not re.search(r"\bas\s+(?:select|with)\b", statement, re.I)
        ):
            return keys
        keys.add("commit:" + ".".join(_relation(target[1], catalog)))
    elif not re.match(r"^(?:select|with|table)\b", statement, re.I):
        return keys
    for match in _READ.finditer(statement):
        source_catalog, schema, table = _relation(match[1], catalog)
        if table == "whoscored_player_profile_current" and schema == "silver":
            schema = "bronze"
        for manifest in _manifests(table):
            keys.add(f"poll:{source_catalog}.{schema}.{manifest}")
    return keys


class _StatementNotSubmitted(TrinoError):
    """The connection or its SELECT 1 health check failed before the caller's SQL."""


def _write_definitely_rejected(error):
    return isinstance(
        error, _StatementNotSubmitted
    ) or _is_definite_iceberg_commit_conflict(error)


class WhoScoredTrinoManager(TrinoTableManager):
    def __init__(
        self,
        *,
        host=None,
        port=None,
        catalog="iceberg",
        session_properties=None,
        query_max_run_seconds=WRITE_TIMEOUT,
        budget=None,
    ):
        password = os.environ.get("TRINO_SRC_WHOSCORED_PASSWORD")
        if not password:
            raise ValueError("Missing Trino credential: TRINO_SRC_WHOSCORED_PASSWORD")
        super().__init__(
            host=host or os.environ.get("TRINO_HOST", "trino"),
            port=port or int(os.environ.get("TRINO_PORT", 8443)),
            user="src_whoscored",
            catalog=catalog,
        )
        # The shared manager initializes caches and opens connections lazily.
        self._password = password
        if (
            type(query_max_run_seconds) is not int
            or not 0 < query_max_run_seconds <= WRITE_TIMEOUT
        ):
            raise ValueError(
                f"query_max_run_seconds must be between 1 and {WRITE_TIMEOUT}"
            )
        self._session_properties = dict(session_properties or {})
        if "query_max_run_time" in self._session_properties:
            raise ValueError("Set query_max_run_seconds to bound the server run time")
        self._session_properties["query_max_run_time"] = f"{query_max_run_seconds}s"
        self.budget = shared_budget() if budget is None else budget

    @property
    def connection(self):
        try:
            return super().connection
        except TrinoError as exc:
            # The shared manager only opens the connection and executes SELECT 1 here.
            raise _StatementNotSubmitted(str(exc)) from exc

    def _create_connection(self):
        import trino

        source = {
            "dag_ingest_whoscored": "whoscored-current",
            "dag_backfill_whoscored": "whoscored-history",
        }.get(os.environ.get("AIRFLOW_CTX_DAG_ID"), "whoscored-service")
        return trino.dbapi.connect(
            source=source,
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog,
            http_scheme="https",
            auth=trino.auth.BasicAuthentication(self.user, self._password),
            verify=False,  # same self-signed source endpoint as the shared client
            session_properties=self._session_properties,
            # Retrying an initial POST can publish a second, ambiguous write.
            max_attempts=1,
        )

    def _execute_committing(self, sql, *, replay_safe=False):
        return super()._execute_committing(sql, replay_safe=False)

    def _execute(self, sql, fetch=False, params=None, *, replay_safe=True):
        keys = statement_keys(sql, self.catalog)
        writes = _WRITE.match(_NOISE.sub(" ", sql)) is not None
        if not keys and not writes:
            return super()._execute(
                sql, fetch=fetch, params=params, replay_safe=replay_safe
            )

        # Run one driver attempt per reservation, including fetching all pages.
        # A disconnected read may be resubmitted after its next poll slot.
        # For writes, the caller must reconcile the physical batch first.
        for attempt in range(2):
            try:
                with self.budget.statement(keys, rejected=_write_definitely_rejected):
                    return super()._execute(
                        sql, fetch=fetch, params=params, replay_safe=False
                    )
            except TrinoAmbiguousWriteError as exc:
                if writes or not replay_safe:
                    raise
                if attempt:
                    raise TrinoError(
                        "Connection lost while retrying a WhoScored poll"
                    ) from exc


class WhoScoredWriter(IcebergWriter):
    def __init__(
        self,
        trino_host: str | None = None,
        trino_port: int | None = None,
        catalog: str = "iceberg",
        *,
        bronze_writer_backend: str | None = None,
        pyiceberg_writer: PyIcebergBronzeWriter | None = None,
        catalog_factory: Callable[[], Any] | None = None,
    ) -> None:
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

    @cached_property
    def budget(self):
        return shared_budget()

    def uses_pyiceberg(self) -> bool:
        """Return True when Bronze operations use PyIcebergBronzeWriter directly."""
        if (
            self._pyiceberg_writer is not None
            or self._catalog_factory is not None
        ):
            return self._bronze_writer_backend != BRONZE_WRITER_TRINO
        if self._bronze_writer_backend is not None:
            return self._bronze_writer_backend == BRONZE_WRITER_PYICEBERG
        return use_pyiceberg_bronze_writer()

    @property
    def pyiceberg_writer(self) -> PyIcebergBronzeWriter:
        return self._get_pyiceberg_writer()

    def _get_pyiceberg_writer(self) -> PyIcebergBronzeWriter:
        _ensure_pyiceberg_bucket_pyarrow_support()
        if self._pyiceberg_writer is None:
            self._pyiceberg_writer = PyIcebergBronzeWriter(
                catalog_factory=self._catalog_factory,
                catalog_name="whoscored_pyiceberg_writer",
                max_commit_retries=5,
                retry_base_seconds=0.5,
                retry_cap_seconds=8.0,
            )
        return self._pyiceberg_writer

    def _get_trino_manager(self):
        if self._trino_manager is None:
            self._trino_manager = WhoScoredTrinoManager(
                host=self.trino_host,
                port=self.trino_port,
                catalog=self.catalog,
                budget=self.budget,
            )
        return self._trino_manager

    def close(self) -> None:
        if self._trino_manager is not None:
            closer = getattr(self._trino_manager, "close", None)
            if callable(closer):
                closer()

    def _load_pyiceberg_table(self, *, database: str, table: str):
        return self._get_pyiceberg_writer().load_table(database, table)

    def table_exists_pyiceberg(self, database: str, table: str) -> bool:
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        try:
            self._get_pyiceberg_writer().load_table(database, table)
            return True
        except (NoSuchTableError, NoSuchNamespaceError):
            return False

    def table_exists(self, database: str, table: str) -> bool:
        if self.uses_pyiceberg():
            return self.table_exists_pyiceberg(database, table)
        return super().table_exists(database, table)

    def _create_pyiceberg_table_if_not_exists(
        self,
        database: str,
        table: str,
        arrow_schema: pa.Schema,
        partition_spec: Sequence[tuple[str, str]] | None = None,
    ) -> None:
        pywriter = self._get_pyiceberg_writer()
        if not partition_spec:
            pywriter.ensure_table(database, table, arrow_schema)
            return

        normalized_specs = [
            (str(col), str(transform).strip().lower())
            for col, transform in partition_spec
        ]
        if all(transform == "identity" for _, transform in normalized_specs):
            pywriter.ensure_table(
                database,
                table,
                arrow_schema,
                partition_columns=tuple(col for col, _ in normalized_specs),
            )
            return

        from pyiceberg.partitioning import PartitionField, PartitionSpec
        from pyiceberg.transforms import BucketTransform, IdentityTransform

        catalog = pywriter._open_catalog()
        catalog.create_namespace_if_not_exists(database)
        iceberg_schema = PyIcebergBronzeWriter._arrow_schema_to_iceberg(arrow_schema)
        fields = []
        for idx, (col, transform) in enumerate(normalized_specs, start=1000):
            source_field = iceberg_schema.find_field(col)
            if transform == "identity":
                fields.append(
                    PartitionField(
                        source_id=source_field.field_id,
                        field_id=idx,
                        transform=IdentityTransform(),
                        name=col,
                    )
                )
            else:
                match = _BUCKET_SPEC_RE.match(transform)
                if match is None:
                    raise ValueError(
                        f"Unsupported partition transform {transform!r} for {database}.{table}.{col}"
                    )
                fields.append(
                    PartitionField(
                        source_id=source_field.field_id,
                        field_id=idx,
                        transform=BucketTransform(int(match.group(1))),
                        name=f"{col}_bucket",
                    )
                )
        catalog.create_table_if_not_exists(
            f"{database}.{table}",
            schema=iceberg_schema,
            partition_spec=PartitionSpec(*fields),
        )

    def ensure_whoscored_table(
        self,
        database: str,
        table: str,
        column_contracts: Mapping[str, str] | None = None,
        *,
        arrow_schema: pa.Schema | None = None,
        partition_spec: Sequence[tuple[str, str]] | None = None,
    ):
        """Ensure a WhoScored Iceberg table and validate/evolve its schema without Trino."""
        from pyiceberg.exceptions import (
            CommitFailedException,
            NoSuchNamespaceError,
            NoSuchTableError,
        )

        if column_contracts is not None:
            desired_arrow = contracts_to_arrow_schema(column_contracts)
        elif arrow_schema is not None:
            desired_arrow = _sanitize_arrow_schema_for_iceberg(arrow_schema)
        else:
            raise ValueError("column_contracts or arrow_schema is required")

        pywriter = self._get_pyiceberg_writer()
        try:
            target = pywriter.load_table(database, table)
        except (NoSuchTableError, NoSuchNamespaceError):
            self._create_pyiceberg_table_if_not_exists(
                database, table, desired_arrow, partition_spec=partition_spec
            )
            target = pywriter.load_table(database, table)

        for attempt in range(pywriter._max_commit_retries):
            if column_contracts is not None:
                existing_types = {
                    field.name.lower(): _iceberg_type_to_sql(field.field_type)
                    .replace(" ", "")
                    .lower()
                    for field in target.schema().fields
                }
                mismatched = sorted(
                    f"{name} live={existing_types[name.lower()]} contract={data_type}"
                    for name, data_type in column_contracts.items()
                    if name.lower() in existing_types
                    and existing_types[name.lower()]
                    != str(data_type).replace(" ", "").lower()
                )
                if mismatched:
                    raise ValueError(
                        f"WhoScored table {table} column types disagree with the "
                        f"contract: {', '.join(mismatched)}"
                    )
                existing_cols = set(existing_types)
            else:
                existing_cols = {
                    field.name.lower() for field in target.schema().fields
                }

            missing_fields = [
                field
                for field in desired_arrow
                if field.name.lower() not in existing_cols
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

    def scan_table(
        self,
        database: str,
        table: str,
        *,
        row_filter: Mapping[str, Any] | None = None,
        selected_fields: tuple[str, ...] = ("*",),
    ) -> pa.Table:
        return self._get_pyiceberg_writer().scan_table(
            database,
            table,
            row_filter=row_filter,
            selected_fields=selected_fields,
        )

    def scan_keys(
        self,
        database: str,
        table: str,
        columns: Sequence[str],
        scope_filter: Mapping[str, Any] | None = None,
    ) -> pa.Table:
        return self._get_pyiceberg_writer().scan_keys(
            database,
            table,
            columns,
            scope_filter=scope_filter,
        )

    def commit_batch(
        self,
        rows: Sequence[Mapping[str, Any]],
        spec: WriteSpec,
    ) -> WriteResult:
        return self._get_pyiceberg_writer().commit_batch(rows, spec)

    def commit_arrow_append(
        self,
        arrow_table: pa.Table,
        spec: WriteSpec,
    ) -> WriteResult:
        return self._get_pyiceberg_writer().commit_arrow_append(arrow_table, spec)

    def _add_metadata_columns(
        self, df: pd.DataFrame, source: str, batch_id: str | None = None
    ) -> pd.DataFrame:
        out = df.copy()
        out["_source"] = source
        out["_ingested_at"] = datetime.now(timezone.utc).replace(tzinfo=None)
        out["_batch_id"] = batch_id or str(uuid.uuid4())
        return out

    def _pandas_to_arrow(self, df: pd.DataFrame) -> pa.Table:
        """Convert pandas DataFrame to PyArrow Table, preserving Arrow date32 columns."""
        work = df.copy()
        arrow_date_cols: dict[str, pd.Series] = {}
        for col in work.columns:
            dtype = work[col].dtype
            if isinstance(dtype, pd.ArrowDtype) and pa.types.is_date(
                dtype.pyarrow_dtype
            ):
                arrow_date_cols[col] = work[col]
                work = work.drop(columns=[col])
        if not arrow_date_cols:
            return super()._pandas_to_arrow(work)
        base_table = super()._pandas_to_arrow(work)
        ordered_arrays: list[pa.Array | pa.ChunkedArray] = []
        ordered_fields: list[pa.Field] = []
        for col in df.columns:
            if col in arrow_date_cols:
                arr = pa.array(arrow_date_cols[col], type=pa.date32())
                ordered_arrays.append(arr)
                ordered_fields.append(pa.field(col, pa.date32(), nullable=True))
            else:
                ordered_arrays.append(base_table[col])
                ordered_fields.append(base_table.schema.field(col))
        return pa.Table.from_arrays(
            ordered_arrays, schema=pa.schema(ordered_fields)
        )

    def write_dataframe(
        self,
        df: pd.DataFrame,
        database: str,
        table: str,
        partition_spec: Sequence[tuple[str, str]] | None = None,
        mode: str = "append",
        add_metadata: bool = True,
        source: str | None = None,
        delete_filter: str | None = None,
        merge_keys: Sequence[str] | None = None,
        bulk_arrow: bool = False,
        *,
        natural_key: Sequence[str] = (),
        scope_filter: Mapping[str, Any] | None = None,
        replace_partitions: Sequence[str] | None = None,
        min_replace_ratio: float = 1e-9,
        allow_empty_replace: bool = False,
        dedup_policy: DedupPolicy = "keep_last",
        compare_ignore_columns: tuple[str, ...] = DEFAULT_COMPARE_IGNORE_COLUMNS,
        column_contracts: Mapping[str, str] | None = None,
        batch_id: str | None = None,
    ) -> str:
        if not self.uses_pyiceberg():
            return super().write_dataframe(
                df=df,
                database=database,
                table=table,
                partition_spec=list(partition_spec) if partition_spec else None,
                mode=mode,
                add_metadata=add_metadata,
                source=source,
                delete_filter=delete_filter,
                merge_keys=merge_keys,
                bulk_arrow=bulk_arrow,
            )

        from pyiceberg.io.pyarrow import schema_to_pyarrow

        if mode not in {"append", "overwrite", "replace_scope", "upsert_scope"}:
            raise ValueError(
                f"Unsupported WhoScored write mode {mode!r}; "
                "expected append, overwrite, replace_scope, or upsert_scope"
            )
        if delete_filter is not None:
            raise ValueError(
                "Raw SQL delete_filter is not supported in PyIceberg mode; "
                "use scope_filter with mode='replace_scope' or replace_partitions"
            )
        if merge_keys and replace_partitions:
            raise ValueError("merge_keys and replace_partitions are mutually exclusive")

        effective_source = source or "whoscored"
        effective_mode = mode
        if mode == "overwrite" or replace_partitions:
            effective_mode = "replace_scope"
        elif merge_keys:
            effective_mode = "upsert_scope"

        effective_nk = tuple(merge_keys or natural_key)

        if df.empty:
            if mode == "overwrite" and not scope_filter:
                raise ValueError(
                    "empty full-table overwrite is ambiguous; use an explicit scope_filter"
                )
            if effective_mode == "replace_scope" and scope_filter:
                self.ensure_whoscored_table(
                    database,
                    table,
                    column_contracts,
                    arrow_schema=self._pandas_to_arrow(df).schema
                    if column_contracts is None
                    else None,
                    partition_spec=partition_spec,
                )
                self.commit_batch(
                    [],
                    WriteSpec(
                        database=database,
                        table=table,
                        mode="replace_scope",
                        natural_key=effective_nk,
                        scope_filter=dict(scope_filter),
                        source=effective_source,
                        batch_id=batch_id,
                        min_replace_ratio=min_replace_ratio,
                        allow_empty_replace=allow_empty_replace,
                        dedup_policy=dedup_policy,
                        compare_ignore_columns=compare_ignore_columns,
                    ),
                )
                return f"{self.catalog}.{database}.{table}"
            logger.warning("Empty DataFrame, skipping write to %s.%s", database, table)
            return f"{self.catalog}.{database}.{table}"

        if add_metadata:
            df = self._add_metadata_columns(df, effective_source, batch_id=batch_id)

        arrow_table = self._pandas_to_arrow(df)
        target = self.ensure_whoscored_table(
            database,
            table,
            column_contracts,
            arrow_schema=arrow_table.schema if column_contracts is None else None,
            partition_spec=partition_spec,
        )
        target_pa_schema = schema_to_pyarrow(target.schema())

        if effective_mode == "append" and not effective_nk and not replace_partitions:
            import pyarrow.compute as pc

            for field in target_pa_schema:
                if field.name not in arrow_table.column_names:
                    continue
                col = arrow_table.column(field.name)
                if pa.types.is_integer(field.type) and pa.types.is_floating(col.type):
                    cleaned = pc.if_else(
                        pc.fill_null(pc.is_nan(col), False),
                        pa.scalar(None, type=col.type),
                        col,
                    )
                    casted = pc.cast(cleaned, field.type, safe=True)
                    idx = arrow_table.schema.get_field_index(field.name)
                    arrow_table = arrow_table.set_column(idx, field.name, casted)
            self.commit_arrow_append(
                arrow_table,
                WriteSpec(
                    database=database,
                    table=table,
                    mode="append",
                    natural_key=(),
                    scope_filter=dict(scope_filter or {}),
                    source=effective_source,
                    batch_id=batch_id,
                    min_replace_ratio=min_replace_ratio,
                    allow_empty_replace=allow_empty_replace,
                    dedup_policy=dedup_policy,
                    compare_ignore_columns=compare_ignore_columns,
                ),
            )
            return f"{self.catalog}.{database}.{table}"

        normalized_rows = normalize_rows_for_arrow_schema(
            arrow_table.to_pylist(),
            target_pa_schema,
        )

        if replace_partitions and not scope_filter:
            grouped: dict[tuple[Any, ...], tuple[dict[str, Any], list[dict[str, Any]]]] = {}
            order: list[tuple[Any, ...]] = []
            for row in normalized_rows:
                smap: dict[str, Any] = {}
                kparts: list[Any] = []
                for col in replace_partitions:
                    val = row.get(col)
                    if val is None:
                        raise ValueError(
                            f"replace_partitions column {col!r} must not be null"
                        )
                    smap[col] = val
                    kparts.append(val)
                skey = tuple(kparts)
                if skey not in grouped:
                    order.append(skey)
                    grouped[skey] = (smap, [])
                grouped[skey][1].append(row)
            batches = [grouped[k] for k in order]
        else:
            batches = [(dict(scope_filter or {}), normalized_rows)]

        for batch_scope, batch_rows in batches:
            self.commit_batch(
                batch_rows,
                WriteSpec(
                    database=database,
                    table=table,
                    mode=effective_mode,  # type: ignore[arg-type]
                    natural_key=effective_nk,
                    scope_filter=batch_scope,
                    source=effective_source,
                    batch_id=batch_id,
                    min_replace_ratio=min_replace_ratio,
                    allow_empty_replace=allow_empty_replace,
                    dedup_policy=dedup_policy,
                    compare_ignore_columns=compare_ignore_columns,
                ),
            )
        return f"{self.catalog}.{database}.{table}"

    def _append_dataframe_pyiceberg(self, arrow_table, *, database, table):
        _ensure_pyiceberg_bucket_pyarrow_support()
        return super()._append_dataframe_pyiceberg(
            arrow_table, database=database, table=table
        )

    def replace_identity_partition_arrow_batches(
        self, arrow_tables, *, database, table, partition_column, partition_value
    ):
        _ensure_pyiceberg_bucket_pyarrow_support()
        return super().replace_identity_partition_arrow_batches(
            arrow_tables,
            database=database,
            table=table,
            partition_column=partition_column,
            partition_value=partition_value,
        )
