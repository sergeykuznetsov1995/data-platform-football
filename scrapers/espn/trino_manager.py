"""Iceberg & legacy Trino managers for the ESPN Bronze contour (#1557, #2730).

Default runtime backend (``ESPN_BRONZE_WRITER=pyiceberg``) executes all DDL,
reads, and writes directly against the Iceberg REST catalog (Lakekeeper) and
SeaweedFS S3 via ``PyIcebergBronzeWriter`` — zero Trino connections or queries
are opened by ``dag_espn_current``, ``dag_espn_history``, or ``reparse_raw``.

``EspnTrinoTableManager`` remains available strictly for read-only DQ/host
verification scripts (``criterion.py``, ``scripts/espn_history_host.py``,
``measure_pace.py``) and emergency ``ESPN_BRONZE_WRITER=trino`` fallback.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
import uuid
from typing import Any, Callable, Iterable, Mapping, Sequence

import pyarrow as pa
from trino.exceptions import Http502Error, Http503Error, Http504Error, TrinoConnectionError

from scrapers.base import trino_manager as base
from scrapers.base.iceberg_writer import IcebergWriter, _pyiceberg_s3_properties
from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
    _canonical_arrow_rows,
    _ensure_pyiceberg_delta_delete_compat,
    deduplicate_rows,
    rows_to_aligned_arrow,
)
from scrapers.espn.trino_budget import (
    BudgetConnection,
    DEFAULT_SCHEMA,
    default_budget,
    may_change_data,
)
from scrapers.whoscored.trino_budget import WRITE_TIMEOUT

logger = logging.getLogger(__name__)

ESPN_USER = "src_espn"
BRONZE_WRITER_ENV = "ESPN_BRONZE_WRITER"
BRONZE_WRITER_PYICEBERG = "pyiceberg"
BRONZE_WRITER_TRINO = "trino"
_VALID_BRONZE_WRITERS = frozenset({BRONZE_WRITER_PYICEBERG, BRONZE_WRITER_TRINO})

AMBIGUOUS_TRANSPORT_ERRORS = (TrinoConnectionError, Http502Error, Http503Error, Http504Error)
# The driver default is a 30-second per-request timeout. Submitting the
# statement itself — an offline replay batch carries one INSERT with tens of
# thousands of literal rows — can block past it while Trino parses the body,
# surfacing as an ambiguous-write stop (#2108: 28,022-row events INSERT).
# 300s covers statement submission with margin; execution stays bounded
# server-side by ``query_max_run_time``.
REQUEST_TIMEOUT = 300
SESSION_PROPERTIES = {
    "enable_dynamic_filtering": "false",
    "query_max_run_time": f"{WRITE_TIMEOUT}s",
}


def espn_bronze_writer_backend(environ: Mapping[str, str] | None = None) -> str:
    """Return the active ESPN Bronze writer backend ('pyiceberg' by default)."""
    env = os.environ if environ is None else environ
    raw = str(env.get(BRONZE_WRITER_ENV, "")).strip().lower()
    if not raw:
        return BRONZE_WRITER_PYICEBERG
    if raw not in _VALID_BRONZE_WRITERS:
        raise ValueError(
            f"Unsupported {BRONZE_WRITER_ENV}={raw!r}; "
            f"expected one of {sorted(_VALID_BRONZE_WRITERS)}"
        )
    return raw


class EspnTrinoTableManager(base.TrinoTableManager):
    """``TrinoTableManager`` whose connections disable dynamic filtering.

    Retained for read-only DQ/host scripts and emergency fallback.
    Tombstone replace-MERGEs also run non-replay-safe here
    (``_execute_replacement``): an ambiguous connection loss raises
    ``TrinoAmbiguousWriteError`` instead of replaying the insert rows.
    """

    def __init__(self, host="trino", port=None, user=ESPN_USER, catalog="iceberg",
                 *, budget=None):
        # Keep the base constructor's positional API and its connection/cache locks.
        super().__init__(host, port or int(os.environ.get("TRINO_PORT", 8443)),
                         ESPN_USER, catalog)
        self._password = os.environ.get("TRINO_SRC_ESPN_PASSWORD")
        self._budget = default_budget() if budget is None else budget

    def _require_password(self):
        self._password = os.environ.get("TRINO_SRC_ESPN_PASSWORD")
        if not self._password:
            raise base.TrinoError("ESPN Trino requires TRINO_SRC_ESPN_PASSWORD")
        return self._password

    def _connect_with_retry(self):
        self._require_password()
        return super()._connect_with_retry()

    def _create_connection(self):
        password = self._require_password()
        connection = base.trino.dbapi.connect(
            host=self.host,
            port=self.port,
            user=ESPN_USER,
            catalog=self.catalog,
            schema=DEFAULT_SCHEMA,
            http_scheme="https",
            auth=base.trino.auth.BasicAuthentication(ESPN_USER, password),
            verify=False,
            session_properties=dict(SESSION_PROPERTIES),
            # A retry of the initial HTTP POST could replay a committed write.
            max_attempts=1,
            # Large literal INSERTs outrun the driver's 30s default (#2108).
            request_timeout=REQUEST_TIMEOUT,
        )
        return BudgetConnection(connection, self._budget, self.catalog)

    def _execute(self, sql, fetch=False, params=None, *, replay_safe=True):
        mutation = may_change_data(sql)
        try:
            return super()._execute(sql, fetch, params, replay_safe=replay_safe and not mutation)
        except base.TrinoAmbiguousWriteError:
            raise
        except base.TrinoError as error:
            # The base wraps statement failures with their driver cause. An
            # exhausted connection probe raises a TrinoError without one.
            cause = error.__cause__
            if mutation and isinstance(cause, AMBIGUOUS_TRANSPORT_ERRORS):
                raise base.TrinoAmbiguousWriteError(
                    f"ESPN write may have committed and must not be replayed: {cause}"
                ) from cause
            raise

    def _execute_committing(self, sql, *, replay_safe=False):
        # Only a structured, definite commit rejection permits another attempt.
        return super()._execute_committing(sql, replay_safe=False)

    def _execute_replacement(self, sql: str) -> None:
        """Run the tombstone replace-MERGE with strict replay protection."""
        return self._execute_committing(sql, replay_safe=False)


class _EspnPyIcebergBronzeWriter(PyIcebergBronzeWriter):
    """``PyIcebergBronzeWriter`` that caches the REST catalog and S3 ``PyArrowFileIO``."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._io_lock = threading.Lock()
        self._cached_catalog: Any = None
        self._cached_file_io: Any = None

    def _open_catalog(self):
        if self._catalog_factory is not None:
            return self._catalog_factory()
        with self._io_lock:
            if self._cached_catalog is None:
                self._cached_catalog = super()._open_catalog()
            return self._cached_catalog

    def _get_file_io(self):
        with self._io_lock:
            if self._cached_file_io is None:
                from pyiceberg.io.pyarrow import PyArrowFileIO

                self._cached_file_io = PyArrowFileIO(_pyiceberg_s3_properties(os.environ))
            return self._cached_file_io

    def load_table(self, database: str, table: str):
        _ensure_pyiceberg_delta_delete_compat()
        catalog = self._open_catalog()
        target = catalog.load_table(f"{database}.{table}")
        if self._catalog_factory is None:
            target.io = self._get_file_io()
        return target

    def reset_cache(self) -> None:
        with self._io_lock:
            self._cached_catalog = None
            self._cached_file_io = None


class EspnIcebergWriter(IcebergWriter):
    """Zero-Trino ESPN Bronze & ops Iceberg store backed by ``PyIcebergBronzeWriter``."""

    def __init__(
        self,
        trino_host: str | None = None,
        trino_port: int | None = None,
        catalog: str = "iceberg",
        *,
        bronze_writer_backend: str | None = None,
        pyiceberg_writer: PyIcebergBronzeWriter | None = None,
        catalog_factory: Callable[[], Any] | None = None,
        max_commit_retries: int = 8,
        retry_base_seconds: float = 0.5,
        retry_cap_seconds: float = 8.0,
        sleep: Callable[[float], None] = time.sleep,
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
        self._max_commit_retries = max_commit_retries
        self._retry_base_seconds = retry_base_seconds
        self._retry_cap_seconds = retry_cap_seconds
        self._sleep = sleep
        super().__init__(trino_host=trino_host, trino_port=trino_port, catalog=catalog)

    @property
    def uses_pyiceberg(self) -> bool:
        """True when operations run directly through PyIceberg (0 Trino queries)."""
        if self._bronze_writer_backend is not None:
            return self._bronze_writer_backend == BRONZE_WRITER_PYICEBERG
        if self._pyiceberg_writer is not None or self._catalog_factory is not None:
            return True
        return espn_bronze_writer_backend() == BRONZE_WRITER_PYICEBERG

    @property
    def pyiceberg_writer(self) -> PyIcebergBronzeWriter:
        if self._pyiceberg_writer is None:
            self._pyiceberg_writer = _EspnPyIcebergBronzeWriter(
                catalog_factory=self._catalog_factory,
                catalog_name="espn_pyiceberg_writer",
                max_commit_retries=self._max_commit_retries,
                retry_base_seconds=self._retry_base_seconds,
                retry_cap_seconds=self._retry_cap_seconds,
                sleep=self._sleep,
            )
        return self._pyiceberg_writer

    @property
    def connection(self) -> Any:
        """Return ``self`` in zero-Trino PyIceberg mode, or the Trino DB-API connection."""
        if self.uses_pyiceberg:
            return self
        return self._get_trino_manager().connection

    def _get_trino_manager(self):
        if self._trino_manager is None:
            self._trino_manager = EspnTrinoTableManager(
                host=self.trino_host, port=self.trino_port, catalog=self.catalog
            )
        return self._trino_manager

    def close(self) -> None:
        if isinstance(self._pyiceberg_writer, _EspnPyIcebergBronzeWriter):
            self._pyiceberg_writer.reset_cache()
        manager = self._trino_manager
        if manager is not None:
            self._trino_manager = None
            closer = getattr(manager, "close", None)
            if callable(closer):
                closer()

    def __enter__(self) -> "EspnIcebergWriter":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


_ESPN_ICEBERG_WRITER_CLS = EspnIcebergWriter


def extract_pyiceberg_writer(backend: Any) -> PyIcebergBronzeWriter | None:
    """Return ``PyIcebergBronzeWriter`` when *backend* uses zero-Trino PyIceberg."""
    if isinstance(backend, PyIcebergBronzeWriter):
        return backend
    if isinstance(backend, _ESPN_ICEBERG_WRITER_CLS):
        return backend.pyiceberg_writer if backend.uses_pyiceberg else None
    return None


def ensure_pyiceberg_table(
    pywriter: PyIcebergBronzeWriter,
    database: str,
    table: str,
    arrow_schema: pa.Schema,
    *,
    partition_columns: Sequence[str] = (),
    day_partition_col: str | None = None,
):
    """Create namespace & Iceberg table if missing and additively evolve new columns."""
    from pyiceberg.exceptions import CommitFailedException, NoSuchTableError

    if partition_columns and day_partition_col is not None:
        raise ValueError("partition_columns and day_partition_col are mutually exclusive")

    try:
        target = pywriter.load_table(database, table)
    except NoSuchTableError:
        if day_partition_col is not None:
            from pyiceberg.partitioning import PartitionField, PartitionSpec
            from pyiceberg.transforms import DayTransform

            catalog = pywriter._open_catalog()
            catalog.create_namespace_if_not_exists(database)
            iceberg_schema = PyIcebergBronzeWriter._arrow_schema_to_iceberg(arrow_schema)
            source_field = iceberg_schema.find_field(day_partition_col)
            spec = PartitionSpec(
                PartitionField(
                    source_id=source_field.field_id,
                    field_id=1000,
                    transform=DayTransform(),
                    name=f"{day_partition_col}_day",
                )
            )
            catalog.create_table_if_not_exists(
                f"{database}.{table}",
                schema=iceberg_schema,
                partition_spec=spec,
            )
        else:
            pywriter.ensure_table(
                database,
                table,
                arrow_schema,
                partition_columns=tuple(partition_columns),
            )
        target = pywriter.load_table(database, table)

    for attempt in range(pywriter._max_commit_retries):
        existing_cols = {field.name.lower() for field in target.schema().fields}
        missing_fields = [
            field for field in arrow_schema if field.name.lower() not in existing_cols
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
            delay = min(
                pywriter._retry_cap_seconds,
                pywriter._retry_base_seconds * (2**attempt),
            )
            delay += random.uniform(0.0, pywriter._retry_base_seconds)
            pywriter._sleep(delay)
            target = pywriter.load_table(database, table)
    return target


def combine_or_expressions(predicates: Sequence[Any]) -> Any:
    """Combine *predicates* into a balanced binary ``Or(...)`` tree (depth O(log2 N))."""
    from pyiceberg.expressions import Or

    if not predicates:
        raise ValueError("combine_or_expressions requires at least one predicate")
    level = list(predicates)
    while len(level) > 1:
        next_level: list[Any] = []
        for idx in range(0, len(level), 2):
            if idx + 1 < len(level):
                next_level.append(Or(level[idx], level[idx + 1]))
            else:
                next_level.append(level[idx])
        level = next_level
    return level[0]


def scan_pyiceberg_rows(
    pywriter: PyIcebergBronzeWriter,
    database: str,
    table: str,
    *,
    columns: Sequence[str],
    scope_filter: Mapping[str, Any] | None = None,
    row_filter_expr: Any = None,
    missing_ok: bool = False,
) -> list[dict[str, Any]]:
    """Read projected columns from *database.table* via PyIceberg without Trino."""
    from pyiceberg.exceptions import NoSuchTableError

    if scope_filter is not None and row_filter_expr is not None:
        raise ValueError("Provide at most one of scope_filter or row_filter_expr")
    ordered_cols = list(dict.fromkeys(columns))
    if not ordered_cols:
        raise ValueError("columns must not be empty")
    try:
        if row_filter_expr is not None:
            target = pywriter.load_table(database, table)
            arrow_tbl = (
                target.scan(
                    row_filter=row_filter_expr,
                    selected_fields=tuple(ordered_cols),
                )
                .to_arrow()
                .select(ordered_cols)
            )
        else:
            arrow_tbl = pywriter.scan_keys(
                database,
                table,
                ordered_cols,
                scope_filter=scope_filter,
            )
        return arrow_tbl.to_pylist()
    except NoSuchTableError:
        if missing_ok:
            return []
        raise


def replace_partitions_events(
    pywriter: PyIcebergBronzeWriter,
    *,
    database: str,
    table: str,
    arrow_schema: pa.Schema,
    natural_key: tuple[str, ...],
    partitions: Sequence[tuple[str, int, Iterable[int], Sequence[Mapping[str, Any]]]],
    batch_id: str | None = None,
    compare_ignore_columns: tuple[str, ...] = DEFAULT_COMPARE_IGNORE_COLUMNS,
) -> WriteResult:
    """Atomically replace *event_ids* across multiple ``(slug, year)`` partitions in 1 scan + 1 commit."""
    from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
    from pyiceberg.expressions import And, EqualTo
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    if not partitions:
        raise ValueError("replace_partitions_events requires at least one partition")

    seen_partitions: set[tuple[str, int]] = set()
    prepared: list[tuple[str, int, set[int], list[dict[str, Any]]]] = []
    total_input = 0
    total_deduped = 0
    for slug, year, event_ids, incoming_rows in partitions:
        year_int = int(year)
        part_key = (slug, year_int)
        if part_key in seen_partitions:
            raise ValueError(f"duplicate partition {part_key} in replace_partitions_events")
        seen_partitions.add(part_key)

        target_eids = {int(eid) for eid in event_ids}
        if not target_eids:
            raise ValueError("replace_partition_events requires at least one event_id")

        total_input += len(incoming_rows)
        deduped_incoming = deduplicate_rows(
            incoming_rows,
            natural_key,
            policy="keep_last",
            ignore_columns=compare_ignore_columns,
        )
        total_deduped += len(deduped_incoming)
        for row in deduped_incoming:
            if (
                row.get("competition_slug") != slug
                or int(row["season_year"]) != year_int
                or int(row["event_id"]) not in target_eids
            ):
                raise ValueError(
                    f"{table}: incoming row ({row.get('competition_slug')}, "
                    f"{row.get('season_year')}, {row.get('event_id')}) outside batch scope "
                    f"{slug}:{year_int}"
                )
        prepared.append((slug, year_int, target_eids, deduped_incoming))

    effective_batch_id = batch_id or f"pyiceberg-{uuid.uuid4().hex[:16]}"
    table_fqn = f"iceberg.{database}.{table}"
    all_expr = combine_or_expressions(
        [
            And(EqualTo("competition_slug", slug), EqualTo("season_year", year_int))
            for slug, year_int, _, _ in prepared
        ]
    )

    for attempt in range(pywriter._max_commit_retries):
        try:
            try:
                target = pywriter.load_table(database, table)
            except NoSuchTableError:
                target = ensure_pyiceberg_table(
                    pywriter,
                    database,
                    table,
                    arrow_schema,
                    partition_columns=("competition_slug", "season_year"),
                )
            existing_raw = target.scan(row_filter=all_expr).to_arrow()
            existing_count = existing_raw.num_rows
            target_pa_schema = schema_to_pyarrow(target.schema())

            indices_by_part: dict[tuple[str, int], list[int]] = {}
            eids_col: list[Any] = []
            existing_aligned: pa.Table | None = None
            if existing_count > 0:
                existing_aligned = existing_raw.select(target_pa_schema.names).cast(
                    target_pa_schema
                )
                slugs_col = existing_aligned["competition_slug"].to_pylist()
                years_col = existing_aligned["season_year"].to_pylist()
                eids_col = existing_aligned["event_id"].to_pylist()
                for idx in range(existing_count):
                    pk = (slugs_col[idx], int(years_col[idx]))
                    indices_by_part.setdefault(pk, []).append(idx)

            changed_scopes: list[tuple[str, int]] = []
            delete_scopes: list[tuple[str, int]] = []
            write_parts: list[pa.Table] = []

            for slug, year_int, target_eids, deduped_incoming in prepared:
                part_indices = indices_by_part.get((slug, year_int), ())
                keep_indices: list[int] = []
                replace_indices: list[int] = []
                for idx in part_indices:
                    if int(eids_col[idx]) in target_eids:
                        replace_indices.append(idx)
                    else:
                        keep_indices.append(idx)

                incoming_arrow = rows_to_aligned_arrow(deduped_incoming, target_pa_schema)
                if len(replace_indices) == incoming_arrow.num_rows:
                    if incoming_arrow.num_rows == 0:
                        continue
                    assert existing_aligned is not None
                    replaced_existing = existing_aligned.take(
                        pa.array(replace_indices, type=pa.int64())
                    )
                    if _canonical_arrow_rows(
                        replaced_existing, ignore_columns=compare_ignore_columns
                    ) == _canonical_arrow_rows(
                        incoming_arrow, ignore_columns=compare_ignore_columns
                    ):
                        continue

                changed_scopes.append((slug, year_int))
                if part_indices:
                    delete_scopes.append((slug, year_int))
                if keep_indices:
                    assert existing_aligned is not None
                    write_parts.append(
                        existing_aligned.take(pa.array(keep_indices, type=pa.int64()))
                    )
                if incoming_arrow.num_rows > 0:
                    write_parts.append(incoming_arrow)

            if not changed_scopes:
                return WriteResult(
                    table_fqn=table_fqn,
                    mode="replace_scope",
                    rows_input=total_input,
                    rows_deduped=total_deduped,
                    rows_written=0,
                    existing_scope_rows=existing_count,
                    skipped_idempotent=True,
                    snapshot_id=pywriter._current_snapshot_id(target),
                    batch_id=effective_batch_id,
                )

            merged_arrow = (
                write_parts[0]
                if len(write_parts) == 1
                else (
                    pa.concat_tables(write_parts)
                    if write_parts
                    else rows_to_aligned_arrow([], target_pa_schema)
                )
            )
            props = {
                "dpf.source": "espn",
                "dpf.operation": "replace-scope",
                "dpf.batch_id": effective_batch_id,
            }
            with target.transaction() as tx:
                if delete_scopes:
                    delete_expr = combine_or_expressions(
                        [
                            And(EqualTo("competition_slug", s), EqualTo("season_year", y))
                            for s, y in delete_scopes
                        ]
                    )
                    tx.delete(delete_expr, snapshot_properties=props)
                if merged_arrow.num_rows > 0:
                    tx.append(merged_arrow, snapshot_properties=props)

            refreshed = pywriter.load_table(database, table)
            return WriteResult(
                table_fqn=table_fqn,
                mode="replace_scope",
                rows_input=total_input,
                rows_deduped=total_deduped,
                rows_written=merged_arrow.num_rows,
                existing_scope_rows=existing_count,
                skipped_idempotent=False,
                snapshot_id=pywriter._current_snapshot_id(refreshed),
                batch_id=effective_batch_id,
            )
        except CommitFailedException as exc:
            if attempt >= pywriter._max_commit_retries - 1:
                raise
            delay = min(
                pywriter._retry_cap_seconds,
                pywriter._retry_base_seconds * (2**attempt),
            )
            delay += random.uniform(0.0, pywriter._retry_base_seconds)
            logger.warning(
                "Iceberg commit conflict for %s (attempt %d/%d), retrying in %.2fs: %s",
                table_fqn,
                attempt + 1,
                pywriter._max_commit_retries,
                delay,
                exc,
            )
            pywriter._sleep(delay)

    raise RuntimeError(f"Exhausted commit retries for {table_fqn}")  # pragma: no cover


def replace_partition_events(
    pywriter: PyIcebergBronzeWriter,
    *,
    database: str,
    table: str,
    arrow_schema: pa.Schema,
    natural_key: tuple[str, ...],
    slug: str,
    year: int,
    event_ids: Iterable[int],
    incoming_rows: Sequence[Mapping[str, Any]],
    batch_id: str | None = None,
    preloaded_partition_rows: Sequence[Mapping[str, Any]] | None = None,
    compare_ignore_columns: tuple[str, ...] = DEFAULT_COMPARE_IGNORE_COLUMNS,
) -> WriteResult:
    """Atomically replace *event_ids* inside partition ``(slug, year)`` while keeping siblings.

    Uses ``PyIcebergBronzeWriter.commit_batch(..., mode="replace_scope")`` on
    ``scope_filter={"competition_slug": slug, "season_year": int(year)}`` so:
    - untouched sibling ``event_id``s in the partition keep 100% of their rows & stamps;
    - replaced ``event_id``s completely swap their child rows (including shrinking to 0
      rows when a match has ``summary=None``);
    - an unchanged repeat returns ``skipped_idempotent=True`` (0 new Iceberg snapshots).
    """
    if preloaded_partition_rows is None:
        return replace_partitions_events(
            pywriter,
            database=database,
            table=table,
            arrow_schema=arrow_schema,
            natural_key=natural_key,
            partitions=[(slug, year, event_ids, incoming_rows)],
            batch_id=batch_id,
            compare_ignore_columns=compare_ignore_columns,
        )

    target_eids = {int(eid) for eid in event_ids}
    if not target_eids:
        raise ValueError("replace_partition_events requires at least one event_id")

    scope = {"competition_slug": slug, "season_year": int(year)}
    deduped_incoming = deduplicate_rows(
        incoming_rows,
        natural_key,
        policy="keep_last",
        ignore_columns=compare_ignore_columns,
    )
    for row in deduped_incoming:
        if (
            row.get("competition_slug") != slug
            or int(row["season_year"]) != int(year)
            or int(row["event_id"]) not in target_eids
        ):
            raise ValueError(
                f"{table}: incoming row ({row.get('competition_slug')}, "
                f"{row.get('season_year')}, {row.get('event_id')}) outside batch scope "
                f"{slug}:{year}"
            )

    existing_rows = [dict(r) for r in preloaded_partition_rows]
    kept_siblings = [
        row for row in existing_rows if int(row["event_id"]) not in target_eids
    ]
    combined = kept_siblings + deduped_incoming
    existing_total = len(existing_rows)
    allow_empty = len(combined) == 0
    if existing_total == 0 or len(combined) >= existing_total:
        min_ratio = 1.0
    else:
        min_ratio = max(1e-9, len(combined) / existing_total)

    spec = WriteSpec(
        database=database,
        table=table,
        mode="replace_scope",
        natural_key=natural_key,
        scope_filter=scope,
        source="espn",
        batch_id=batch_id,
        min_replace_ratio=min_ratio,
        allow_empty_replace=allow_empty,
        dedup_policy="keep_last",
        compare_ignore_columns=compare_ignore_columns,
    )
    return pywriter.commit_batch(combined, spec)
