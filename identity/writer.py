"""PyIceberg writer adapter for iceberg.identity.* reusing PyIcebergBronzeWriter (P4b #2888).

Composes scrapers.base.pyiceberg_writer.PyIcebergBronzeWriter without modifying it:
- Ensures all 14 Iceberg tables exist with exact schemas from identity.schemas.pyiceberg_schemas().
- Append-only tables commit strictly new PK rows via PyArrow (0 snapshots on identical replay).
- Immutable partition tables (e.g. 4M-row ref_reep_bridge) stream strictly unseen partitions
  directly from DuckDB in Arrow batches (no full-table read_all() or Arrow filter copy).
- Scoped upsert tables commit via PyIcebergBronzeWriter.commit_upsert_scopes (0 snapshots on replay).
- Keyed state tables enforce completeness guard on empty/shrinking publishes and overwrite atomically.
- Unified identity_manifest records input_silver entries + output_identity snapshot IDs LAST,
  and updates DuckDB identity_manifest strictly after Iceberg commit succeeds.
- Hydrates DuckDB IdentityStore directly from Iceberg (PyIceberg scan -> PyArrow -> DuckDB).
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Literal, Mapping, Sequence

import duckdb
import pyarrow as pa
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.io.pyarrow import schema_to_pyarrow
from ulid import ULID

from identity.schemas import IDENTITY_TABLES, pyiceberg_schemas
from identity.snapshot import InputSliceManifest, TableSliceEntry
from identity.store import IdentityStore
from scrapers.base.pyiceberg_writer import (
    CompletenessGuardError,
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
    align_arrow_table_to_schema,
)

TableWriteKind = Literal["append_only", "upsert_scope", "keyed_state", "immutable_partition"]

STREAM_BATCH_ROWS = 250_000


@dataclass(frozen=True)
class IdentityTableWriteSpec:
    table_name: str
    kind: TableWriteKind
    primary_key: tuple[str, ...]
    scope_column: str | None = None
    partition_columns: tuple[str, ...] = ()
    compare_ignore_columns: tuple[str, ...] = ()


IDENTITY_TABLE_WRITE_SPECS: dict[str, IdentityTableWriteSpec] = {
    # Append-only logs & journals (7 tables)
    "source_ref_assertion": IdentityTableWriteSpec(
        "source_ref_assertion", "append_only", ("assertion_id",)
    ),
    "decision_log": IdentityTableWriteSpec(
        "decision_log", "append_only", ("decision_id",)
    ),
    "manual_override": IdentityTableWriteSpec(
        "manual_override", "append_only", ("override_id",)
    ),
    "candidate_pair": IdentityTableWriteSpec(
        "candidate_pair", "append_only", ("candidate_pair_id",)
    ),
    "evidence": IdentityTableWriteSpec(
        "evidence", "append_only", ("evidence_id",)
    ),
    "change_feed": IdentityTableWriteSpec(
        "change_feed", "append_only", ("event_id",)
    ),
    "identity_manifest": IdentityTableWriteSpec(
        "identity_manifest", "append_only", ("manifest_id",)
    ),
    # Scoped upsert tables with immutable partition/scope column (3 tables)
    "entity": IdentityTableWriteSpec(
        "entity",
        "upsert_scope",
        ("entity_id",),
        scope_column="entity_type",
        partition_columns=("entity_type",),
        compare_ignore_columns=("updated_at",),
    ),
    "redirect": IdentityTableWriteSpec(
        "redirect",
        "upsert_scope",
        ("old_entity_id",),
        scope_column="entity_type",
        partition_columns=("entity_type",),
        compare_ignore_columns=("updated_at",),
    ),
    "review_item": IdentityTableWriteSpec(
        "review_item",
        "upsert_scope",
        ("review_item_id",),
        scope_column="queue",
        partition_columns=("queue",),
        compare_ignore_columns=(),
    ),
    # Immutable partition table streamed per partition directly from DuckDB (1 table)
    "ref_reep_bridge": IdentityTableWriteSpec(
        "ref_reep_bridge",
        "immutable_partition",
        ("release_id", "reep_id", "provider", "namespace", "external_id"),
        scope_column="release_id",
        partition_columns=("release_id",),
        compare_ignore_columns=("loaded_at",),
    ),
    # Keyed mutable state tables (3 tables)
    "canonical_match": IdentityTableWriteSpec(
        "canonical_match",
        "keyed_state",
        ("match_entity_id",),
        compare_ignore_columns=("updated_at",),
    ),
    "club_team": IdentityTableWriteSpec(
        "club_team",
        "keyed_state",
        ("team_entity_id",),
        compare_ignore_columns=("updated_at",),
    ),
    "season_phase": IdentityTableWriteSpec(
        "season_phase",
        "keyed_state",
        ("phase_entity_id",),
        compare_ignore_columns=("updated_at",),
    ),
}

DATA_TABLES_ORDER: tuple[str, ...] = tuple(
    t for t in IDENTITY_TABLES if t != "identity_manifest"
)


@dataclass(frozen=True)
class PublishSummary:
    identity_version: str
    run_id: str
    database: str
    table_results: dict[str, WriteResult]
    manifest_result: WriteResult | None
    manifest_published: bool
    snapshots_created: int
    total_rows_written: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "identity_version": self.identity_version,
            "run_id": self.run_id,
            "database": self.database,
            "manifest_published": self.manifest_published,
            "snapshots_created": self.snapshots_created,
            "total_rows_written": self.total_rows_written,
            "tables": {
                name: {
                    "mode": res.mode,
                    "rows_input": res.rows_input,
                    "rows_written": res.rows_written,
                    "skipped_idempotent": res.skipped_idempotent,
                    "snapshot_id": str(res.snapshot_id) if res.snapshot_id is not None else None,
                }
                for name, res in sorted(self.table_results.items())
            },
            "manifest_snapshot_id": (
                str(self.manifest_result.snapshot_id)
                if self.manifest_result is not None and self.manifest_result.snapshot_id is not None
                else None
            ),
        }


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _compute_table_key_hash_duckdb(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    pk_cols: Sequence[str],
) -> tuple[int, str]:
    """Compute (row_count, key_hash) directly in the source DuckDB connection (zero extra copy)."""
    row_count = int(con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])
    if row_count == 0:
        return 0, hashlib.sha256(b"").hexdigest()
    expr = " || '|' || ".join(f"COALESCE(CAST(\"{c}\" AS VARCHAR), '')" for c in pk_cols)
    if row_count > 100_000:
        row = con.execute(
            f"SELECT BIT_XOR(HASH({expr})), SUM(CAST(HASH({expr}) % 1000000007 AS BIGINT)) FROM {table_name}"
        ).fetchone()
        return row_count, hashlib.sha256(f"{row_count}:{row[0]}:{row[1]}".encode("utf-8")).hexdigest()
    rows = con.execute(f"SELECT {expr} AS k FROM {table_name} ORDER BY 1").fetchall()
    h = hashlib.sha256()
    for r in rows:
        h.update(str(r[0]).encode("utf-8"))
        h.update(b"\n")
    return row_count, h.hexdigest()


def _arrow_pk_tuples(table: pa.Table, pk_cols: Sequence[str]) -> list[tuple[Any, ...]]:
    if table.num_rows == 0:
        return []
    cols = [table[c].to_pylist() for c in pk_cols]
    return list(zip(*cols))


def _row_comparable_payload(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, datetime):
        return (val.astimezone(timezone.utc).replace(tzinfo=None) if val.tzinfo else val).isoformat(
            timespec="microseconds"
        )
    if isinstance(val, date):
        return val.isoformat()
    return val


def _canonical_row_map(
    table: pa.Table,
    pk_cols: Sequence[str],
    ignore_columns: Sequence[str],
) -> dict[tuple[Any, ...], tuple[Any, ...]]:
    if table.num_rows == 0:
        return {}
    ignored = set(ignore_columns)
    cmp_cols = [c for c in table.column_names if c not in ignored]
    pk_arrays = [table[c].to_pylist() for c in pk_cols]
    cmp_arrays = [table[c].to_pylist() for c in cmp_cols]
    out: dict[tuple[Any, ...], tuple[Any, ...]] = {}
    for idx in range(table.num_rows):
        pk = tuple(_row_comparable_payload(arr[idx]) for arr in pk_arrays)
        payload = tuple(_row_comparable_payload(arr[idx]) for arr in cmp_arrays)
        out[pk] = payload
    return out


def _read_duckdb_table_arrow(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    target_pa_schema: pa.Schema,
) -> pa.Table:
    col_list = ", ".join(target_pa_schema.names)
    reader = con.execute(f"SELECT {col_list} FROM {table_name}").to_arrow_reader()
    raw_table = reader.read_all()
    if raw_table.num_rows == 0:
        arrays = [pa.nulls(0, type=f.type) for f in target_pa_schema]
        return pa.Table.from_arrays(arrays, schema=target_pa_schema)
    return align_arrow_table_to_schema(raw_table, target_pa_schema)


def _table_exists_in_catalog(writer: PyIcebergBronzeWriter, database: str, table: str) -> bool:
    try:
        writer.load_table(database, table)
        return True
    except NoSuchTableError:
        return False


def _cast_schema_nullable(schema: pa.Schema) -> pa.Schema:
    return pa.schema([pa.field(f.name, f.type, nullable=True) for f in schema])


def _safe_align_for_readback(arrow_table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    if arrow_table.num_rows == 0:
        return pa.Table.from_arrays([pa.nulls(0, type=f.type) for f in target_schema], schema=target_schema)
    return align_arrow_table_to_schema(arrow_table, target_schema)


def _existing_row_count(writer: PyIcebergBronzeWriter, database: str, table_name: str, key_col: str) -> int:
    return int(writer.scan_keys(database, table_name, (key_col,)).num_rows)


class IdentityIcebergWriter:
    """Publishes and hydrates iceberg.identity.* tables via PyIcebergBronzeWriter."""

    def __init__(
        self,
        bronze_writer: PyIcebergBronzeWriter,
        *,
        database: str = "identity",
        source: str = "identity",
    ) -> None:
        self.bronze_writer = bronze_writer
        self.database = database
        self.source = source
        self._schemas = pyiceberg_schemas()

    def ensure_all_tables(self) -> list[str]:
        """Create namespace and all 14 Iceberg tables if missing (idempotent)."""
        created_or_checked: list[str] = []
        for table_name in IDENTITY_TABLES:
            spec = IDENTITY_TABLE_WRITE_SPECS[table_name]
            pa_schema = schema_to_pyarrow(self._schemas[table_name])
            self.bronze_writer.ensure_table(
                self.database,
                table_name,
                pa_schema,
                partition_columns=spec.partition_columns,
            )
            created_or_checked.append(f"{self.database}.{table_name}")
        return created_or_checked

    def _publish_append_only(
        self,
        table_name: str,
        incoming_arrow: pa.Table,
        spec: IdentityTableWriteSpec,
        run_id: str,
    ) -> WriteResult:
        fqn = f"iceberg.{self.database}.{table_name}"
        target = self.bronze_writer.load_table(self.database, table_name)
        existing_keys_arrow = self.bronze_writer.scan_keys(
            self.database, table_name, spec.primary_key
        )
        existing_count = existing_keys_arrow.num_rows

        if incoming_arrow.num_rows == 0:
            if existing_count > 0:
                raise CompletenessGuardError(
                    f"{fqn}: refusing empty append-only publish over {existing_count} existing Iceberg row(s)"
                )
            return WriteResult(
                table_fqn=fqn,
                mode="append",
                rows_input=0,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=0,
                skipped_idempotent=True,
                snapshot_id=self.bronze_writer._current_snapshot_id(target),
                batch_id=run_id,
            )

        if existing_count > 0:
            existing_pk_set = set(_arrow_pk_tuples(existing_keys_arrow, spec.primary_key))
            incoming_pks = _arrow_pk_tuples(incoming_arrow, spec.primary_key)
            new_indices = [
                idx for idx, pk in enumerate(incoming_pks) if pk not in existing_pk_set
            ]
            if not new_indices:
                return WriteResult(
                    table_fqn=fqn,
                    mode="append",
                    rows_input=incoming_arrow.num_rows,
                    rows_deduped=incoming_arrow.num_rows,
                    rows_written=0,
                    existing_scope_rows=existing_count,
                    skipped_idempotent=True,
                    snapshot_id=self.bronze_writer._current_snapshot_id(target),
                    batch_id=run_id,
                )
            delta_arrow = incoming_arrow.take(pa.array(new_indices, type=pa.int64()))
        else:
            delta_arrow = incoming_arrow

        return self.bronze_writer.commit_arrow_append(
            delta_arrow,
            WriteSpec(
                database=self.database,
                table=table_name,
                mode="append",
                natural_key=(),
                scope_filter={},
                source=self.source,
                batch_id=run_id,
            ),
        )

    def _publish_immutable_partition_streamed(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        target_pa_schema: pa.Schema,
        spec: IdentityTableWriteSpec,
        run_id: str,
        *,
        batch_rows: int = STREAM_BATCH_ROWS,
    ) -> WriteResult:
        """Stream unseen immutable partitions (e.g. ref_reep_bridge) from DuckDB in Arrow batches."""
        assert spec.scope_column is not None
        fqn = f"iceberg.{self.database}.{table_name}"
        target = self.bronze_writer.load_table(self.database, table_name)

        total_incoming = int(con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])
        existing_scopes_arrow = self.bronze_writer.scan_keys(
            self.database, table_name, (spec.scope_column,)
        )
        existing_count = int(existing_scopes_arrow.num_rows)

        if total_incoming == 0:
            if existing_count > 0:
                raise CompletenessGuardError(
                    f"{fqn}: refusing empty immutable-partition publish over {existing_count} existing Iceberg row(s)"
                )
            return WriteResult(
                table_fqn=fqn,
                mode="append",
                rows_input=0,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=0,
                skipped_idempotent=True,
                snapshot_id=self.bronze_writer._current_snapshot_id(target),
                batch_id=run_id,
            )

        incoming_counts: dict[str, int] = {
            str(r[0]): int(r[1])
            for r in con.execute(
                f"SELECT {spec.scope_column}, COUNT(*) FROM {table_name} "
                f"WHERE {spec.scope_column} IS NOT NULL GROUP BY 1 ORDER BY 1"
            ).fetchall()
        }
        existing_counts: dict[str, int] = {}
        if existing_count > 0:
            import pyarrow.compute as pc

            vc = pc.value_counts(existing_scopes_arrow[spec.scope_column])
            vals_col = vc.field("values").to_pylist()
            cnts_col = vc.field("counts").to_pylist()
            for v, c in zip(vals_col, cnts_col):
                if v is not None:
                    existing_counts[str(v)] = int(c)

        mismatched = [
            f"{val} (iceberg={existing_counts[val]}, duckdb={inc_cnt})"
            for val, inc_cnt in incoming_counts.items()
            if val in existing_counts and existing_counts[val] != inc_cnt
        ]
        if mismatched:
            raise CompletenessGuardError(
                f"{fqn}: partial or mismatched immutable partition(s) detected: "
                + ", ".join(mismatched)
            )

        new_vals = [val for val in incoming_counts if val not in existing_counts]
        if not new_vals:
            return WriteResult(
                table_fqn=fqn,
                mode="append",
                rows_input=total_incoming,
                rows_deduped=total_incoming,
                rows_written=0,
                existing_scope_rows=existing_count,
                skipped_idempotent=True,
                snapshot_id=self.bronze_writer._current_snapshot_id(target),
                batch_id=run_id,
            )

        col_list = ", ".join(target_pa_schema.names)
        rows_written = 0
        last_snapshot_id = self.bronze_writer._current_snapshot_id(target)

        for part_val in new_vals:
            reader = con.execute(
                f"SELECT {col_list} FROM {table_name} WHERE {spec.scope_column} = ?",
                [part_val],
            ).to_arrow_reader(batch_size=batch_rows)
            for batch in reader:
                if batch.num_rows == 0:
                    continue
                chunk_arrow = align_arrow_table_to_schema(
                    pa.Table.from_batches([batch]), target_pa_schema
                )
                res = self.bronze_writer.commit_arrow_append(
                    chunk_arrow,
                    WriteSpec(
                        database=self.database,
                        table=table_name,
                        mode="append",
                        natural_key=(),
                        scope_filter={},
                        source=self.source,
                        batch_id=run_id,
                    ),
                )
                rows_written += res.rows_written
                last_snapshot_id = res.snapshot_id

        return WriteResult(
            table_fqn=fqn,
            mode="append",
            rows_input=total_incoming,
            rows_deduped=total_incoming,
            rows_written=rows_written,
            existing_scope_rows=existing_count,
            skipped_idempotent=(rows_written == 0),
            snapshot_id=last_snapshot_id,
            batch_id=run_id,
        )

    def _publish_upsert_scope(
        self,
        table_name: str,
        incoming_arrow: pa.Table,
        spec: IdentityTableWriteSpec,
        run_id: str,
    ) -> WriteResult:
        assert spec.scope_column is not None
        fqn = f"iceberg.{self.database}.{table_name}"
        if incoming_arrow.num_rows == 0:
            existing_count = _existing_row_count(
                self.bronze_writer, self.database, table_name, spec.primary_key[0]
            )
            if existing_count > 0:
                raise CompletenessGuardError(
                    f"{fqn}: refusing empty upsert_scope publish over {existing_count} existing Iceberg row(s)"
                )
            target = self.bronze_writer.load_table(self.database, table_name)
            return WriteResult(
                table_fqn=fqn,
                mode="upsert_scope",
                rows_input=0,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=0,
                skipped_idempotent=True,
                snapshot_id=self.bronze_writer._current_snapshot_id(target),
                batch_id=run_id,
            )

        rows = incoming_arrow.to_pylist()
        by_scope: dict[Any, list[dict[str, Any]]] = {}
        for row in rows:
            sv = row[spec.scope_column]
            by_scope.setdefault(sv, []).append(row)

        scopes = [
            ({spec.scope_column: sv}, by_scope[sv])
            for sv in sorted(by_scope, key=lambda v: str(v))
        ]
        return self.bronze_writer.commit_upsert_scopes(
            scopes,
            database=self.database,
            table=table_name,
            natural_key=spec.primary_key,
            source=self.source,
            batch_id=run_id,
            compare_ignore_columns=spec.compare_ignore_columns,
        )

    def _publish_keyed_state(
        self,
        table_name: str,
        incoming_arrow: pa.Table,
        spec: IdentityTableWriteSpec,
        run_id: str,
    ) -> WriteResult:
        fqn = f"iceberg.{self.database}.{table_name}"
        target = self.bronze_writer.load_table(self.database, table_name)
        target_pa_schema = schema_to_pyarrow(target.schema())

        existing_raw = self.bronze_writer.scan_table(self.database, table_name)
        existing_arrow = _safe_align_for_readback(existing_raw, target_pa_schema)
        existing_count = existing_arrow.num_rows

        if incoming_arrow.num_rows == 0:
            if existing_count > 0:
                raise CompletenessGuardError(
                    f"{fqn}: incoming keyed state is empty while Iceberg has {existing_count} existing row(s)"
                )
            return WriteResult(
                table_fqn=fqn,
                mode="keyed_state",
                rows_input=0,
                rows_deduped=0,
                rows_written=0,
                existing_scope_rows=0,
                skipped_idempotent=True,
                snapshot_id=self.bronze_writer._current_snapshot_id(target),
                batch_id=run_id,
            )

        if existing_count == 0:
            return self.bronze_writer.commit_arrow_append(
                incoming_arrow,
                WriteSpec(
                    database=self.database,
                    table=table_name,
                    mode="append",
                    natural_key=(),
                    scope_filter={},
                    source=self.source,
                    batch_id=run_id,
                ),
            )

        existing_map = _canonical_row_map(
            existing_arrow, spec.primary_key, spec.compare_ignore_columns
        )
        incoming_map = _canonical_row_map(
            incoming_arrow, spec.primary_key, spec.compare_ignore_columns
        )

        # Completeness guard: keyed state tables must never lose existing PKs on publish.
        missing_pks = set(existing_map.keys()) - set(incoming_map.keys())
        if missing_pks:
            raise CompletenessGuardError(
                f"{fqn}: incoming keyed state missing {len(missing_pks)} existing primary key(s)"
            )

        changed_pks = {
            pk for pk, payload in incoming_map.items() if pk in existing_map and existing_map[pk] != payload
        }
        new_pks = set(incoming_map.keys()) - set(existing_map.keys())

        if not changed_pks and not new_pks:
            return WriteResult(
                table_fqn=fqn,
                mode="keyed_state",
                rows_input=incoming_arrow.num_rows,
                rows_deduped=incoming_arrow.num_rows,
                rows_written=0,
                existing_scope_rows=existing_count,
                skipped_idempotent=True,
                snapshot_id=self.bronze_writer._current_snapshot_id(target),
                batch_id=run_id,
            )

        if not changed_pks and new_pks:
            inc_pks = [
                tuple(_row_comparable_payload(v) for v in pk)
                for pk in _arrow_pk_tuples(incoming_arrow, spec.primary_key)
            ]
            new_indices = [idx for idx, pk in enumerate(inc_pks) if pk in new_pks]
            delta_arrow = incoming_arrow.take(pa.array(new_indices, type=pa.int64()))
            return self.bronze_writer.commit_arrow_append(
                delta_arrow,
                WriteSpec(
                    database=self.database,
                    table=table_name,
                    mode="append",
                    natural_key=(),
                    scope_filter={},
                    source=self.source,
                    batch_id=run_id,
                ),
            )

        def _overwrite_once() -> WriteResult:
            tbl = self.bronze_writer.load_table(self.database, table_name)
            props = {
                "dpf.source": self.source,
                "dpf.operation": "keyed-state-overwrite",
                "dpf.batch_id": run_id,
            }
            tbl.overwrite(incoming_arrow, snapshot_properties=props)
            refreshed = self.bronze_writer.load_table(self.database, table_name)
            return WriteResult(
                table_fqn=fqn,
                mode="keyed_state",
                rows_input=incoming_arrow.num_rows,
                rows_deduped=incoming_arrow.num_rows,
                rows_written=len(changed_pks) + len(new_pks),
                existing_scope_rows=existing_count,
                skipped_idempotent=False,
                snapshot_id=self.bronze_writer._current_snapshot_id(refreshed),
                batch_id=run_id,
            )

        return self.bronze_writer._run_with_commit_retries(fqn, _overwrite_once)

    def read_latest_input_manifest(self) -> dict[str, TableSliceEntry]:
        """Return latest committed input_silver entries from iceberg.identity.identity_manifest."""
        if not _table_exists_in_catalog(self.bronze_writer, self.database, "identity_manifest"):
            return {}
        arrow_tbl = self.bronze_writer.scan_table(self.database, "identity_manifest")
        if arrow_tbl.num_rows == 0:
            return {}
        rows = [r for r in arrow_tbl.to_pylist() if r.get("table_role") == "input_silver"]
        if not rows:
            return {}
        rows.sort(key=lambda r: (str(r.get("created_at") or ""), str(r.get("manifest_id") or "")))
        latest_ver = rows[-1]["identity_version"]
        out: dict[str, TableSliceEntry] = {}
        for r in rows:
            if r["identity_version"] != latest_ver:
                continue
            tname = str(r["table_name"])
            out[tname] = TableSliceEntry(
                table_name=tname,
                snapshot_id=str(r["snapshot_id"]) if r.get("snapshot_id") is not None else None,
                row_count=int(r["row_count"]),
                key_hash=str(r["key_hash"]),
                parquet_path=str(r["parquet_path"]) if r.get("parquet_path") is not None else None,
            )
        return out

    def read_latest_input_algorithm_version(self) -> str | None:
        """Return algorithm_version of the latest input_silver manifest row, or None."""
        if not _table_exists_in_catalog(self.bronze_writer, self.database, "identity_manifest"):
            return None
        tbl = self.bronze_writer.load_table(self.database, "identity_manifest")
        arrow_tbl = tbl.scan(
            selected_fields=("table_role", "algorithm_version", "created_at", "manifest_id")
        ).to_arrow()
        if arrow_tbl.num_rows == 0:
            return None
        rows = [r for r in arrow_tbl.to_pylist() if r.get("table_role") == "input_silver"]
        if not rows:
            return None
        rows.sort(key=lambda r: (str(r.get("created_at") or ""), str(r.get("manifest_id") or "")))
        val = rows[-1].get("algorithm_version")
        return str(val) if val is not None else None

    @staticmethod
    def _input_manifest_equal(
        prev: Mapping[str, TableSliceEntry],
        curr: InputSliceManifest | None,
    ) -> bool:
        if curr is None:
            return True
        if set(prev.keys()) != set(curr.tables.keys()):
            return False
        for name, c in curr.tables.items():
            p = prev[name]
            if (p.snapshot_id, p.row_count, p.key_hash) != (c.snapshot_id, c.row_count, c.key_hash):
                return False
        return True

    def publish_store(
        self,
        store: IdentityStore,
        *,
        run_id: str,
        identity_version: str,
        input_manifest: InputSliceManifest | None = None,
        policy_version: str = "2026-12-26.1",
        algorithm_version: str = "identity-p4b-0.2.0",
    ) -> PublishSummary:
        """Publish all 13 data tables and commit a unified identity_manifest snapshot last.

        On an identical replay (0 data changes AND unchanged input_manifest), produces
        0 new Iceberg snapshots across all 14 tables (including identity_manifest).
        """
        self.ensure_all_tables()
        table_results: dict[str, WriteResult] = {}
        output_manifest_entries: list[dict[str, Any]] = []
        now = _utcnow_naive()

        for table_name in DATA_TABLES_ORDER:
            spec = IDENTITY_TABLE_WRITE_SPECS[table_name]
            target_pa_schema = schema_to_pyarrow(self._schemas[table_name])
            row_count, key_hash = _compute_table_key_hash_duckdb(
                store.con, table_name, spec.primary_key
            )

            if spec.kind == "immutable_partition":
                res = self._publish_immutable_partition_streamed(
                    store.con, table_name, target_pa_schema, spec, run_id
                )
            else:
                incoming_arrow = _read_duckdb_table_arrow(store.con, table_name, target_pa_schema)
                if spec.kind == "append_only":
                    res = self._publish_append_only(table_name, incoming_arrow, spec, run_id)
                elif spec.kind == "upsert_scope":
                    res = self._publish_upsert_scope(table_name, incoming_arrow, spec, run_id)
                else:
                    res = self._publish_keyed_state(table_name, incoming_arrow, spec, run_id)

            table_results[table_name] = res
            output_manifest_entries.append(
                {
                    "manifest_id": f"man_{str(ULID()).lower()}",
                    "identity_version": identity_version,
                    "run_id": run_id,
                    "table_name": table_name,
                    "table_role": "output_identity",
                    "snapshot_id": str(res.snapshot_id) if res.snapshot_id is not None else None,
                    "row_count": row_count,
                    "key_hash": key_hash,
                    "parquet_path": None,
                    "policy_version": policy_version,
                    "algorithm_version": algorithm_version,
                    "created_at": now,
                }
            )

        data_changed = any(not r.skipped_idempotent for r in table_results.values())
        prev_input = self.read_latest_input_manifest()
        prev_algo = self.read_latest_input_algorithm_version()
        input_changed = input_manifest is not None and (
            not self._input_manifest_equal(prev_input, input_manifest)
            or (prev_algo is not None and prev_algo != algorithm_version)
        )

        snapshots_created = sum(1 for r in table_results.values() if r.committed)
        total_rows_written = sum(r.rows_written for r in table_results.values())

        manifest_result: WriteResult | None = None
        manifest_published = False

        if data_changed or input_changed:
            manifest_rows: list[dict[str, Any]] = []
            if input_manifest is not None:
                for tname, entry in sorted(input_manifest.tables.items()):
                    manifest_rows.append(
                        {
                            "manifest_id": f"man_{str(ULID()).lower()}",
                            "identity_version": identity_version,
                            "run_id": run_id,
                            "table_name": tname,
                            "table_role": "input_silver",
                            "snapshot_id": entry.snapshot_id,
                            "row_count": int(entry.row_count),
                            "key_hash": entry.key_hash,
                            "parquet_path": entry.parquet_path,
                            "policy_version": policy_version,
                            "algorithm_version": algorithm_version,
                            "created_at": now,
                        }
                    )
            manifest_rows.extend(output_manifest_entries)

            manifest_schema = schema_to_pyarrow(self._schemas["identity_manifest"])
            manifest_arrow = align_arrow_table_to_schema(
                pa.Table.from_pylist(manifest_rows, schema=_cast_schema_nullable(manifest_schema)),
                manifest_schema,
            )
            # Commit to Iceberg FIRST so DuckDB identity_manifest stays clean on catalog failure.
            manifest_result = self.bronze_writer.commit_arrow_append(
                manifest_arrow,
                WriteSpec(
                    database=self.database,
                    table="identity_manifest",
                    mode="append",
                    natural_key=(),
                    scope_filter={},
                    source=self.source,
                    batch_id=run_id,
                ),
            )
            cols = list(manifest_schema.names)
            placeholders = ", ".join("?" for _ in cols)
            store.con.executemany(
                f"INSERT INTO identity_manifest ({', '.join(cols)}) VALUES ({placeholders})",
                [[row[c] for c in cols] for row in manifest_rows],
            )
            if manifest_result.committed:
                snapshots_created += 1
                total_rows_written += manifest_result.rows_written
                manifest_published = True

        return PublishSummary(
            identity_version=identity_version,
            run_id=run_id,
            database=self.database,
            table_results=table_results,
            manifest_result=manifest_result,
            manifest_published=manifest_published,
            snapshots_created=snapshots_created,
            total_rows_written=total_rows_written,
        )

    def hydrate_store(
        self,
        store: IdentityStore,
        *,
        tables: Sequence[str] = IDENTITY_TABLES,
    ) -> dict[str, int]:
        """Load Iceberg identity tables into a DuckDB IdentityStore via PyIceberg -> Arrow -> DuckDB."""
        counts: dict[str, int] = {}
        for table_name in tables:
            if not _table_exists_in_catalog(self.bronze_writer, self.database, table_name):
                counts[table_name] = 0
                continue
            target_pa_schema = schema_to_pyarrow(self._schemas[table_name])
            arrow_tbl = self.bronze_writer.scan_table(self.database, table_name)
            aligned = _safe_align_for_readback(arrow_tbl, target_pa_schema)
            store.con.execute("BEGIN TRANSACTION")
            try:
                store.con.execute(f"DELETE FROM {table_name}")
                if aligned.num_rows > 0:
                    reg = f"_dpf_hydrate_{table_name}"
                    store.con.register(reg, aligned)
                    try:
                        cols = ", ".join(target_pa_schema.names)
                        store.con.execute(
                            f"INSERT INTO {table_name} ({cols}) SELECT {cols} FROM {reg}"
                        )
                    finally:
                        store.con.unregister(reg)
                store.con.execute("COMMIT")
            except Exception:
                store.con.execute("ROLLBACK")
                raise
            counts[table_name] = int(aligned.num_rows)
        return counts
