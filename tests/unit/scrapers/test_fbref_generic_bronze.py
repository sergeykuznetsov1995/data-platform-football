"""Offline behavioral tests for zero-Trino FBrefGenericBronzeWriter (#2731)."""

from __future__ import annotations

from dataclasses import replace
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from scrapers.base.pyiceberg_writer import (
    WriteResult,
    WriteSpec,
    _canonical_arrow_rows,
    _normalize_scalar,
    deduplicate_rows,
    rows_to_aligned_arrow,
)
from scrapers.fbref.bronze import (
    FBrefGenericBronzeWriter,
    GENERIC_TABLE_SCHEMAS,
    GenericBronzeBatchUnsupported,
    GenericPagePersistItem,
    GenericPersistenceError,
    PAGE_MANIFEST_TABLE,
    TABLE_CELLS_TABLE,
    TABLE_INVENTORY_TABLE,
    _batch_token,
    _token,
    arrow_type_to_trino_name,
    columns_map_to_arrow_schema,
)
from scrapers.fbref.page_document import parse_page_document


class InMemoryPyIcebergWriter:
    """Pure-PyArrow PyIcebergBronzeWriter test double (no pyiceberg required)."""

    def __init__(self) -> None:
        self.schemas: dict[tuple[str, str], pa.Schema] = {}
        self.partitions: dict[tuple[str, str], tuple[str, ...]] = {}
        self.tables: dict[tuple[str, str], pa.Table] = {}
        self.commits: list[tuple[WriteSpec, pa.Table, WriteResult]] = []
        self.ensure_calls: list[tuple[str, str, tuple[str, ...]]] = []
        self.evolve_calls: list[tuple[str, str, str, str]] = []
        self.scan_calls: list[tuple[str, str]] = []
        self.fail_ensure_table: str | None = None
        self.fail_ensure_count: int = 0
        self._snapshot_seq: int = 1000

    def probe_table_schema(self, database: str, table: str) -> pa.Schema | None:
        return self.schemas.get((database, table))

    def ensure_and_evolve_table(
        self,
        database: str,
        table: str,
        desired_schema: pa.Schema,
        *,
        partition_columns: tuple[str, ...] = (),
        known_existing: bool = False,
    ) -> pa.Schema:
        del known_existing
        key = (database, table)
        if self.fail_ensure_count > 0 and (
            self.fail_ensure_table is None or self.fail_ensure_table == table
        ):
            self.fail_ensure_count -= 1
            raise RuntimeError(f"injected CREATE failure for {table}")

        if key not in self.schemas:
            self.ensure_calls.append((database, table, tuple(partition_columns)))
            self.schemas[key] = desired_schema
            self.partitions[key] = tuple(partition_columns)
            self.tables[key] = pa.Table.from_pylist([], schema=desired_schema)
            return desired_schema

        current = self.schemas[key]
        existing_lower = {f.name.casefold() for f in current}
        missing = [
            f for f in desired_schema if f.name.casefold() not in existing_lower
        ]
        if not missing:
            return current

        new_fields = [*current, *missing]
        new_schema = pa.schema(new_fields)
        cur_tbl = self.tables[key]
        arrays = [cur_tbl[f.name] for f in current] + [
            pa.nulls(cur_tbl.num_rows, type=f.type) for f in missing
        ]
        for f in missing:
            self.evolve_calls.append(
                (database, table, f.name, arrow_type_to_trino_name(f.type))
            )
        self.schemas[key] = new_schema
        self.tables[key] = pa.Table.from_arrays(arrays, schema=new_schema)
        return new_schema

    def _filter_mask(
        self, tbl: pa.Table, row_filter: dict | None
    ) -> list[int]:
        if not row_filter or tbl.num_rows == 0:
            return list(range(tbl.num_rows))
        expected = {k: _normalize_scalar(v) for k, v in row_filter.items()}
        cols = {k: tbl[k].to_pylist() for k in expected}
        matched = []
        for idx in range(tbl.num_rows):
            if all(
                _normalize_scalar(cols[k][idx]) == exp_v
                for k, exp_v in expected.items()
            ):
                matched.append(idx)
        return matched

    def scan_table(
        self,
        database: str,
        table: str,
        *,
        row_filter: dict | None = None,
        selected_fields: tuple[str, ...] = ("*",),
    ) -> pa.Table:
        self.scan_calls.append((database, table))
        tbl = self.tables[(database, table)]
        indices = self._filter_mask(tbl, row_filter)
        sliced = (
            tbl.take(pa.array(indices, type=pa.int64()))
            if len(indices) != tbl.num_rows
            else tbl
        )
        if selected_fields != ("*",):
            return sliced.select(list(selected_fields))
        return sliced

    def scan_keys(
        self,
        database: str,
        table: str,
        columns: tuple[str, ...] | list[str],
        scope_filter: dict | None = None,
    ) -> pa.Table:
        return self.scan_table(
            database,
            table,
            row_filter=scope_filter,
            selected_fields=tuple(columns),
        )

    def scan_keys_in(
        self,
        database: str,
        table: str,
        columns: tuple[str, ...] | list[str],
        *,
        in_filters: dict[str, list],
    ) -> pa.Table:
        self.scan_calls.append((database, table))
        tbl = self.tables[(database, table)]
        if tbl.num_rows == 0:
            return tbl.select(list(columns))
        allowed = {
            col: {_normalize_scalar(v) for v in vals}
            for col, vals in in_filters.items()
        }
        col_data = {col: tbl[col].to_pylist() for col in allowed}
        indices = [
            idx
            for idx in range(tbl.num_rows)
            if all(
                _normalize_scalar(col_data[col][idx]) in allowed_set
                for col, allowed_set in allowed.items()
            )
        ]
        sliced = (
            tbl.take(pa.array(indices, type=pa.int64()))
            if indices
            else pa.Table.from_pylist([], schema=tbl.schema)
        )
        return sliced.select(list(columns))

    def commit_batch(self, rows: list[dict], spec: WriteSpec) -> WriteResult:
        key = (spec.database, spec.table)
        schema = self.schemas[key]
        cur_tbl = self.tables[key]
        deduped = deduplicate_rows(
            rows,
            spec.natural_key,
            policy=spec.dedup_policy,
            ignore_columns=spec.compare_ignore_columns,
        )
        incoming = rows_to_aligned_arrow(deduped, schema)
        batch_id = spec.batch_id or "inmem-batch"
        fqn = f"iceberg.{spec.database}.{spec.table}"

        if spec.mode == "append":
            if incoming.num_rows == 0:
                res = WriteResult(
                    fqn, spec.mode, len(rows), 0, 0, 0, True, self._snapshot_seq, batch_id
                )
                self.commits.append((spec, incoming, res))
                return res
            self.tables[key] = (
                pa.concat_tables([cur_tbl, incoming])
                if cur_tbl.num_rows > 0
                else incoming
            )
            self._snapshot_seq += 1
            res = WriteResult(
                fqn,
                spec.mode,
                len(rows),
                len(deduped),
                incoming.num_rows,
                0,
                False,
                self._snapshot_seq,
                batch_id,
            )
            self.commits.append((spec, incoming, res))
            return res

        scope_indices = set(self._filter_mask(cur_tbl, dict(spec.scope_filter)))
        kept_indices = [i for i in range(cur_tbl.num_rows) if i not in scope_indices]
        scope_existing = (
            cur_tbl.take(pa.array(sorted(scope_indices), type=pa.int64()))
            if scope_indices
            else pa.Table.from_pylist([], schema=schema)
        )
        outside = (
            cur_tbl.take(pa.array(kept_indices, type=pa.int64()))
            if kept_indices
            else pa.Table.from_pylist([], schema=schema)
        )

        if spec.mode == "replace_scope":
            if (
                scope_existing.num_rows == incoming.num_rows
                and _canonical_arrow_rows(
                    scope_existing, ignore_columns=spec.compare_ignore_columns
                )
                == _canonical_arrow_rows(
                    incoming, ignore_columns=spec.compare_ignore_columns
                )
            ):
                res = WriteResult(
                    fqn,
                    spec.mode,
                    len(rows),
                    len(deduped),
                    0,
                    scope_existing.num_rows,
                    True,
                    self._snapshot_seq,
                    batch_id,
                )
                self.commits.append((spec, incoming, res))
                return res
            parts = [t for t in (outside, incoming) if t.num_rows > 0]
            self.tables[key] = (
                pa.concat_tables(parts)
                if parts
                else pa.Table.from_pylist([], schema=schema)
            )
            self._snapshot_seq += 1
            res = WriteResult(
                fqn,
                spec.mode,
                len(rows),
                len(deduped),
                incoming.num_rows,
                scope_existing.num_rows,
                False,
                self._snapshot_seq,
                batch_id,
            )
            self.commits.append((spec, incoming, res))
            return res

        # upsert_scope
        incoming_keys = {
            tuple(
                _normalize_scalar(incoming[col][i].as_py())
                for col in spec.natural_key
            )
            for i in range(incoming.num_rows)
        }
        keep_scope_idx = []
        replace_scope_idx = []
        for i in range(scope_existing.num_rows):
            rk = tuple(
                _normalize_scalar(scope_existing[col][i].as_py())
                for col in spec.natural_key
            )
            if rk in incoming_keys:
                replace_scope_idx.append(i)
            else:
                keep_scope_idx.append(i)
        if len(replace_scope_idx) == incoming.num_rows:
            replaced_sub = (
                scope_existing.take(pa.array(replace_scope_idx, type=pa.int64()))
                if replace_scope_idx
                else pa.Table.from_pylist([], schema=schema)
            )
            if _canonical_arrow_rows(
                replaced_sub, ignore_columns=spec.compare_ignore_columns
            ) == _canonical_arrow_rows(
                incoming, ignore_columns=spec.compare_ignore_columns
            ):
                res = WriteResult(
                    fqn,
                    spec.mode,
                    len(rows),
                    len(deduped),
                    0,
                    scope_existing.num_rows,
                    True,
                    self._snapshot_seq,
                    batch_id,
                )
                self.commits.append((spec, incoming, res))
                return res
        kept_scope = (
            scope_existing.take(pa.array(keep_scope_idx, type=pa.int64()))
            if keep_scope_idx
            else pa.Table.from_pylist([], schema=schema)
        )
        parts = [t for t in (outside, kept_scope, incoming) if t.num_rows > 0]
        self.tables[key] = (
            pa.concat_tables(parts)
            if parts
            else pa.Table.from_pylist([], schema=schema)
        )
        self._snapshot_seq += 1
        res = WriteResult(
            fqn,
            spec.mode,
            len(rows),
            len(deduped),
            incoming.num_rows,
            scope_existing.num_rows,
            False,
            self._snapshot_seq,
            batch_id,
        )
        self.commits.append((spec, incoming, res))
        return res


def _page(target_id: str = "fbref:season:9:2025"):
    return parse_page_document(
        """
        <table id="stats_standard"><tr><th data-stat="player">Player</th></tr>
        <tr><td data-stat="player"><a href="/en/players/1234abcd/P">P</a></td></tr>
        </table>
        """,
        target_id=target_id,
        page_kind="season",
    )


def _page_item(identity: str, *, page=None) -> GenericPagePersistItem:
    return GenericPagePersistItem(
        page=page or _page(f"fbref:season:9:{identity}"),
        canonical_url=f"https://fbref.com/en/comps/9/{identity}/source",
        run_id=f"run-{identity}",
        staging_identity=identity,
    )


def test_persist_pages_commits_each_generic_table_once_in_commit_order_without_staging():
    pywriter = InMemoryPyIcebergWriter()

    counts = FBrefGenericBronzeWriter(pywriter).persist_pages(
        [_page_item("a"), _page_item("b")]
    )

    assert counts == [
        {"cells": 1, "tables": 1, "manifest": 1},
        {"cells": 1, "tables": 1, "manifest": 1},
    ]
    assert [spec.table for spec, _tbl, _res in pywriter.commits] == [
        TABLE_CELLS_TABLE,
        TABLE_INVENTORY_TABLE,
        PAGE_MANIFEST_TABLE,
    ]
    assert all(
        "stg_" not in table_name
        for _db, table_name in pywriter.tables
    )
    assert all(
        spec.batch_id.startswith("batch_") and spec.mode == "append"
        for spec, _tbl, _res in pywriter.commits
    )


def test_persist_pages_returns_aligned_zero_counts_for_empty_valid_page():
    pywriter = InMemoryPyIcebergWriter()
    empty = parse_page_document(
        "<html><body></body></html>",
        target_id="fbref:season:9:empty",
        page_kind="season",
    )

    counts = FBrefGenericBronzeWriter(pywriter).persist_pages(
        [_page_item("normal"), _page_item("empty", page=empty)]
    )

    assert counts == [
        {"cells": 1, "tables": 1, "manifest": 1},
        {"cells": 0, "tables": 0, "manifest": 1},
    ]
    assert pywriter.tables[("bronze", PAGE_MANIFEST_TABLE)].num_rows == 2
    assert pywriter.tables[("bronze", TABLE_CELLS_TABLE)].num_rows == 1


def test_persist_pages_rejects_duplicate_natural_keys_before_first_ddl():
    pywriter = InMemoryPyIcebergWriter()
    item = _page_item("duplicate")

    with pytest.raises(GenericBronzeBatchUnsupported, match="duplicate"):
        FBrefGenericBronzeWriter(pywriter).persist_pages([item, item])

    assert pywriter.ensure_calls == []
    assert pywriter.commits == []


def test_persist_pages_rejects_parser_errors_for_sequential_fallback():
    pywriter = InMemoryPyIcebergWriter()
    error_page = replace(_page("fbref:season:9:error"), errors=("bad table",))

    with pytest.raises(GenericBronzeBatchUnsupported, match="parser errors"):
        FBrefGenericBronzeWriter(pywriter).persist_pages(
            [_page_item("valid"), _page_item("error", page=error_page)]
        )

    assert pywriter.ensure_calls == []
    assert pywriter.commits == []


def test_batch_stage_token_uses_complete_sorted_delimiter_safe_identity_set():
    assert _batch_token(["b", "a"]) == _batch_token(["a", "b"])
    assert _batch_token(["a", "b"]).startswith("batch_")
    assert len(_batch_token(["a", "b"])) == len("batch_") + 16
    assert _batch_token(["a", "b\x1fc"]) != _batch_token(["a\x1fb", "c"])


def test_persist_page_delegates_valid_pages_to_single_item_batch(monkeypatch):
    writer = FBrefGenericBronzeWriter(InMemoryPyIcebergWriter())
    captured = []

    def persist_pages(items):
        captured.extend(items)
        return [{"cells": 1, "tables": 1, "manifest": 1}]

    monkeypatch.setattr(writer, "persist_pages", persist_pages)

    counts = writer.persist_page(
        _page(),
        canonical_url="https://fbref.com/test",
        run_id="run",
        staging_identity="identity",
    )

    assert counts == {"cells": 1, "tables": 1, "manifest": 1}
    assert len(captured) == 1
    assert captured[0].staging_identity == "identity"


def test_single_page_keeps_exact_logical_refresh_batch_owner():
    pywriter = InMemoryPyIcebergWriter()
    logical_refresh_id = "cb02b6ce-aab7-4c9a-85d0-1292a49e03a2"

    FBrefGenericBronzeWriter(pywriter).persist_page(
        _page(),
        canonical_url="https://fbref.com/test",
        run_id="run",
        staging_identity=logical_refresh_id,
    )

    assert all(
        spec.batch_id.startswith("lr_cb02b6ceaab74c9a85d01292a49e03a2_")
        for spec, _tbl, _res in pywriter.commits
    )


def test_persist_pages_materializes_every_frame_before_table_preflight(
    monkeypatch,
):
    pywriter = InMemoryPyIcebergWriter()
    writer = FBrefGenericBronzeWriter(pywriter)
    original_decorate = writer._decorate
    calls = 0

    def fail_late_decorate(records, run_id, persisted_at):
        nonlocal calls
        calls += 1
        if calls == 3:
            raise TypeError("injected late concat failure")
        return original_decorate(records, run_id, persisted_at)

    monkeypatch.setattr(writer, "_decorate", fail_late_decorate)

    with pytest.raises(TypeError, match="late concat failure"):
        writer.persist_pages([_page_item("materialize-first")])

    assert pywriter.ensure_calls == []
    assert pywriter.commits == []


def test_generic_writer_upserts_idempotently_and_commits_page_manifest_last():
    pywriter = InMemoryPyIcebergWriter()
    writer = FBrefGenericBronzeWriter(pywriter)

    counts = writer.persist_page(
        _page(),
        canonical_url="https://fbref.com/en/comps/9/2025/source",
        run_id="scheduled__2026-07-11",
        staging_identity="dag_task_0_1",
    )

    assert counts == {"cells": 1, "tables": 1, "manifest": 1}
    assert len(pywriter.ensure_calls) == 3
    assert pywriter.commits[-1][0].table == PAGE_MANIFEST_TABLE

    writer.persist_page(
        _page(),
        canonical_url="https://fbref.com/en/comps/9/2025/source",
        run_id="scheduled__2026-07-11-retry",
        staging_identity="dag_task_0_2",
    )
    assert len(pywriter.ensure_calls) == 3
    retry_commits = pywriter.commits[3:]
    assert [spec.mode for spec, _t, _r in retry_commits] == [
        "upsert_scope",
        "upsert_scope",
        "upsert_scope",
    ]
    assert all(res.skipped_idempotent is True for _s, _t, res in retry_commits)
    assert pywriter.tables[("bronze", PAGE_MANIFEST_TABLE)].num_rows == 1


def test_generic_writer_retries_table_preflight_after_partial_failure():
    pywriter = InMemoryPyIcebergWriter()
    pywriter.fail_ensure_count = 1
    writer = FBrefGenericBronzeWriter(pywriter)

    with pytest.raises(RuntimeError, match="CREATE failure"):
        writer.persist_page(
            _page(),
            canonical_url="https://fbref.com/test",
            run_id="failed-preflight",
        )

    writer.persist_page(
        _page(),
        canonical_url="https://fbref.com/test",
        run_id="preflight-retry",
    )
    assert len(pywriter.ensure_calls) == 3


def test_parser_error_is_persisted_as_error_marker_and_fails_task():
    pywriter = InMemoryPyIcebergWriter()
    writer = FBrefGenericBronzeWriter(pywriter)
    page = replace(_page(), errors=("bad table",))

    with pytest.raises(GenericPersistenceError, match="bad table"):
        writer.persist_page(
            page,
            canonical_url="https://fbref.com/test",
            run_id="run",
        )

    manifests = pywriter.tables[("bronze", PAGE_MANIFEST_TABLE)].to_pylist()
    assert len(manifests) == 1
    assert manifests[0]["parse_status"] == "error"
    assert manifests[0]["validation_status"] == "error"


def test_stage_identity_is_deterministic_and_exposes_logical_refresh_owner():
    logical_refresh_id = "cb02b6ce-aab7-4c9a-85d0-1292a49e03a2"

    first = _token(logical_refresh_id)
    second = _token(logical_refresh_id)

    assert first == second == "lr_cb02b6ceaab74c9a85d01292a49e03a2"


def test_non_uuid_stage_identity_is_stable_and_identifier_safe():
    token = _token("scheduled__2026-07-15 / secret-looking input")

    assert token == _token("scheduled__2026-07-15 / secret-looking input")
    assert token.startswith("id_")
    assert len(token) == 35
    assert token.replace("_", "").isalnum()


@pytest.mark.parametrize("cohort_size", [2, 8, 15])
def test_a_cohort_commits_once_per_generic_table(cohort_size):
    items = [_page_item(str(index)) for index in range(cohort_size)]

    one_by_one = InMemoryPyIcebergWriter()
    writer = FBrefGenericBronzeWriter(one_by_one)
    for item in items:
        writer.persist_pages([item])

    cohorted = InMemoryPyIcebergWriter()
    FBrefGenericBronzeWriter(cohorted).persist_pages(items)

    assert len(cohorted.commits) == 3
    assert len(one_by_one.commits) == 3 * cohort_size


def test_tfoot_cells_persist_with_total_flag_after_additive_schema_evolution():
    pywriter = InMemoryPyIcebergWriter()
    legacy_cells = {
        k: v
        for k, v in GENERIC_TABLE_SCHEMAS[TABLE_CELLS_TABLE].items()
        if k != "is_total"
    }
    pywriter.ensure_and_evolve_table(
        "bronze",
        TABLE_CELLS_TABLE,
        columns_map_to_arrow_schema(legacy_cells),
        partition_columns=("page_kind",),
    )
    pywriter.ensure_calls.clear()

    page = parse_page_document(
        """
        <table id="stats_standard">
          <thead><tr><th data-stat="squad">Squad</th></tr></thead>
          <tbody><tr><td data-stat="squad">Alpha</td></tr></tbody>
          <tfoot><tr><th data-stat="squad">Squad Total</th></tr></tfoot>
        </table>
        """,
        target_id="fbref:squad:totals",
        page_kind="squad",
    )

    counts = FBrefGenericBronzeWriter(pywriter).persist_page(
        page,
        canonical_url="https://fbref.com/test",
        run_id="run",
    )

    assert counts == {"cells": 2, "tables": 1, "manifest": 1}
    rows = pywriter.tables[("bronze", TABLE_CELLS_TABLE)].to_pylist()
    assert [row["is_total"] for row in rows] == [False, True]
    assert pywriter.evolve_calls == [
        ("bronze", TABLE_CELLS_TABLE, "is_total", "BOOLEAN")
    ]


def test_persist_pages_preserves_distinct_page_kinds_and_ignores_legacy_trino_manager():
    pywriter = InMemoryPyIcebergWriter()
    legacy_trino = MagicMock(spec=[])  # lacks commit_batch, like TrinoTableManager
    default_writer = FBrefGenericBronzeWriter(legacy_trino)
    assert default_writer.manager is None

    squad = parse_page_document(
        """
        <table id="stats_standard">
          <thead><tr><th data-stat="squad">Squad</th></tr></thead>
          <tbody><tr><td data-stat="squad">Alpha</td></tr></tbody>
        </table>
        """,
        target_id="fbref:squad:1",
        page_kind="squad",
    )
    schedule = parse_page_document(
        """
        <table id="sched">
          <thead><tr><th data-stat="team">Team</th></tr></thead>
          <tbody><tr><td data-stat="team">Alpha</td></tr></tbody>
        </table>
        """,
        target_id="fbref:schedule:1",
        page_kind="schedule",
    )

    FBrefGenericBronzeWriter(pywriter).persist_pages(
        [
            GenericPagePersistItem(
                page=squad,
                canonical_url="https://fbref.com/en/squads/1",
                run_id="run-1",
                staging_identity="lr-1",
            ),
            GenericPagePersistItem(
                page=schedule,
                canonical_url="https://fbref.com/en/comps/9/schedule",
                run_id="run-1",
                staging_identity="lr-2",
            ),
        ]
    )

    manifests = pywriter.tables[("bronze", PAGE_MANIFEST_TABLE)].to_pylist()
    assert {row["page_kind"] for row in manifests} == {"squad", "schedule"}


def test_generic_merge_filters_all_four_observation_columns_and_rejects_null_scope():
    import pandas as pd

    recorded_filters: list[dict] = []

    class _TrackingWriter(InMemoryPyIcebergWriter):
        def scan_keys(self, database, table, columns, scope_filter=None):
            recorded_filters.append(dict(scope_filter or {}))
            return super().scan_keys(database, table, columns, scope_filter=scope_filter)

        def scan_keys_in(self, database, table, columns, *, in_filters):
            recorded_filters.append(dict(in_filters))
            return super().scan_keys_in(database, table, columns, in_filters=in_filters)

    pywriter = _TrackingWriter()
    writer = FBrefGenericBronzeWriter(pywriter)
    writer.persist_pages([_page_item("one"), _page_item("two")])

    assert recorded_filters
    for flt in recorded_filters:
        assert set(flt.keys()) == {
            "page_kind",
            "target_id",
            "content_hash",
            "parser_version",
        }

    # Null observation scope column must raise GenericPersistenceError, not coerce to "None".
    bad_df = pd.DataFrame(
        [
            {
                "page_kind": "season",
                "target_id": None,
                "content_hash": "abc",
                "parser_version": "v1",
                "canonical_url": "https://fbref.com/test",
            }
        ]
    )
    with pytest.raises(GenericPersistenceError, match="target_id"):
        writer._merge_dataframe(
            PAGE_MANIFEST_TABLE,
            bad_df,
            keys=("page_kind", "target_id", "content_hash", "parser_version"),
            staging_token="tok",
        )


def test_disabled_generic_writer_validates_without_writing():
    class _ForbiddenWriter:
        def __getattr__(self, name):
            raise AssertionError(f"generic writer must not touch Iceberg: {name}")

    writer = FBrefGenericBronzeWriter(pyiceberg_writer=_ForbiddenWriter(), enabled=False)
    items = [_page_item("one"), _page_item("two")]
    counts = writer.persist_pages(items)
    assert len(counts) == 2
    assert all(c["manifest"] == 1 for c in counts)
    with pytest.raises(Exception, match="duplicate"):
        writer.persist_pages([_page_item("dup"), _page_item("dup")])
