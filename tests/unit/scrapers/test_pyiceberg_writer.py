"""Real SqlCatalog tests for scrapers.base.pyiceberg_writer."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException

from scrapers.base.pyiceberg_writer import (
    CompletenessGuardError,
    NaturalKeyConflictError,
    PyIcebergBronzeWriter,
    WriteSpec,
    align_arrow_table_to_schema,
    deduplicate_rows,
    rows_to_aligned_arrow,
)


def _sql_catalog_factory(tmp_path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "test_bronze",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return factory


_TEST_SCHEMA = pa.schema(
    [
        pa.field("competition_id", pa.string(), nullable=True),
        pa.field("edition_id", pa.string(), nullable=True),
        pa.field("club_id", pa.string(), nullable=True),
        pa.field("observed_at", pa.timestamp("us"), nullable=True),
        pa.field("match_date", pa.date32(), nullable=True),
        pa.field("spectators", pa.int64(), nullable=True),
        pa.field("final_season", pa.bool_(), nullable=True),
        pa.field("_batch_id", pa.string(), nullable=True),
        pa.field("_ingested_at", pa.timestamp("us"), nullable=True),
    ]
)


def _row(
    comp: str,
    edition: str,
    club: str,
    spectators: int,
    *,
    observed_at: str = "2026-12-18T10:00:00.000000+00:00",
    batch_id: str = "b-1",
    ingested_at: str = "2026-12-18T10:00:01.000000+00:00",
):
    return {
        "competition_id": comp,
        "edition_id": edition,
        "club_id": club,
        "observed_at": observed_at,
        "match_date": "2026-12-18",
        "spectators": spectators,
        "final_season": True,
        "_batch_id": batch_id,
        "_ingested_at": ingested_at,
    }


@pytest.mark.unit
def test_deduplicate_rows_policies_and_null_rejection():
    rows = [
        _row("GB1", "2025", "11", 100),
        _row("GB1", "2025", "11", 200),
        _row("GB1", "2025", "631", 300),
    ]
    kept = deduplicate_rows(rows, ("competition_id", "edition_id", "club_id"), policy="keep_last")
    assert [(r["club_id"], r["spectators"]) for r in kept] == [("11", 200), ("631", 300)]

    with pytest.raises(NaturalKeyConflictError):
        deduplicate_rows(rows, ("competition_id", "edition_id", "club_id"), policy="fail_on_conflict")

    with pytest.raises(ValueError, match="must be present and non-null"):
        deduplicate_rows([{"competition_id": "GB1", "edition_id": None}], ("competition_id", "edition_id"))


@pytest.mark.unit
def test_rows_to_aligned_arrow_handles_types_and_all_null_columns():
    schema = pa.schema(
        [
            pa.field("ts_naive", pa.timestamp("us"), nullable=True),
            pa.field("ts_utc", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.field("dt", pa.date32(), nullable=True),
            pa.field("cnt", pa.int64(), nullable=True),
            pa.field("flag", pa.bool_(), nullable=True),
            pa.field("opt_str", pa.string(), nullable=True),
        ]
    )
    rows = [
        {
            "ts_naive": "2026-12-18T10:00:00.123456Z",
            "ts_utc": datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc),
            "dt": "2026-12-18",
            "cnt": 42,
            "flag": False,
        },
        {
            "ts_naive": None,
            "ts_utc": None,
            "dt": date(2026, 12, 19),
            "cnt": None,
            "flag": None,
        },
    ]
    tbl = rows_to_aligned_arrow(rows, schema)
    assert tbl.schema == schema
    assert tbl["ts_naive"].to_pylist() == [datetime(2026, 12, 18, 10, 0, 0, 123456), None]
    assert tbl["dt"].to_pylist() == [date(2026, 12, 18), date(2026, 12, 19)]
    assert tbl["cnt"].to_pylist() == [42, None]
    assert tbl["opt_str"].to_pylist() == [None, None]


@pytest.mark.unit
@pytest.mark.parametrize("partitioned", [False, True])
def test_replace_scope_completeness_guard_and_idempotency(tmp_path, partitioned):
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    part_cols = ("competition_id", "edition_id") if partitioned else ()
    writer.ensure_table("bronze", "attendance", _TEST_SCHEMA, partition_columns=part_cols)

    spec_gb1 = WriteSpec(
        database="bronze",
        table="attendance",
        mode="replace_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="transfermarkt",
        batch_id="batch-1",
    )
    spec_de1 = WriteSpec(
        database="bronze",
        table="attendance",
        mode="replace_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "DE1", "edition_id": "2025"},
        source="transfermarkt",
        batch_id="batch-de1",
    )

    # Initial write for two scopes
    res1 = writer.commit_batch(
        [_row("GB1", "2025", "11", 60000), _row("GB1", "2025", "631", 40000)],
        spec_gb1,
    )
    assert res1.rows_written == 2
    assert res1.skipped_idempotent is False
    writer.commit_batch([_row("DE1", "2025", "27", 75000)], spec_de1)

    table = writer.load_table("bronze", "attendance")
    snap_before = len(list(table.snapshots()))
    assert table.current_snapshot().summary["dpf.source"] == "transfermarkt"
    assert table.current_snapshot().summary["dpf.operation"] == "replace-scope"

    # Idempotent repeat with different _batch_id / _ingested_at writes 0 snapshots
    repeat_spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="replace_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="transfermarkt",
        batch_id="batch-repeat",
    )
    res_repeat = writer.commit_batch(
        [
            _row("GB1", "2025", "631", 40000, batch_id="b-2", ingested_at="2026-12-18T11:00:00Z"),
            _row("GB1", "2025", "11", 60000, batch_id="b-2", ingested_at="2026-12-18T11:00:00Z"),
        ],
        repeat_spec,
    )
    assert res_repeat.skipped_idempotent is True
    assert res_repeat.rows_written == 0
    assert len(list(writer.load_table("bronze", "attendance").snapshots())) == snap_before

    # Completeness guard rejects shrink (< 90% of 2 rows) and leaves existing data untouched
    with pytest.raises(CompletenessGuardError):
        writer.commit_batch([_row("GB1", "2025", "11", 60500)], spec_gb1)
    with pytest.raises(CompletenessGuardError):
        writer.commit_batch([], spec_gb1)

    gb1_after_guard = writer.scan_table(
        "bronze", "attendance", row_filter={"competition_id": "GB1", "edition_id": "2025"}
    )
    assert gb1_after_guard.num_rows == 2

    # Valid replacement updates GB1 while leaving DE1 untouched
    res_update = writer.commit_batch(
        [_row("GB1", "2025", "11", 60704), _row("GB1", "2025", "631", 40173)],
        spec_gb1,
    )
    assert res_update.skipped_idempotent is False
    assert res_update.rows_written == 2
    full_rows = writer.scan_table("bronze", "attendance").to_pylist()
    by_club = {r["club_id"]: r["spectators"] for r in full_rows}
    assert by_club == {"11": 60704, "631": 40173, "27": 75000}


@pytest.mark.unit
def test_append_dedups_against_existing_keys_and_retries_commit_conflict(tmp_path):
    writer = PyIcebergBronzeWriter(
        catalog_factory=_sql_catalog_factory(tmp_path),
        max_commit_retries=3,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    writer.ensure_table("bronze", "attendance", _TEST_SCHEMA)

    spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="append",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="transfermarkt",
        batch_id="append-1",
    )
    r1 = writer.commit_batch([_row("GB1", "2025", "11", 60000)], spec)
    assert r1.rows_written == 1
    assert writer.load_table("bronze", "attendance").current_snapshot().summary["dpf.operation"] == "raw-first-append"

    # Re-appending existing + 1 new writes only the 1 new row
    r2 = writer.commit_batch(
        [_row("GB1", "2025", "11", 60000), _row("GB1", "2025", "631", 40000)],
        spec,
    )
    assert r2.rows_written == 1
    assert r2.skipped_idempotent is False
    assert writer.scan_table("bronze", "attendance").num_rows == 2

    # Re-appending identical rows is an idempotent no-op
    r3 = writer.commit_batch(
        [_row("GB1", "2025", "11", 60000), _row("GB1", "2025", "631", 40000)],
        spec,
    )
    assert r3.skipped_idempotent is True
    assert r3.rows_written == 0

    # CommitFailedException triggers retry, non-conflict propagates immediately
    attempts = {"n": 0}
    orig_append = writer._commit_append

    def flaky_append(*args, **kwargs):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise CommitFailedException("optimistic lock race")
        return orig_append(*args, **kwargs)

    writer._commit_append = flaky_append
    r4 = writer.commit_batch([_row("GB1", "2025", "985", 74000)], spec)
    assert attempts["n"] == 2
    assert r4.rows_written == 1


@pytest.mark.unit
def test_replace_scope_allows_empty_clear_validates_scope_and_handles_binary(tmp_path):
    schema = pa.schema(
        [
            pa.field("competition_id", pa.string(), nullable=True),
            pa.field("edition_id", pa.string(), nullable=True),
            pa.field("club_id", pa.string(), nullable=True),
            pa.field("payload", pa.binary(), nullable=True),
            pa.field("_batch_id", pa.string(), nullable=True),
        ]
    )
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    writer.ensure_table("bronze", "bin_table", schema)

    spec = WriteSpec(
        database="bronze",
        table="bin_table",
        mode="replace_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2026"},
        source="transfermarkt",
        allow_empty_replace=True,
    )
    row = {
        "competition_id": "GB1",
        "edition_id": "2026",
        "club_id": "11",
        "payload": b"\x00\x01\xff",
        "_batch_id": "b1",
    }
    res1 = writer.commit_batch([row], spec)
    assert res1.rows_written == 1

    # Idempotent repeat with binary column does not crash json.dumps
    res_repeat = writer.commit_batch([row], spec)
    assert res_repeat.skipped_idempotent is True

    # Mis-scoped row is rejected before any Iceberg mutation
    bad_row = {**row, "competition_id": "FR1"}
    with pytest.raises(ValueError, match="does not match scope_filter"):
        writer.commit_batch([bad_row], spec)
    assert writer.scan_table("bronze", "bin_table").num_rows == 1

    # allow_empty_replace=True clears non-empty scope and stamps delete snapshot
    res_clear = writer.commit_batch([], spec)
    assert res_clear.skipped_idempotent is False
    assert res_clear.rows_written == 0
    assert writer.scan_table("bronze", "bin_table").num_rows == 0
    assert writer.load_table("bronze", "bin_table").current_snapshot().summary["dpf.source"] == "transfermarkt"


@pytest.mark.unit
def test_upsert_scope_validates_spec_and_scope_alignment(tmp_path):
    with pytest.raises(ValueError, match="upsert_scope requires a non-empty scope_filter"):
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=("competition_id", "edition_id", "club_id"),
            scope_filter={},
            source="sofascore",
        )

    with pytest.raises(ValueError, match="upsert_scope requires a non-empty natural_key"):
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=(),
            scope_filter={"competition_id": "GB1", "edition_id": "2025"},
            source="sofascore",
        )

    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    writer.ensure_table("bronze", "attendance", _TEST_SCHEMA)
    spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="upsert_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="sofascore",
    )
    with pytest.raises(ValueError, match="does not match scope_filter"):
        writer.commit_batch([_row("FR1", "2025", "11", 60000)], spec)
    assert writer.scan_table("bronze", "attendance").num_rows == 0


@pytest.mark.unit
@pytest.mark.parametrize("partitioned", [False, True])
def test_upsert_scope_inserts_updates_preserves_neighbors_and_idempotency(
    tmp_path, partitioned
):
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    part_cols = ("competition_id", "edition_id") if partitioned else ()
    writer.ensure_table(
        "bronze", "attendance", _TEST_SCHEMA, partition_columns=part_cols
    )

    spec_gb1 = WriteSpec(
        database="bronze",
        table="attendance",
        mode="upsert_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="sofascore",
        batch_id="upsert-gb1-1",
    )
    spec_de1 = WriteSpec(
        database="bronze",
        table="attendance",
        mode="upsert_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "DE1", "edition_id": "2025"},
        source="sofascore",
        batch_id="upsert-de1-1",
    )

    # 1. Insert new keys into empty GB1/2025 and DE1/2025 scopes
    res_init = writer.commit_batch(
        [_row("GB1", "2025", "11", 60000), _row("GB1", "2025", "631", 40000)],
        spec_gb1,
    )
    assert res_init.committed is True
    assert res_init.skipped_idempotent is False
    assert res_init.existing_scope_rows == 0
    assert res_init.rows_written == 2
    writer.commit_batch([_row("DE1", "2025", "27", 75000)], spec_de1)

    snap_summary = writer.load_table("bronze", "attendance").current_snapshot().summary
    assert snap_summary["dpf.operation"] == "upsert-scope"
    assert snap_summary["total-delete-files"] == "0"
    assert snap_summary["total-position-deletes"] == "0"

    # 2. Partial upsert: update club 631 + insert new club 985, preserving neighbor club 11
    res_partial = writer.commit_batch(
        [
            _row("GB1", "2025", "631", 41500, batch_id="b-2"),
            _row("GB1", "2025", "985", 74000, batch_id="b-2"),
        ],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=("competition_id", "edition_id", "club_id"),
            scope_filter={"competition_id": "GB1", "edition_id": "2025"},
            source="sofascore",
            batch_id="upsert-gb1-2",
        ),
    )
    assert res_partial.committed is True
    assert res_partial.skipped_idempotent is False
    assert res_partial.existing_scope_rows == 2
    assert res_partial.rows_written == 2

    # 3. Single-row update inside 3-row scope preserves both neighbors (11 updated, 631 & 985 kept)
    res_single = writer.commit_batch(
        [_row("GB1", "2025", "11", 60704, batch_id="b-3")],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=("competition_id", "edition_id", "club_id"),
            scope_filter={"competition_id": "GB1", "edition_id": "2025"},
            source="sofascore",
            batch_id="upsert-gb1-3",
        ),
    )
    assert res_single.committed is True
    assert res_single.existing_scope_rows == 3
    assert res_single.rows_written == 1

    all_rows = writer.scan_table("bronze", "attendance").to_pylist()
    assert {(r["competition_id"], r["club_id"]): r["spectators"] for r in all_rows} == {
        ("GB1", "11"): 60704,
        ("GB1", "631"): 41500,
        ("GB1", "985"): 74000,
        ("DE1", "27"): 75000,
    }

    # 4. Idempotent repeat (both partial subset and full scope with new metadata) writes 0 snapshots
    snaps_before_repeat = len(list(writer.load_table("bronze", "attendance").snapshots()))
    res_repeat_subset = writer.commit_batch(
        [
            _row(
                "GB1",
                "2025",
                "631",
                41500,
                batch_id="b-repeat",
                ingested_at="2026-12-19T12:00:00Z",
            )
        ],
        spec_gb1,
    )
    assert res_repeat_subset.committed is False
    assert res_repeat_subset.skipped_idempotent is True
    assert res_repeat_subset.rows_written == 0
    assert res_repeat_subset.existing_scope_rows == 3

    res_repeat_empty = writer.commit_batch([], spec_gb1)
    assert res_repeat_empty.committed is False
    assert res_repeat_empty.skipped_idempotent is True
    assert res_repeat_empty.rows_written == 0
    assert res_repeat_empty.existing_scope_rows == 3
    assert (
        len(list(writer.load_table("bronze", "attendance").snapshots()))
        == snaps_before_repeat
    )


@pytest.mark.unit
def test_upsert_scope_intra_batch_duplicate_conflict_and_keep_last(tmp_path):
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    writer.ensure_table("bronze", "attendance", _TEST_SCHEMA)

    base_spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="upsert_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="whoscored",
        dedup_policy="fail_on_conflict",
    )
    writer.commit_batch([_row("GB1", "2025", "11", 60000)], base_spec)
    snaps_before = len(list(writer.load_table("bronze", "attendance").snapshots()))

    # Conflicting duplicate keys inside one batch fail closed without touching Iceberg
    with pytest.raises(NaturalKeyConflictError):
        writer.commit_batch(
            [
                _row("GB1", "2025", "631", 40000, batch_id="b-a"),
                _row("GB1", "2025", "631", 41000, batch_id="b-b"),
            ],
            base_spec,
        )
    assert len(list(writer.load_table("bronze", "attendance").snapshots())) == snaps_before
    assert [
        (r["club_id"], r["spectators"])
        for r in writer.scan_table("bronze", "attendance").to_pylist()
    ] == [("11", 60000)]

    # Exact duplicate payloads (differing only in ignored metadata) succeed under fail_on_conflict
    res_same = writer.commit_batch(
        [
            _row("GB1", "2025", "631", 40000, batch_id="b-a"),
            _row("GB1", "2025", "631", 40000, batch_id="b-b"),
        ],
        base_spec,
    )
    assert res_same.committed is True
    assert res_same.rows_input == 2
    assert res_same.rows_deduped == 1
    assert res_same.rows_written == 1

    # keep_last resolves intra-batch duplicate keys to the last row while keeping neighbors
    keep_last_spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="upsert_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="whoscored",
        dedup_policy="keep_last",
    )
    res_last = writer.commit_batch(
        [
            _row("GB1", "2025", "985", 70000),
            _row("GB1", "2025", "985", 74000),
        ],
        keep_last_spec,
    )
    assert res_last.committed is True
    assert res_last.rows_deduped == 1
    by_club = {
        r["club_id"]: r["spectators"]
        for r in writer.scan_table("bronze", "attendance").to_pylist()
    }
    assert by_club == {"11": 60000, "631": 40000, "985": 74000}


@pytest.mark.unit
def test_upsert_scope_retries_commit_failed_and_rereads_fresh_scope(tmp_path):
    base_factory = _sql_catalog_factory(tmp_path)
    seed_writer = PyIcebergBronzeWriter(catalog_factory=base_factory)
    seed_writer.ensure_table(
        "bronze",
        "attendance",
        _TEST_SCHEMA,
        partition_columns=("competition_id", "edition_id"),
    )
    scope = {"competition_id": "GB1", "edition_id": "2025"}
    seed_spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="upsert_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter=scope,
        source="fotmob",
        batch_id="seed-1",
    )
    seed_writer.commit_batch([_row("GB1", "2025", "11", 60000)], seed_spec)

    # Inject one real concurrent commit into SqlCatalog right after attempt 1 loads its
    # snapshot: attempt 1 hits a real CommitFailedException, and attempt 2 MUST reload
    # the table and re-read the scope so concurrent club "631" is preserved.
    injected = {"done": False}
    sleeps: list[float] = []

    class _RacingCatalogProxy:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def load_table(self, identifier):
            tbl = self._inner.load_table(identifier)
            if not injected["done"]:
                injected["done"] = True
                concurrent_writer = PyIcebergBronzeWriter(catalog_factory=base_factory)
                concurrent_writer.commit_batch(
                    [_row("GB1", "2025", "631", 40000, batch_id="concurrent-b")],
                    WriteSpec(
                        database="bronze",
                        table="attendance",
                        mode="upsert_scope",
                        natural_key=("competition_id", "edition_id", "club_id"),
                        scope_filter=scope,
                        source="fotmob",
                        batch_id="concurrent-1",
                    ),
                )
            return tbl

    racing_writer = PyIcebergBronzeWriter(
        catalog_factory=lambda: _RacingCatalogProxy(base_factory()),
        max_commit_retries=3,
        retry_base_seconds=0.01,
        retry_cap_seconds=0.05,
        sleep=lambda s: sleeps.append(s),
    )
    res = racing_writer.commit_batch(
        [
            _row("GB1", "2025", "11", 61000, batch_id="retry-b"),
            _row("GB1", "2025", "985", 74000, batch_id="retry-b"),
        ],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=("competition_id", "edition_id", "club_id"),
            scope_filter=scope,
            source="fotmob",
            batch_id="racing-1",
        ),
    )
    assert len(sleeps) == 1
    assert res.committed is True
    assert res.existing_scope_rows == 2  # saw both "11" and concurrent "631" on retry!
    assert res.rows_written == 2

    final_rows = seed_writer.scan_table("bronze", "attendance", row_filter=scope).to_pylist()
    assert {r["club_id"]: r["spectators"] for r in final_rows} == {
        "11": 61000,
        "631": 40000,
        "985": 74000,
    }

    # Exhausting max_commit_retries=1 propagates CommitFailedException cleanly
    always_conflicting = {"active": True}

    class _AlwaysRacingProxy:
        def __init__(self, inner):
            self._inner = inner

        def load_table(self, identifier):
            tbl = self._inner.load_table(identifier)
            if always_conflicting["active"]:
                PyIcebergBronzeWriter(catalog_factory=base_factory).commit_batch(
                    [_row("GB1", "2025", "777", 30000)],
                    seed_spec,
                )
            return tbl

    single_try_writer = PyIcebergBronzeWriter(
        catalog_factory=lambda: _AlwaysRacingProxy(base_factory()),
        max_commit_retries=1,
        sleep=lambda _s: None,
    )
    with pytest.raises(CommitFailedException):
        single_try_writer.commit_batch([_row("GB1", "2025", "888", 25000)], seed_spec)


@pytest.mark.unit
def test_scan_keys_projects_only_requested_columns_and_filters_scope(tmp_path):
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    writer.ensure_table(
        "bronze",
        "attendance",
        _TEST_SCHEMA,
        partition_columns=("competition_id", "edition_id"),
    )

    for comp, edition, club, spec_val in (
        ("GB1", "2025", "11", 60000),
        ("GB1", "2025", "631", 40000),
        ("GB1", "2024", "11", 59000),
        ("DE1", "2025", "27", 75000),
    ):
        writer.commit_batch(
            [_row(comp, edition, club, spec_val)],
            WriteSpec(
                database="bronze",
                table="attendance",
                mode="upsert_scope",
                natural_key=("competition_id", "edition_id", "club_id"),
                scope_filter={"competition_id": comp, "edition_id": edition},
                source="transfermarkt",
            ),
        )

    # Full-table key projection preserves requested column order and excludes wide columns
    all_keys = writer.scan_keys(
        "bronze", "attendance", ("club_id", "competition_id", "edition_id")
    )
    assert all_keys.column_names == ["club_id", "competition_id", "edition_id"]
    assert "spectators" not in all_keys.column_names
    assert "_batch_id" not in all_keys.column_names
    assert {
        (r["club_id"], r["competition_id"], r["edition_id"])
        for r in all_keys.to_pylist()
    } == {
        ("11", "GB1", "2025"),
        ("631", "GB1", "2025"),
        ("11", "GB1", "2024"),
        ("27", "DE1", "2025"),
    }

    # Scoped projection deduplicates repeated column names and filters rows
    gb1_2025 = writer.scan_keys(
        "bronze",
        "attendance",
        ["club_id", "edition_id", "club_id"],
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
    )
    assert gb1_2025.column_names == ["club_id", "edition_id"]
    assert {(r["club_id"], r["edition_id"]) for r in gb1_2025.to_pylist()} == {
        ("11", "2025"),
        ("631", "2025"),
    }

    # Empty scope keeps projected schema
    empty_keys = writer.scan_keys(
        "bronze",
        "attendance",
        ("competition_id", "club_id"),
        scope_filter={"competition_id": "IT1"},
    )
    assert empty_keys.num_rows == 0
    assert empty_keys.column_names == ["competition_id", "club_id"]

    # Invalid column arguments fail fast
    with pytest.raises(TypeError, match="not str/bytes"):
        writer.scan_keys("bronze", "attendance", "club_id")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="must not be empty"):
        writer.scan_keys("bronze", "attendance", ())
    with pytest.raises(ValueError, match="not '\\*'"):
        writer.scan_keys("bronze", "attendance", ("*",))
    with pytest.raises(ValueError, match="non-empty"):
        writer.scan_keys("bronze", "attendance", ("club_id", " "))


@pytest.mark.unit
def test_upsert_scope_all_arrow_types_null_handling_and_nan_rejection(tmp_path):
    rich_schema = pa.schema(
        [
            pa.field("scope_key", pa.string(), nullable=True),
            pa.field("item_id", pa.int64(), nullable=True),
            pa.field("rank_i32", pa.int32(), nullable=True),
            pa.field("xg_f64", pa.float64(), nullable=True),
            pa.field("flag", pa.bool_(), nullable=True),
            pa.field("match_date", pa.date32(), nullable=True),
            pa.field("ts_naive", pa.timestamp("us"), nullable=True),
            pa.field("ts_utc", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.field("raw_bin", pa.binary(), nullable=True),
            pa.field("note", pa.string(), nullable=True),
            pa.field("_batch_id", pa.string(), nullable=True),
        ]
    )
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    writer.ensure_table(
        "bronze", "rich_metrics", rich_schema, partition_columns=("scope_key",)
    )

    spec = WriteSpec(
        database="bronze",
        table="rich_metrics",
        mode="upsert_scope",
        natural_key=("scope_key", "item_id"),
        scope_filter={"scope_key": "EPL-2025"},
        source="fbref",
        dedup_policy="fail_on_conflict",
    )

    # Reject NaN in scope_filter and missing/null/NaN natural key or scope values
    with pytest.raises(ValueError, match="must not be None or NaN"):
        writer.commit_batch(
            [{"scope_key": "EPL-2025", "item_id": 1}],
            WriteSpec(
                database="bronze",
                table="rich_metrics",
                mode="upsert_scope",
                natural_key=("scope_key", "item_id"),
                scope_filter={"scope_key": float("nan")},
                source="fbref",
            ),
        )
    with pytest.raises(ValueError, match="must be present and non-null"):
        writer.commit_batch([{"scope_key": "EPL-2025"}], spec)
    with pytest.raises(ValueError, match="must not be null/NaN"):
        writer.commit_batch([{"scope_key": "EPL-2025", "item_id": float("nan")}], spec)

    # Post-Arrow-coercion collision ("10" vs 10 on int64 natural_key) with conflicting payload fails
    with pytest.raises(NaturalKeyConflictError):
        writer.commit_batch(
            [
                {"scope_key": "EPL-2025", "item_id": "10", "rank_i32": 1},
                {"scope_key": "EPL-2025", "item_id": 10, "rank_i32": 2},
            ],
            spec,
        )

    # Seed two rows covering all Arrow types including NaN/None and binary
    r1 = {
        "scope_key": "EPL-2025",
        "item_id": 10,
        "rank_i32": 1,
        "xg_f64": float("nan"),
        "flag": True,
        "match_date": "2026-12-18",
        "ts_naive": "2026-12-18T10:00:00Z",
        "ts_utc": datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc),
        "raw_bin": b"\x01\x02",
        "note": None,
        "_batch_id": "b1",
    }
    r2 = {
        "scope_key": "EPL-2025",
        "item_id": 20,
        "rank_i32": None,
        "xg_f64": 1.75,
        "flag": None,
        "match_date": date(2026, 12, 19),
        "ts_naive": None,
        "ts_utc": None,
        "raw_bin": None,
        "note": "neighbor",
        "_batch_id": "b1",
    }
    assert writer.commit_batch([r1, r2], spec).committed is True

    # Idempotent repeat with NaN/None/binary/timestamps is skipped cleanly
    repeat = writer.commit_batch([{**r1, "_batch_id": "b2"}], spec)
    assert repeat.committed is False
    assert repeat.skipped_idempotent is True

    # Update null <-> value transitions on item_id=10 while preserving neighbor item_id=20
    r1_updated = {
        **r1,
        "xg_f64": 2.25,
        "flag": None,
        "raw_bin": None,
        "note": "populated",
        "_batch_id": "b3",
    }
    upd = writer.commit_batch([r1_updated], spec)
    assert upd.committed is True
    by_id = {
        r["item_id"]: r for r in writer.scan_table("bronze", "rich_metrics").to_pylist()
    }
    assert by_id[10]["xg_f64"] == 2.25
    assert by_id[10]["flag"] is None
    assert by_id[10]["raw_bin"] is None
    assert by_id[10]["note"] == "populated"
    assert by_id[20]["xg_f64"] == 1.75
    assert by_id[20]["note"] == "neighbor"


@pytest.mark.unit
@pytest.mark.parametrize("encoding", ["DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"])
def test_delta_positional_delete_file_fallback_and_load_table_e2e(
    tmp_path, monkeypatch, encoding
):
    """Trino Parquet v2 delta positional delete files work end-to-end via scan_table/load_table."""
    from types import SimpleNamespace

    import pyarrow.parquet as pq
    import pyiceberg.io.pyarrow as pio
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
    from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.name_mapping import create_mapping_from_schema
    from pyiceberg.types import LongType, NestedField, StringType

    from scrapers.base import pyiceberg_writer as mod

    data_path = tmp_path / f"part-000-{encoding}.parquet"
    pq.write_table(
        pa.table(
            {
                "id": pa.array([10, 20, 30, 40, 50], type=pa.int64()),
                "name": pa.array(["a", "b", "c", "d", "e"], type=pa.string()),
            }
        ),
        data_path,
    )

    delete_path = tmp_path / f"trino-pos-delete-{encoding}.parquet"
    pq.write_table(
        pa.table(
            {
                "file_path": pa.array(
                    [str(data_path), str(data_path), "s3://warehouse/other.parquet"],
                    type=pa.string(),
                ),
                "pos": pa.array([1, 3, 0], type=pa.int64()),
            }
        ),
        delete_path,
        use_dictionary=False,
        data_page_version="2.0",
        column_encoding={"file_path": encoding},
    )

    io = PyArrowFileIO()
    data_df = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=str(data_path),
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=5,
        file_size_in_bytes=data_path.stat().st_size,
    )
    delete_df = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=str(delete_path),
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=3,
        file_size_in_bytes=delete_path.stat().st_size,
    )
    data_df._spec_id = 0
    delete_df._spec_id = 0
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "name", StringType(), required=False),
    )
    mapping = create_mapping_from_schema(schema)

    class _FakeTable:
        def scan(self, **kwargs):
            task = FileScanTask(data_file=data_df, delete_files={delete_df})
            arrow_scan = ArrowScan(
                table_metadata=SimpleNamespace(
                    schema=lambda: schema,
                    format_version=2,
                    name_mapping=lambda: mapping,
                    specs=lambda: {0: UNPARTITIONED_PARTITION_SPEC},
                    properties={},
                ),
                io=io,
                projected_schema=schema,
                row_filter=pio.AlwaysTrue(),
            )
            return SimpleNamespace(to_arrow=lambda: arrow_scan.to_table([task]))

    class _FakeCatalog:
        def load_table(self, identifier):
            assert identifier == "bronze.sofascore_venue"
            return _FakeTable()

    # Reset install state so load_table() itself MUST install the compat wrapper
    orig = getattr(pio._read_deletes, "__wrapped__", pio._read_deletes)
    monkeypatch.setattr(pio, "_read_deletes", orig)
    monkeypatch.setattr(mod, "_DELETE_COMPAT_INSTALLED", False)

    writer = PyIcebergBronzeWriter(catalog_factory=lambda: _FakeCatalog())
    result = writer.scan_table("bronze", "sofascore_venue")
    assert result.column("id").to_pylist() == [10, 30, 50]
    assert result.column("name").to_pylist() == ["a", "c", "e"]

    # Idempotency: a second load_table() call keeps the exact same wrapper installed
    wrapped = pio._read_deletes
    writer.load_table("bronze", "sofascore_venue")
    assert pio._read_deletes is wrapped


@pytest.mark.unit
def test_delta_length_delete_fallback_preserves_unrelated_oserror_and_empty_file(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace

    import pyarrow.parquet as pq
    import pyiceberg.io.pyarrow as pio
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.manifest import FileFormat

    from scrapers.base import pyiceberg_writer as mod

    empty_delete_path = tmp_path / "empty-pos-delete.parquet"
    pq.write_table(
        pa.table(
            {
                "file_path": pa.array([], type=pa.string()),
                "pos": pa.array([], type=pa.int64()),
            }
        ),
        empty_delete_path,
        use_dictionary=False,
        data_page_version="2.0",
    )

    seen_extra = []

    def failing_orig(io, data_file, *args, **kwargs):
        if args or kwargs:
            seen_extra.append((args, kwargs))
            return {"forwarded": True}
        if data_file.file_path == str(empty_delete_path):
            raise OSError("Not yet implemented: DecodeArrow of DictAccumulator for DeltaLengthByteArrayDecoder.")
        raise OSError("S3 connection reset")

    monkeypatch.setattr(pio, "_read_deletes", failing_orig)
    monkeypatch.setattr(mod, "_DELETE_COMPAT_INSTALLED", False)
    mod._ensure_pyiceberg_delta_delete_compat()

    io = PyArrowFileIO()
    assert (
        pio._read_deletes(
            io, SimpleNamespace(file_format=FileFormat.PARQUET, file_path=str(empty_delete_path))
        )
        == {}
    )
    assert pio._read_deletes(io, SimpleNamespace(), "extra", flag=True) == {"forwarded": True}
    assert seen_extra == [(("extra",), {"flag": True})]
    with pytest.raises(OSError, match="S3 connection reset"):
        pio._read_deletes(
            io, SimpleNamespace(file_format=FileFormat.PARQUET, file_path="/nonexistent.parquet")
        )


@pytest.mark.unit
@pytest.mark.parametrize("partitioned", [False, True])
def test_upsert_scope_fast_appends_pure_inserts_and_falls_back_on_key_collision(
    tmp_path, monkeypatch, partitioned
):
    """Disjoint upsert_scope writes must fast-append without full-width reads or overwrite."""
    from pyiceberg.table import Table

    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    part_cols = ("competition_id", "edition_id") if partitioned else ()
    writer.ensure_table("bronze", "attendance", _TEST_SCHEMA, partition_columns=part_cols)

    calls: list[str] = []
    scan_projections: list[tuple[str, ...] | None] = []
    orig_append = Table.append
    orig_overwrite = Table.overwrite
    orig_scan = Table.scan

    def spy_append(self, *args, **kwargs):
        calls.append("append")
        return orig_append(self, *args, **kwargs)

    def spy_overwrite(self, *args, **kwargs):
        calls.append("overwrite")
        return orig_overwrite(self, *args, **kwargs)

    def spy_scan(self, *args, **kwargs):
        sf = kwargs.get("selected_fields")
        scan_projections.append(tuple(sf) if sf is not None else None)
        return orig_scan(self, *args, **kwargs)

    monkeypatch.setattr(Table, "append", spy_append)
    monkeypatch.setattr(Table, "overwrite", spy_overwrite)
    monkeypatch.setattr(Table, "scan", spy_scan)

    scope = {"competition_id": "GB1", "edition_id": "2025"}
    nk = ("competition_id", "edition_id", "club_id")

    # 1. Insert into empty scope -> fast-append, key-only probe scan, zero overwrite
    res1 = writer.commit_batch(
        [_row("GB1", "2025", "11", 60000)],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=nk,
            scope_filter=scope,
            source="sofascore",
            batch_id="fast-1",
        ),
    )
    assert res1.committed is True
    assert res1.existing_scope_rows == 0
    assert res1.rows_written == 1
    assert calls == ["append"]
    assert scan_projections == [nk]

    # 2. Disjoint insert into non-empty scope -> fast-append, key-only probe scan, zero overwrite
    calls.clear()
    scan_projections.clear()
    res2 = writer.commit_batch(
        [_row("GB1", "2025", "631", 40000, batch_id="b-2")],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=nk,
            scope_filter=scope,
            source="sofascore",
            batch_id="fast-2",
        ),
    )
    assert res2.committed is True
    assert res2.existing_scope_rows == 1
    assert res2.rows_written == 1
    assert calls == ["append"]
    assert scan_projections == [nk]

    # 3. Updating an existing key -> detects overlap, reads full scope, uses overwrite
    calls.clear()
    scan_projections.clear()
    res3 = writer.commit_batch(
        [_row("GB1", "2025", "631", 42000, batch_id="b-3")],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=nk,
            scope_filter=scope,
            source="sofascore",
            batch_id="fast-3",
        ),
    )
    assert res3.committed is True
    assert res3.existing_scope_rows == 2
    assert res3.rows_written == 1
    assert calls == ["overwrite"]
    assert scan_projections == [nk, None]

    final = writer.scan_table("bronze", "attendance", row_filter=scope).to_pylist()
    assert {r["club_id"]: r["spectators"] for r in final} == {"11": 60000, "631": 42000}


@pytest.mark.unit
def test_upsert_scope_fast_append_retries_on_concurrent_same_key_commit(tmp_path):
    """If a concurrent writer commits the same key before fast-append commits, OCC retry deduplicates."""
    base_factory = _sql_catalog_factory(tmp_path)
    seed_writer = PyIcebergBronzeWriter(catalog_factory=base_factory)
    seed_writer.ensure_table(
        "bronze",
        "attendance",
        _TEST_SCHEMA,
        partition_columns=("competition_id", "edition_id"),
    )
    scope = {"competition_id": "GB1", "edition_id": "2025"}
    nk = ("competition_id", "edition_id", "club_id")
    seed_writer.commit_batch(
        [_row("GB1", "2025", "11", 60000)],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=nk,
            scope_filter=scope,
            source="sofascore",
            batch_id="seed-1",
        ),
    )

    injected = {"done": False}
    sleeps: list[float] = []

    class _RacingSameKeyCatalog:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def load_table(self, identifier):
            tbl = self._inner.load_table(identifier)
            if not injected["done"]:
                injected["done"] = True
                racer = PyIcebergBronzeWriter(catalog_factory=base_factory)
                racer.commit_batch(
                    [_row("GB1", "2025", "985", 70000, batch_id="racer-1")],
                    WriteSpec(
                        database="bronze",
                        table="attendance",
                        mode="upsert_scope",
                        natural_key=nk,
                        scope_filter=scope,
                        source="sofascore",
                        batch_id="racer-1",
                    ),
                )
            return tbl

    racing_writer = PyIcebergBronzeWriter(
        catalog_factory=lambda: _RacingSameKeyCatalog(base_factory()),
        max_commit_retries=3,
        retry_base_seconds=0.01,
        retry_cap_seconds=0.05,
        sleep=lambda s: sleeps.append(s),
    )
    res = racing_writer.commit_batch(
        [_row("GB1", "2025", "985", 75000, batch_id="winner-1")],
        WriteSpec(
            database="bronze",
            table="attendance",
            mode="upsert_scope",
            natural_key=nk,
            scope_filter=scope,
            source="sofascore",
            batch_id="winner-1",
        ),
    )
    assert len(sleeps) == 1
    assert res.committed is True
    assert res.existing_scope_rows == 2
    final = seed_writer.scan_table("bronze", "attendance", row_filter=scope).to_pylist()
    assert len(final) == 2
    assert {r["club_id"]: r["spectators"] for r in final} == {"11": 60000, "985": 75000}


@pytest.mark.unit
@pytest.mark.parametrize("partitioned", [False, True])
def test_commit_upsert_scopes_batches_mixed_updates_pure_inserts_and_idempotency(
    tmp_path, monkeypatch, partitioned
):
    """Multi-scope upsert commits updates + pure inserts in 1 snapshot while skipping idempotent scopes."""
    from pyiceberg.table import Table

    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    part_cols = ("competition_id", "edition_id") if partitioned else ()
    writer.ensure_table("bronze", "attendance", _TEST_SCHEMA, partition_columns=part_cols)

    nk = ("competition_id", "edition_id", "club_id")
    calls: list[str] = []
    orig_append = Table.append
    orig_overwrite = Table.overwrite

    def spy_append(self, *args, **kwargs):
        calls.append("append")
        return orig_append(self, *args, **kwargs)

    def spy_overwrite(self, *args, **kwargs):
        calls.append("overwrite")
        return orig_overwrite(self, *args, **kwargs)

    monkeypatch.setattr(Table, "append", spy_append)
    monkeypatch.setattr(Table, "overwrite", spy_overwrite)

    # 1. Seed 4 scopes in ONE single fast-append commit (0 overwrites)
    res_seed = writer.commit_upsert_scopes(
        [
            ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "11", 60000), _row("GB1", "2025", "631", 40000)]),
            ({"competition_id": "DE1", "edition_id": "2025"}, [_row("DE1", "2025", "27", 75000)]),
            ({"competition_id": "ES1", "edition_id": "2025"}, [_row("ES1", "2025", "131", 80000)]),
            ({"competition_id": "IT1", "edition_id": "2025"}, [_row("IT1", "2025", "5", 50000)]),
        ],
        database="bronze",
        table="attendance",
        natural_key=nk,
        source="sofascore",
        batch_id="multi-seed",
    )
    assert res_seed.committed is True
    assert res_seed.rows_written == 5
    assert calls == ["append"]
    snaps_after_seed = len(list(writer.load_table("bronze", "attendance").snapshots()))
    assert snaps_after_seed == 1

    # 2. Mixed multi-scope batch:
    #    - GB1/2025: update 631 + preserve 11 (changed overlap)
    #    - DE1/2025: exact repeat of 27 (idempotent skip)
    #    - ES1/2025: disjoint pure insert of 418 (must preserve existing 131!)
    #    - FR1/2025: brand-new scope (pure insert)
    #    - IT1/2025: out-of-batch neighbor (must stay untouched!)
    calls.clear()
    res_mixed = writer.commit_upsert_scopes(
        [
            ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "631", 42500, batch_id="b-2")]),
            ({"competition_id": "DE1", "edition_id": "2025"}, [_row("DE1", "2025", "27", 75000, batch_id="b-2")]),
            ({"competition_id": "ES1", "edition_id": "2025"}, [_row("ES1", "2025", "418", 81000, batch_id="b-2")]),
            ({"competition_id": "FR1", "edition_id": "2025"}, [_row("FR1", "2025", "583", 48000, batch_id="b-2")]),
        ],
        database="bronze",
        table="attendance",
        natural_key=nk,
        source="sofascore",
        batch_id="multi-mixed",
    )
    assert res_mixed.committed is True
    assert res_mixed.rows_written == 3  # GB1:631 + ES1:418 + FR1:583 (DE1:27 skipped idempotently)
    assert calls == ["overwrite"]

    all_rows = writer.scan_table("bronze", "attendance").to_pylist()
    assert {
        (r["competition_id"], r["edition_id"], r["club_id"]): r["spectators"]
        for r in all_rows
    } == {
        ("GB1", "2025", "11"): 60000,
        ("GB1", "2025", "631"): 42500,
        ("DE1", "2025", "27"): 75000,
        ("ES1", "2025", "131"): 80000,
        ("ES1", "2025", "418"): 81000,
        ("FR1", "2025", "583"): 48000,
        ("IT1", "2025", "5"): 50000,
    }
    assert len(all_rows) == 7

    # 3. Exact repeat of multiple scopes -> 0 writes, 0 new snapshots
    calls.clear()
    snaps_before_idem = len(list(writer.load_table("bronze", "attendance").snapshots()))
    res_idem = writer.commit_upsert_scopes(
        [
            ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "631", 42500, batch_id="b-3")]),
            ({"competition_id": "DE1", "edition_id": "2025"}, [_row("DE1", "2025", "27", 75000, batch_id="b-3")]),
        ],
        database="bronze",
        table="attendance",
        natural_key=nk,
        source="sofascore",
        batch_id="multi-idem",
    )
    assert res_idem.skipped_idempotent is True
    assert res_idem.rows_written == 0
    assert calls == []
    assert len(list(writer.load_table("bronze", "attendance").snapshots())) == snaps_before_idem

    # 4. Idempotent overlap + pure insert -> fast-append ONLY (0 overwrite!)
    calls.clear()
    res_idem_plus_pure = writer.commit_upsert_scopes(
        [
            ({"competition_id": "DE1", "edition_id": "2025"}, [_row("DE1", "2025", "27", 75000, batch_id="b-4")]),
            ({"competition_id": "NL1", "edition_id": "2025"}, [_row("NL1", "2025", "610", 55000, batch_id="b-4")]),
        ],
        database="bronze",
        table="attendance",
        natural_key=nk,
        source="sofascore",
        batch_id="multi-idem-pure",
    )
    assert res_idem_plus_pure.committed is True
    assert res_idem_plus_pure.rows_written == 1
    assert calls == ["append"]
    after_pure = writer.scan_table("bronze", "attendance").to_pylist()
    assert len(after_pure) == 8
    assert {(r["competition_id"], r["club_id"]): r["spectators"] for r in after_pure if r["competition_id"] in {"DE1", "NL1"}} == {
        ("DE1", "27"): 75000,
        ("NL1", "610"): 55000,
    }

    # 5. Validation: duplicate scope filters and mismatched scope columns fail closed
    with pytest.raises(ValueError, match="duplicate scope_filter"):
        writer.commit_upsert_scopes(
            [
                ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "11", 60000)]),
                ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "631", 40000)]),
            ],
            database="bronze",
            table="attendance",
            natural_key=nk,
            source="sofascore",
        )
    with pytest.raises(ValueError, match="identical scope_filter columns"):
        writer.commit_upsert_scopes(
            [
                ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "11", 60000)]),
                ({"competition_id": "DE1"}, [_row("DE1", "2025", "27", 75000)]),
            ],
            database="bronze",
            table="attendance",
            natural_key=nk,
            source="sofascore",
        )


@pytest.mark.unit
def test_commit_upsert_scopes_retries_concurrent_commit_and_preserves_rows(tmp_path):
    """Concurrent commit during commit_upsert_scopes triggers OCC retry and preserves all keys."""
    base_factory = _sql_catalog_factory(tmp_path)
    seed_writer = PyIcebergBronzeWriter(catalog_factory=base_factory)
    seed_writer.ensure_table(
        "bronze",
        "attendance",
        _TEST_SCHEMA,
        partition_columns=("competition_id", "edition_id"),
    )
    nk = ("competition_id", "edition_id", "club_id")
    seed_writer.commit_upsert_scopes(
        [
            ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "11", 60000)]),
            ({"competition_id": "DE1", "edition_id": "2025"}, [_row("DE1", "2025", "27", 75000)]),
        ],
        database="bronze",
        table="attendance",
        natural_key=nk,
        source="sofascore",
        batch_id="seed-occ",
    )

    injected = {"done": False}
    sleeps: list[float] = []

    class _RacingMultiCatalog:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def load_table(self, identifier):
            tbl = self._inner.load_table(identifier)
            if not injected["done"]:
                injected["done"] = True
                racer = PyIcebergBronzeWriter(catalog_factory=base_factory)
                racer.commit_batch(
                    [_row("GB1", "2025", "985", 70000, batch_id="racer")],
                    WriteSpec(
                        database="bronze",
                        table="attendance",
                        mode="upsert_scope",
                        natural_key=nk,
                        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
                        source="sofascore",
                        batch_id="racer",
                    ),
                )
            return tbl

    racing = PyIcebergBronzeWriter(
        catalog_factory=lambda: _RacingMultiCatalog(base_factory()),
        max_commit_retries=3,
        retry_base_seconds=0.01,
        retry_cap_seconds=0.05,
        sleep=lambda s: sleeps.append(s),
    )
    res = racing.commit_upsert_scopes(
        [
            ({"competition_id": "GB1", "edition_id": "2025"}, [_row("GB1", "2025", "11", 61000, batch_id="win")]),
            ({"competition_id": "DE1", "edition_id": "2025"}, [_row("DE1", "2025", "27", 76000, batch_id="win")]),
        ],
        database="bronze",
        table="attendance",
        natural_key=nk,
        source="sofascore",
        batch_id="win",
    )
    assert len(sleeps) == 1
    assert res.committed is True
    final = seed_writer.scan_table("bronze", "attendance").to_pylist()
    assert {(r["competition_id"], r["club_id"]): r["spectators"] for r in final} == {
        ("GB1", "11"): 61000,
        ("GB1", "985"): 70000,
        ("DE1", "27"): 76000,
    }


@pytest.mark.unit
def test_rest_catalog_and_file_io_cached_and_invalidated(monkeypatch):
    from unittest.mock import MagicMock
    from pyiceberg.exceptions import NoSuchTableError
    import pyiceberg.catalog as ice_catalog
    import pyiceberg.io.pyarrow as ice_pa

    monkeypatch.setenv("ICEBERG_REST_WAREHOUSE", "football")
    monkeypatch.setenv("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog")
    monkeypatch.setenv("S3_ACCESS_KEY", "test-access")
    monkeypatch.setenv("S3_SECRET_KEY", "test-secret")
    monkeypatch.setenv("S3_ENDPOINT", "http://localhost:8333")

    cat1, cat2 = MagicMock(), MagicMock()
    tbl = MagicMock()
    cat1.load_table.return_value = tbl
    cat2.load_table.return_value = tbl
    load_catalog_calls: list[dict[str, str]] = []

    def fake_load_catalog(name, **kwargs):
        load_catalog_calls.append({"name": name, **kwargs})
        return cat1 if len(load_catalog_calls) == 1 else cat2

    file_io_calls: list[dict] = []

    class FakeIO:
        def __init__(self, props):
            file_io_calls.append(dict(props))

    monkeypatch.setattr(ice_catalog, "load_catalog", fake_load_catalog)
    monkeypatch.setattr(ice_pa, "PyArrowFileIO", FakeIO)

    writer = PyIcebergBronzeWriter()
    assert writer.load_table("bronze", "t1") is tbl
    assert writer.load_table("bronze", "t2") is tbl
    # Reuses cached catalog and FileIO across calls.
    assert len(load_catalog_calls) == 1
    assert len(file_io_calls) == 1

    # NoSuchTableError propagates directly without resetting catalog cache.
    cat1.load_table.side_effect = NoSuchTableError("missing")
    with pytest.raises(NoSuchTableError):
        writer.load_table("bronze", "missing")
    assert len(load_catalog_calls) == 1

    # Transient non-NoSuchTableError invalidates cache and retries once.
    cat1.load_table.side_effect = RuntimeError("stale connection")
    assert writer.load_table("bronze", "t3") is tbl
    assert len(load_catalog_calls) == 2
    assert len(file_io_calls) == 2


@pytest.mark.unit
def test_align_arrow_table_to_schema_matches_rows_to_aligned_arrow():
    schema = pa.schema(
        [
            pa.field("competition_id", pa.string(), nullable=True),
            pa.field("observed_at", pa.timestamp("us"), nullable=True),
            pa.field("match_date", pa.date32(), nullable=True),
            pa.field("spectators", pa.int64(), nullable=True),
            pa.field("rating", pa.float64(), nullable=True),
            pa.field("final_season", pa.bool_(), nullable=True),
            pa.field("raw_bin", pa.binary(), nullable=True),
            pa.field("missing_col", pa.string(), nullable=True),
        ]
    )
    aware_dt = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
    input_arrow = pa.table(
        {
            "competition_id": pa.array(["GB1", "DE1"], type=pa.large_string()),
            "observed_at": pa.array([aware_dt, None], type=pa.timestamp("ms", tz="UTC")),
            "match_date": pa.array([date(2026, 12, 18), None], type=pa.date32()),
            "spectators": pa.array(["60000", None], type=pa.string()),  # tests per-col fallback
            "rating": pa.array([7.5, float("nan")], type=pa.float64()),
            "final_season": pa.array([True, False], type=pa.bool_()),
            "raw_bin": pa.array([b"ab", None], type=pa.binary()),
            "extra_dropped": pa.array([1, 2], type=pa.int64()),
        }
    )
    aligned = align_arrow_table_to_schema(input_arrow, schema)
    expected = rows_to_aligned_arrow(
        [
            {
                "competition_id": "GB1",
                "observed_at": aware_dt,
                "match_date": date(2026, 12, 18),
                "spectators": 60000,
                "rating": 7.5,
                "final_season": True,
                "raw_bin": b"ab",
                "missing_col": None,
            },
            {
                "competition_id": "DE1",
                "observed_at": None,
                "match_date": None,
                "spectators": None,
                "rating": None,
                "final_season": False,
                "raw_bin": None,
                "missing_col": None,
            },
        ],
        schema,
    )
    assert aligned.schema == expected.schema
    assert aligned.to_pylist() == expected.to_pylist()

    with pytest.raises(ValueError, match="non-finite float"):
        align_arrow_table_to_schema(
            pa.table({"rating": pa.array([float("inf")], type=pa.float64())}),
            pa.schema([pa.field("rating", pa.float64(), nullable=True)]),
        )


@pytest.mark.unit
def test_commit_arrow_append_commits_and_updates_snapshot_in_place(tmp_path):
    factory = _sql_catalog_factory(tmp_path)
    writer = PyIcebergBronzeWriter(catalog_factory=factory)
    arrow_in = pa.table(
        {
            "competition_id": pa.array(["GB1"], type=pa.string()),
            "edition_id": pa.array(["2025"], type=pa.string()),
            "club_id": pa.array(["11"], type=pa.string()),
            "observed_at": pa.array([datetime(2026, 12, 18, 10, 0)], type=pa.timestamp("us")),
            "match_date": pa.array([date(2026, 12, 18)], type=pa.date32()),
            "spectators": pa.array([60000], type=pa.int64()),
            "final_season": pa.array([True], type=pa.bool_()),
            "_batch_id": pa.array(["b-arrow-1"], type=pa.string()),
            "_ingested_at": pa.array([datetime(2026, 12, 18, 10, 0)], type=pa.timestamp("us")),
        }
    )
    writer.ensure_table("bronze", "arrow_append_tbl", _TEST_SCHEMA)

    spec = WriteSpec(
        database="bronze",
        table="arrow_append_tbl",
        mode="append",
        natural_key=(),
        scope_filter={},
        source="whoscored",
        batch_id="b-arrow-1",
    )
    res = writer.commit_arrow_append(arrow_in, spec)
    assert res.rows_written == 1
    assert res.skipped_idempotent is False
    assert res.snapshot_id == writer.load_table("bronze", "arrow_append_tbl").current_snapshot().snapshot_id

    empty_res = writer.commit_arrow_append(arrow_in.slice(0, 0), spec)
    assert empty_res.skipped_idempotent is True
    assert empty_res.snapshot_id == res.snapshot_id

    with pytest.raises(ValueError, match="mode='append'"):
        writer.commit_arrow_append(
            arrow_in,
            WriteSpec(
                database="bronze",
                table="arrow_append_tbl",
                mode="replace_scope",
                natural_key=("club_id",),
                scope_filter={"edition_id": "2025"},
                source="whoscored",
            ),
        )
    with pytest.raises(ValueError, match="empty natural_key"):
        writer.commit_arrow_append(
            arrow_in,
            WriteSpec(
                database="bronze",
                table="arrow_append_tbl",
                mode="append",
                natural_key=("club_id",),
                scope_filter={},
                source="whoscored",
            ),
        )


@pytest.mark.unit
def test_replace_and_upsert_scope_count_via_single_column_before_wide_scan(
    tmp_path, monkeypatch
):
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    writer.ensure_table(
        "bronze", "attendance", _TEST_SCHEMA, partition_columns=("competition_id", "edition_id")
    )
    spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="replace_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="transfermarkt",
        batch_id="batch-1",
    )
    writer.commit_batch(
        [_row("GB1", "2025", "11", 60000), _row("GB1", "2025", "631", 40000)],
        spec,
    )

    recorded_scans: list[tuple[object, bool]] = []
    orig_load = writer.load_table

    def _tracking_load(db, tbl):
        table = orig_load(db, tbl)
        orig_scan = table.scan

        def _scan(*args, **kwargs):
            selected = kwargs.get("selected_fields")
            scan_obj = orig_scan(*args, **kwargs)
            orig_to_arrow = scan_obj.to_arrow

            def _to_arrow():
                recorded_scans.append((selected, True))
                return orig_to_arrow()

            orig_reader = scan_obj.to_arrow_batch_reader

            def _to_reader():
                recorded_scans.append((selected, False))
                return orig_reader()

            scan_obj.to_arrow = _to_arrow
            scan_obj.to_arrow_batch_reader = _to_reader
            return scan_obj

        monkeypatch.setattr(table, "scan", _scan)
        return table

    monkeypatch.setattr(writer, "load_table", _tracking_load)

    # 1. Completeness guard rejects -> only 1-column batch reader ran, NO full to_arrow().
    with pytest.raises(CompletenessGuardError):
        writer.commit_batch([_row("GB1", "2025", "11", 60000)], spec)
    assert recorded_scans == [(("competition_id",), False)]

    # 2. Different count (3 > 2) -> only 1-column batch reader ran, NO full to_arrow().
    recorded_scans.clear()
    res_grow = writer.commit_batch(
        [
            _row("GB1", "2025", "11", 60000),
            _row("GB1", "2025", "631", 40000),
            _row("GB1", "2025", "31", 50000),
        ],
        spec,
    )
    assert res_grow.rows_written == 3
    assert recorded_scans == [(("competition_id",), False)]

    # 3. Same count (3 == 3) -> 1-column count first, THEN full to_arrow() for idempotency check.
    recorded_scans.clear()
    res_same = writer.commit_batch(
        [
            _row("GB1", "2025", "11", 60000),
            _row("GB1", "2025", "631", 40000),
            _row("GB1", "2025", "31", 50000),
        ],
        spec,
    )
    assert res_same.skipped_idempotent is True
    assert recorded_scans == [(("competition_id",), False), (None, True)]

    # 4. upsert_scope with 0 rows -> 1-column batch reader returns exact count (3).
    recorded_scans.clear()
    upsert_spec = WriteSpec(
        database="bronze",
        table="attendance",
        mode="upsert_scope",
        natural_key=("competition_id", "edition_id", "club_id"),
        scope_filter={"competition_id": "GB1", "edition_id": "2025"},
        source="transfermarkt",
        batch_id="batch-empty",
    )
    res_empty = writer.commit_batch([], upsert_spec)
    assert res_empty.existing_scope_rows == 3
    assert res_empty.skipped_idempotent is True
    assert recorded_scans == [(("competition_id",), False)]
