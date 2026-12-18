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
