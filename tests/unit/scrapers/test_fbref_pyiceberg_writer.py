"""Offline SqlCatalog unit tests for zero-Trino FBref Bronze PyIceberg persistence (#2731)."""

from __future__ import annotations

import csv
from dataclasses import replace
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

pyiceberg = pytest.importorskip("pyiceberg")
from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402
from pyiceberg.exceptions import CommitFailedException  # noqa: E402
from pyiceberg.io.pyarrow import schema_to_pyarrow  # noqa: E402

from dags.utils import fbref_pipeline_tasks  # noqa: E402
from scrapers.base import trino_manager as tm_mod  # noqa: E402
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec  # noqa: E402
from scrapers.fbref.bronze import (  # noqa: E402
    FBrefGenericBronzeWriter,
    FBrefIcebergIOError,
    GENERIC_TABLE_SCHEMAS,
    GenericPagePersistItem,
    GenericPersistenceError,
    PAGE_MANIFEST_TABLE,
    TABLE_CELLS_TABLE,
    TABLE_INVENTORY_TABLE,
    arrow_type_to_trino_name,
    columns_map_to_arrow_schema,
)
from scrapers.fbref.match_parser import (  # noqa: E402
    DatasetParseResult,
    DatasetStatus,
    MatchParseResult,
)
from scrapers.fbref.page_document import parse_page_document  # noqa: E402
from scrapers.fbref.pipeline import _is_infrastructure_failure  # noqa: E402
from scrapers.fbref.season_tables import (  # noqa: E402
    parse_squad_roster_html,
    parse_standings_html,
)
from scrapers.fbref.typed_bronze import (  # noqa: E402
    CANONICAL_TYPED_BRONZE_SCHEMAS,
    FBrefTypedBronzeAdapter,
    FBrefTypedBronzeWriter,
    MATCH_AVAILABILITY_TABLE,
    SQUAD_ROSTER_TABLE,
    TypedMatchPersistItem,
    TypedSquadRosterPersistItem,
    TypedSourceContext,
    parse_match_html,
    parse_schedule_html,
    parse_season_stats_html,
)

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
BRONZE_SCHEMAS_PATH = REPO_ROOT / "tests/fixtures/bronze_schemas.json"
SILVER_FIELD_ASSIGNMENT_PATH = (
    REPO_ROOT / "configs/medallion/fbref_silver/field_assignment.tsv"
)
MATCH_0701 = REPO_ROOT / "tests/fixtures/fbref/matches/0701e218.html.gz"
MATCH_643D = REPO_ROOT / "tests/fixtures/fbref/matches/643d26fd.html.gz"
ATLAS_SQUAD = (
    REPO_ROOT / "tests/fixtures/fbref/squads/atlas-2009-2010-7a795569.html.gz"
)
INDIA_SEASON = (
    REPO_ROOT
    / "tests/fixtures/fbref/season_stats/indian-super-league-2026-2027-e260cb62.html.gz"
)


def _sql_catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory() -> SqlCatalog:
        return SqlCatalog(
            "fbref_sql_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )

    return factory


def _make_pywriter(tmp_path: Path) -> tuple[PyIcebergBronzeWriter, callable]:
    factory = _sql_catalog_factory(tmp_path)
    writer = PyIcebergBronzeWriter(
        catalog_factory=factory,
        catalog_name="fbref_sql_test",
        max_commit_retries=3,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    return writer, factory


@pytest.fixture(autouse=True)
def _block_all_trino_queries(monkeypatch) -> None:
    """Prove 0 Trino connections, staging tables, or SQL queries run during promotion."""

    def _forbid(*_args, **_kwargs):
        raise AssertionError("Trino must never be queried by FBref Bronze PyIceberg writers")

    monkeypatch.setattr(tm_mod, "get_trino_connection", _forbid)
    for method in (
        "_get_connection",
        "_execute",
        "_execute_committing",
        "execute_query",
        "insert_dataframe",
        "insert_dataframe_atomic",
        "create_iceberg_table",
        "table_exists",
        "get_table_columns",
        "add_column",
        "drop_table",
    ):
        if hasattr(tm_mod.TrinoTableManager, method):
            monkeypatch.setattr(tm_mod.TrinoTableManager, method, _forbid)


def _assert_zero_staging_tables(catalog_factory) -> list[str]:
    catalog = catalog_factory()
    tables = [name for _ns, name in catalog.list_tables("bronze")]
    staging = [name for name in tables if "stg_" in name or "__stg" in name]
    assert staging == [], f"Unexpected temporary staging tables in catalog: {staging}"
    return sorted(tables)


def _snapshot_id(pywriter: PyIcebergBronzeWriter, table: str) -> int | None:
    snap = pywriter.load_table("bronze", table).current_snapshot()
    return None if snap is None else int(snap.snapshot_id)


def _normalize_sql_type(sql_type: str) -> str:
    upper = sql_type.strip().upper()
    if upper == "TIMESTAMP":
        return "TIMESTAMP(6)"
    return upper


def test_all_22_silver_input_and_3_generic_tables_preserve_exact_schemas(
    tmp_path: Path, monkeypatch
) -> None:
    """Every table read by FBref Silver (#2712) and generic Bronze matches exact schemas."""

    pywriter, catalog_factory = _make_pywriter(tmp_path)
    generic_writer = FBrefGenericBronzeWriter(pyiceberg_writer=pywriter)
    typed_writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)

    generic_writer.ensure_tables()

    # Initialize all 21 typed Bronze tables in CANONICAL_TYPED_BRONZE_SCHEMAS even from
    # minimal/sparse frames (all-null optional numeric/timestamp columns) to prove
    # canonical BIGINT/DOUBLE/TIMESTAMP(6)/BOOLEAN/VARCHAR types never degrade.
    for table_name, canonical_cols in CANONICAL_TYPED_BRONZE_SCHEMAS.items():
        first_col = next(iter(canonical_cols))
        first_type = canonical_cols[first_col]
        sample_val: object = (
            1 if first_type == "BIGINT"
            else 1.0 if first_type == "DOUBLE"
            else True if first_type == "BOOLEAN"
            else datetime(2026, 7, 1, 12, 0) if first_type.startswith("TIMESTAMP")
            else "sample"
        )
        sparse_df = pd.DataFrame([{first_col: sample_val}])
        typed_writer._ensure_table(table_name, sparse_df)

    # Initialize the 22nd Silver input table: bronze.fbref_target_scope via task export.
    control_run_id = "11111111-1111-4111-8111-111111111111"
    control = MagicMock()
    control.get_run.return_value = {
        "status": "running",
        "metadata": {"execution_mode": "publishing", "publication_eligible": True},
    }
    control.guard_publication_lock.return_value.__enter__.return_value = None
    control.guard_publication_lock.return_value.__exit__.return_value = False
    control.list_publication_scope.return_value = [
        {
            "source_competition_id": "9",
            "source_season_id": "2025-2026",
            "canonical_season_id": "2025-2026",
            "scope_kind": "canonical",
            "competition_name": "Premier League",
            "gender": "male",
            "competition_crawl_state": "active",
            "competition_lifecycle_state": "present",
            "competition_present": True,
            "season_label": "2025-2026",
            "season_is_current": True,
            "season_lifecycle_state": "present",
            "season_present": True,
            "direct_match_only": False,
            "eligible_male": True,
        }
    ]
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", lambda: control)
    monkeypatch.setattr(fbref_pipeline_tasks, "_pyiceberg_bronze_writer", lambda: pywriter)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_control_run_id",
        lambda **_kwargs: control_run_id,
    )
    fbref_pipeline_tasks.export_fbref_publication_scope(
        airflow_run_id="scheduled__2026-12-19T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
    )

    installed_tables = _assert_zero_staging_tables(catalog_factory)
    assert len(installed_tables) == 25

    # 1. Verify against configs/medallion/fbref_silver/field_assignment.tsv (22 tables, 546 cols).
    tsv_expected: dict[str, dict[str, str]] = {}
    with SILVER_FIELD_ASSIGNMENT_PATH.open("r", encoding="utf-8") as handle:
        for row in csv.DictReader(handle, delimiter="\t"):
            tsv_expected.setdefault(row["bronze_table"], {})[
                row["bronze_column"]
            ] = _normalize_sql_type(row["bronze_type"])
    assert len(tsv_expected) == 22

    for table_name, expected_cols in tsv_expected.items():
        iceberg_tbl = pywriter.load_table("bronze", table_name)
        pa_schema = schema_to_pyarrow(iceberg_tbl.schema())
        actual_cols = {
            field.name: _normalize_sql_type(arrow_type_to_trino_name(field.type))
            for field in pa_schema
        }
        assert actual_cols == expected_cols, f"Schema mismatch on bronze.{table_name}"
        part_names = tuple(f.name for f in iceberg_tbl.spec().fields)
        if table_name == "fbref_target_scope":
            assert part_names == ()
        else:
            assert part_names == ("league", "season")

    # 2. Verify against tests/fixtures/bronze_schemas.json (all 22 FBref tables).
    bronze_json = json.loads(BRONZE_SCHEMAS_PATH.read_text(encoding="utf-8"))["tables"]
    fbref_json = {k: v["columns"] for k, v in bronze_json.items() if k.startswith("bronze.fbref_")}
    assert len(fbref_json) == 22
    for fqn, expected_raw in fbref_json.items():
        table_name = fqn.split(".", 1)[1]
        pa_schema = schema_to_pyarrow(pywriter.load_table("bronze", table_name).schema())
        actual_cols = {
            field.name: _normalize_sql_type(arrow_type_to_trino_name(field.type))
            for field in pa_schema
        }
        expected_norm = {
            col: _normalize_sql_type(typ) for col, typ in expected_raw.items()
        }
        assert actual_cols == expected_norm, f"bronze_schemas.json mismatch on {fqn}"

    # 3. Verify generic Bronze 3 tables + partition spec ("page_kind",).
    for table_name, expected_generic in GENERIC_TABLE_SCHEMAS.items():
        iceberg_tbl = pywriter.load_table("bronze", table_name)
        pa_schema = schema_to_pyarrow(iceberg_tbl.schema())
        actual_cols = {
            field.name: _normalize_sql_type(arrow_type_to_trino_name(field.type))
            for field in pa_schema
        }
        assert actual_cols == {
            col: _normalize_sql_type(typ) for col, typ in expected_generic.items()
        }
        assert tuple(f.name for f in iceberg_tbl.spec().fields) == ("page_kind",)


def test_generic_bronze_batch_promotion_idempotent_retry_and_neighbor_preservation(
    tmp_path: Path,
) -> None:
    pywriter, catalog_factory = _make_pywriter(tmp_path)
    writer = FBrefGenericBronzeWriter(pyiceberg_writer=pywriter)

    page_a = parse_page_document(
        """
        <table id="stats_standard">
          <thead><tr><th data-stat="player">Player</th></tr></thead>
          <tbody><tr><td data-stat="player"><a href="/en/players/1111aaaa/Alpha">Alpha</a></td></tr></tbody>
          <tfoot><tr><th data-stat="player">Total</th></tr></tfoot>
        </table>
        """,
        target_id="fbref:season:9:2025",
        page_kind="season",
    )
    page_b = parse_page_document(
        """
        <table id="sched_all">
          <thead><tr><th data-stat="home_team">Home</th></tr></thead>
          <tbody><tr><td data-stat="home_team">Arsenal</td></tr></tbody>
        </table>
        """,
        target_id="fbref:schedule:9:2025",
        page_kind="schedule",
    )
    neighbor_season = parse_page_document(
        """
        <table id="stats_standard">
          <thead><tr><th data-stat="player">Player</th></tr></thead>
          <tbody><tr><td data-stat="player">Neighbor</td></tr></tbody>
        </table>
        """,
        target_id="fbref:season:12:2025",
        page_kind="season",
    )

    items = [
        GenericPagePersistItem(
            page=page_a,
            canonical_url="https://fbref.com/en/comps/9/2025",
            run_id="run-1",
            staging_identity="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        ),
        GenericPagePersistItem(
            page=page_b,
            canonical_url="https://fbref.com/en/comps/9/2025/schedule",
            run_id="run-1",
            staging_identity="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        ),
    ]
    counts = writer.persist_pages(items)
    assert counts == [
        {"cells": 2, "tables": 1, "manifest": 1},
        {"cells": 1, "tables": 1, "manifest": 1},
    ]

    writer.persist_page(
        neighbor_season,
        canonical_url="https://fbref.com/en/comps/12/2025",
        run_id="run-neighbor",
        staging_identity="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
    )

    snaps_before = {
        tbl: _snapshot_id(pywriter, tbl)
        for tbl in (TABLE_CELLS_TABLE, TABLE_INVENTORY_TABLE, PAGE_MANIFEST_TABLE)
    }

    # Idempotent repeat with a new run_id creates 0 new Iceberg snapshots.
    retry_items = [replace(item, run_id="run-1-retry") for item in items]
    assert writer.persist_pages(retry_items) == counts
    snaps_after = {
        tbl: _snapshot_id(pywriter, tbl)
        for tbl in (TABLE_CELLS_TABLE, TABLE_INVENTORY_TABLE, PAGE_MANIFEST_TABLE)
    }
    assert snaps_after == snaps_before

    # Error-manifest persistence updates target_id's manifest via upsert_scope while
    # preserving neighbor_season in the same `page_kind="season"` partition.
    errored = replace(page_a, errors=("malformed table",))
    with pytest.raises(GenericPersistenceError, match="malformed table"):
        writer.persist_page(
            errored,
            canonical_url="https://fbref.com/en/comps/9/2025",
            run_id="run-error",
        )

    manifests = pywriter.scan_table("bronze", PAGE_MANIFEST_TABLE).to_pylist()
    by_target = {row["target_id"]: row for row in manifests}
    assert set(by_target) == {
        "fbref:season:9:2025",
        "fbref:schedule:9:2025",
        "fbref:season:12:2025",
    }
    assert by_target["fbref:season:9:2025"]["parse_status"] == "error"
    assert by_target["fbref:season:12:2025"]["parse_status"] == "success"
    cells = pywriter.scan_table("bronze", TABLE_CELLS_TABLE).to_pylist()
    assert len(cells) == 4
    _assert_zero_staging_tables(catalog_factory)


def test_generic_bronze_additive_is_total_schema_evolution_on_sql_catalog(
    tmp_path: Path,
) -> None:
    pywriter, _ = _make_pywriter(tmp_path)
    legacy_cells = {
        k: v for k, v in GENERIC_TABLE_SCHEMAS[TABLE_CELLS_TABLE].items() if k != "is_total"
    }
    pywriter.ensure_table(
        "bronze",
        TABLE_CELLS_TABLE,
        columns_map_to_arrow_schema(legacy_cells),
        partition_columns=("page_kind",),
    )

    writer = FBrefGenericBronzeWriter(pyiceberg_writer=pywriter)
    page = parse_page_document(
        """
        <table id="stats_standard">
          <thead><tr><th data-stat="squad">Squad</th></tr></thead>
          <tbody><tr><td data-stat="squad">Alpha</td></tr></tbody>
          <tfoot><tr><th data-stat="squad">Squad Total</th></tr></tfoot>
        </table>
        """,
        target_id="fbref:squad:1",
        page_kind="squad",
    )
    counts = writer.persist_page(
        page, canonical_url="https://fbref.com/en/squads/1", run_id="run-evolve"
    )
    assert counts == {"cells": 2, "tables": 1, "manifest": 1}
    rows = pywriter.scan_table("bronze", TABLE_CELLS_TABLE).to_pylist()
    assert sorted(row["is_total"] for row in rows) == [False, True]


def test_typed_match_cohort_golden_fixtures_idempotency_and_neighbor_preservation(
    tmp_path: Path,
) -> None:
    pywriter, catalog_factory = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    context = TypedSourceContext("9", "2025-2026")
    observed_at = datetime(2026, 8, 17, 16, 30, tzinfo=timezone.utc)

    parsed_0701 = parse_match_html(
        gzip.decompress(MATCH_0701.read_bytes()),
        match_id="0701e218",
        context=context,
    )
    parsed_0701.source_observed_at = observed_at

    parsed_643d = parse_match_html(
        gzip.decompress(MATCH_643D.read_bytes()),
        match_id="643d26fd",
        context=context,
    )
    parsed_643d.source_observed_at = observed_at

    batch = [
        TypedMatchPersistItem(
            parsed=parsed_0701,
            match_id="0701e218",
            context=context,
            run_id="run-batch-1",
            target_identity="lr-0701",
        ),
        TypedMatchPersistItem(
            parsed=parsed_643d,
            match_id="643d26fd",
            context=context,
            run_id="run-batch-1",
            target_identity="lr-643d",
        ),
    ]
    first_counts = writer.persist_matches(batch)
    assert len(first_counts) == 2
    assert first_counts[0]["match_player_stats"] > 0
    assert first_counts[1]["match_meta"] == 1

    # Capture snapshot IDs across all written match tables + availability.
    written_tables = [
        name
        for _ns, name in catalog_factory().list_tables("bronze")
    ]
    assert MATCH_AVAILABILITY_TABLE in written_tables
    snaps_before = {tbl: _snapshot_id(pywriter, tbl) for tbl in written_tables}

    # Idempotent repeat of the exact same 2-match cohort produces 0 new snapshots.
    retry_batch = [
        replace(item, run_id="run-batch-1-retry") for item in batch
    ]
    second_counts = writer.persist_matches(retry_batch)
    assert second_counts == first_counts
    snaps_after = {tbl: _snapshot_id(pywriter, tbl) for tbl in written_tables}
    assert snaps_after == snaps_before

    # Now update ONLY 0701e218 with one subset dataset (`lineups` cleared to EMPTY,
    # `match_meta` omitted as dataset_not_requested).
    # Verify:
    # 1) 643d26fd (neighbor match in same ENG-Premier League / 2025 partition) is untouched!
    # 2) 0701e218's unrequested `match_meta` availability row in fbref_dataset_availability
    #    is preserved via upsert_scope, while `lineups` updates to `empty`!
    partial_update = MatchParseResult(
        parser_version="test",
        parsed_at="2026-08-18T00:00:00+00:00",
        status=DatasetStatus.AVAILABLE,
        datasets={
            "lineups": DatasetParseResult("lineups", DatasetStatus.EMPTY, reason="lineup_cleared"),
            "match_meta": DatasetParseResult(
                "match_meta",
                DatasetStatus.NOT_APPLICABLE,
                reason="dataset_not_requested",
            ),
        },
        source_observed_at=observed_at,
    )
    writer.persist_match(
        partial_update,
        match_id="0701e218",
        context=context,
        run_id="run-partial",
        target_identity="lr-0701-partial",
    )

    lineup_rows = pywriter.scan_table("bronze", "fbref_lineups").to_pylist()
    assert {row["match_id"] for row in lineup_rows} == {"643d26fd"}

    meta_rows = pywriter.scan_table("bronze", "fbref_match_meta").to_pylist()
    assert {row["match_id"] for row in meta_rows} == {"0701e218", "643d26fd"}

    avail_0701 = {
        row["dataset"]: row
        for row in pywriter.scan_table(
            "bronze", MATCH_AVAILABILITY_TABLE, row_filter={"match_id": "0701e218"}
        ).to_pylist()
    }
    assert avail_0701["lineups"]["availability"] == "empty"
    assert avail_0701["lineups"]["reason"] == "lineup_cleared"
    assert avail_0701["match_meta"]["availability"] == "available"
    _assert_zero_staging_tables(catalog_factory)


def test_schedule_and_season_stats_isolate_same_year_seasons_and_purge_legacy_nulls(
    tmp_path: Path,
) -> None:
    """Split-year '2025-2026' and calendar '2025' both project season=2025 BIGINT (#2712 §3)."""

    pywriter, catalog_factory = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    ctx_split = TypedSourceContext("9", "2025-2026")
    ctx_calendar = TypedSourceContext("9", "2025")

    sched_html_a = """
    <html><body><table id="sched_all">
      <thead><tr><th data-stat="date">Date</th><th data-stat="home_team">Home</th>
        <th data-stat="away_team">Away</th><th data-stat="match_report">Match Report</th></tr></thead>
      <tbody><tr><td data-stat="date">2025-08-16</td><td data-stat="home_team">Arsenal</td>
        <td data-stat="away_team">Chelsea</td>
        <td data-stat="match_report"><a href="/en/matches/11111111/m">Match Report</a></td></tr></tbody>
    </table></body></html>
    """
    sched_html_b = sched_html_a.replace("Arsenal", "Liverpool").replace("11111111", "22222222")

    parsed_split = parse_schedule_html(sched_html_a, context=ctx_split)
    parsed_cal = parse_schedule_html(sched_html_b, context=ctx_calendar)
    assert writer.persist_schedule(
        parsed_split, context=ctx_split, run_id="r1", target_identity="t1"
    ) == {"schedule": 1}
    assert writer.persist_schedule(
        parsed_cal, context=ctx_calendar, run_id="r2", target_identity="t2"
    ) == {"schedule": 1}

    # Inject a pre-source-ID legacy row (source_competition_id=None, source_season_id=None)
    # in the same (league='ENG-Premier League', season=2025) partition.
    pywriter.commit_batch(
        [
            {
                "league": "ENG-Premier League",
                "season": 2025,
                "home": "LegacyRow",
                "away": "Old",
                "source_competition_id": None,
                "source_season_id": None,
                "_source": "fbref",
                "_entity_type": "schedule",
                "_ingested_at": datetime(2026, 1, 1),
                "_batch_id": "legacy",
            }
        ],
        WriteSpec(
            database="bronze",
            table="fbref_schedule",
            mode="append",
            natural_key=(),
            scope_filter={},
            source="fbref",
        ),
    )

    # Re-persisting ctx_split purges the legacy null-ID row, updates '2025-2026',
    # and preserves neighbor '2025' (sharing season=2025 BIGINT)!
    writer.persist_schedule(
        parsed_split, context=ctx_split, run_id="r3", target_identity="t1"
    )
    rows = pywriter.scan_table("bronze", "fbref_schedule").to_pylist()
    assert {(r["source_season_id"], r["home"]) for r in rows} == {
        ("2025-2026", "Arsenal"),
        ("2025", "Liverpool"),
    }

    # Repeating ctx_split with identical rows creates 0 new snapshots.
    snap_before = _snapshot_id(pywriter, "fbref_schedule")
    writer.persist_schedule(
        parsed_split, context=ctx_split, run_id="r4", target_identity="t1"
    )
    assert _snapshot_id(pywriter, "fbref_schedule") == snap_before

    # Clearing ctx_split leaves neighbor ctx_calendar untouched.
    writer.persist_schedule(
        DatasetParseResult("schedule", DatasetStatus.EMPTY),
        context=ctx_split,
        run_id="r5",
        target_identity="t1",
    )
    remaining = pywriter.scan_table("bronze", "fbref_schedule").to_pylist()
    assert [(r["source_season_id"], r["home"]) for r in remaining] == [
        ("2025", "Liverpool")
    ]
    _assert_zero_staging_tables(catalog_factory)


def test_squad_roster_and_standings_golden_fixtures_null_editions_and_neighbors(
    tmp_path: Path,
) -> None:
    pywriter, catalog_factory = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)

    # 1. Real Atlas 2009-2010 squad roster fixture (34 rows).
    atlas_html = gzip.decompress(ATLAS_SQUAD.read_bytes())
    roster, season = parse_squad_roster_html(
        atlas_html,
        canonical_url="https://fbref.com/en/squads/7c76bc53/2009-2010/c31/Atlas-Stats-Liga-MX",
        squad_id="7c76bc53",
    )
    assert writer.persist_table_snapshot(
        roster,
        source_target_id="fbref:squad:7c76bc53:atlas",
        season_id=season,
        context=None,
        run_id="run-atlas",
    ) == {"squad_roster": 34}

    snap_roster = _snapshot_id(pywriter, SQUAD_ROSTER_TABLE)
    assert writer.persist_table_snapshot(
        roster,
        source_target_id="fbref:squad:7c76bc53:atlas",
        season_id=season,
        context=None,
        run_id="run-atlas-retry",
    ) == {"squad_roster": 34}
    assert _snapshot_id(pywriter, SQUAD_ROSTER_TABLE) == snap_roster

    # 2. Same source_target_id with undated (season_id=None) combined roster (league=None)
    #    and opaque season ("apertura-2025", season=None BIGINT) — none overwrite 2009-2010!
    undated_html = (
        '<table id="stats_standard_combined"><thead><tr><th data-stat="player">Player</th></tr></thead>'
        '<tbody><tr><th scope="row" data-stat="player"><a href="/en/players/11112222/x">Undated One</a></th></tr></tbody></table>'
    )
    undated_parsed, undated_season = parse_squad_roster_html(
        undated_html,
        canonical_url="https://fbref.com/en/squads/7c76bc53/Atlas-Stats",
        squad_id="7c76bc53",
    )
    assert undated_season is None
    assert writer.persist_table_snapshot(
        undated_parsed,
        source_target_id="fbref:squad:7c76bc53:atlas",
        season_id=None,
        context=None,
        run_id="run-undated-1",
    ) == {"squad_roster": 1}

    undated_two, _ = parse_squad_roster_html(
        undated_html.replace("Undated One", "Undated Two"),
        canonical_url="https://fbref.com/en/squads/7c76bc53/Atlas-Stats",
        squad_id="7c76bc53",
    )
    assert writer.persist_table_snapshot(
        undated_two,
        source_target_id="fbref:squad:7c76bc53:atlas",
        season_id=None,
        context=None,
        run_id="run-undated-2",
    ) == {"squad_roster": 1}

    all_rosters = pywriter.scan_table("bronze", SQUAD_ROSTER_TABLE).to_pylist()
    assert len(all_rosters) == 35
    null_editions = [r for r in all_rosters if r["source_season_id"] is None]
    assert [r["player"] for r in null_editions] == ["Undated Two"]
    assert null_editions[0]["league"] is None
    assert null_editions[0]["season"] is None

    # Clear ONLY the undated edition; the 34 rows of 2009-2010 stay intact.
    empty_undated = DatasetParseResult("squad_roster", DatasetStatus.EMPTY)
    assert writer.persist_table_snapshot(
        empty_undated,
        source_target_id="fbref:squad:7c76bc53:atlas",
        season_id=None,
        context=None,
        run_id="run-undated-clear",
    ) == {"squad_roster": 0}
    assert pywriter.scan_table("bronze", SQUAD_ROSTER_TABLE).num_rows == 34

    # 3. Real Indian Super League standings fixture (13 teams) + standalone neighbor target.
    india_html = gzip.decompress(INDIA_SEASON.read_bytes())
    india_ctx = TypedSourceContext("82", "2026-2027")
    india_parsed = parse_season_stats_html(
        india_html,
        context=india_ctx,
        stat_route="standard",
        include_standings=True,
        canonical_url="https://fbref.com/en/comps/82/Indian-Super-League-Stats",
    )
    assert writer.persist_season_stats(
        {"standings": india_parsed["standings"]},
        context=india_ctx,
        run_id="run-india-overview",
        target_identity="lr-india-1",
        source_target_id="fbref:season:82:2026-2027",
    ) == {"standings": 13}

    standalone_html = (
        '<table id="results2026-2027821_overall"><thead><tr><th data-stat="team">Team</th></tr></thead>'
        '<tbody><tr><td data-stat="team"><a href="/en/squads/6f0be699/Chennaiyin">Chennaiyin</a></td>'
        '<td data-stat="rank">1</td></tr></tbody></table>'
    )
    assert writer.persist_season_stats(
        {"standings": parse_standings_html(standalone_html)},
        context=india_ctx,
        run_id="run-india-standalone",
        target_identity="lr-india-2",
        source_target_id="fbref:standings:82:2026-2027",
    ) == {"standings": 1}

    assert pywriter.scan_table("bronze", "fbref_standings").num_rows == 14
    _assert_zero_staging_tables(catalog_factory)


def test_publication_scope_export_validation_readiness_and_pipeline_from_env_wiring(
    tmp_path: Path, monkeypatch
) -> None:
    pywriter, catalog_factory = _make_pywriter(tmp_path)
    run_1 = "11111111-1111-4111-8111-111111111111"
    run_2 = "22222222-2222-4222-8222-222222222222"

    scope_rows = [
        {
            "source_competition_id": "9",
            "source_season_id": "2025-2026",
            "canonical_season_id": "2025-2026",
            "scope_kind": "canonical",
            "competition_name": "Premier League",
            "gender": "male",
            "competition_crawl_state": "active",
            "competition_lifecycle_state": "present",
            "competition_present": True,
            "season_label": "2025-2026",
            "season_is_current": True,
            "season_lifecycle_state": "present",
            "season_present": True,
            "direct_match_only": False,
            "eligible_male": True,
        },
        {
            "source_competition_id": "189",
            "source_season_id": "2025-2026",
            "canonical_season_id": "2025-2026",
            "scope_kind": "canonical",
            "competition_name": "WSL",
            "gender": "female",
            "competition_crawl_state": "skipped",
            "competition_lifecycle_state": "present",
            "competition_present": True,
            "season_label": "2025-2026",
            "season_is_current": True,
            "season_lifecycle_state": "present",
            "season_present": True,
            "direct_match_only": False,
            "eligible_male": False,
        },
    ]

    active_run_id = run_1
    control = SimpleNamespace(
        get_run=lambda _rid: {
            "status": "succeeded",
            "metadata": {"execution_mode": "publishing", "publication_eligible": True},
        },
        guard_publication_lock=MagicMock(),
        list_publication_scope=lambda **_kw: list(scope_rows),
    )
    control.guard_publication_lock.return_value.__enter__.return_value = None
    control.guard_publication_lock.return_value.__exit__.return_value = False

    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", lambda: control)
    monkeypatch.setattr(fbref_pipeline_tasks, "_pyiceberg_bronze_writer", lambda: pywriter)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_control_run_id",
        lambda **_kw: active_run_id,
    )

    first = fbref_pipeline_tasks.export_fbref_publication_scope(
        airflow_run_id="run-1", dag_id="dag_ingest_fbref"
    )
    assert first["idempotent"] is False
    assert first["rows"] == 2
    assert first["eligible_male_rows"] == 1

    snap_1 = _snapshot_id(pywriter, "fbref_target_scope")
    repeated = fbref_pipeline_tasks.export_fbref_publication_scope(
        airflow_run_id="run-1", dag_id="dag_ingest_fbref"
    )
    assert repeated["idempotent"] is True
    assert _snapshot_id(pywriter, "fbref_target_scope") == snap_1

    # Mutating scope rows for the same immutable control_run_id fails closed.
    scope_rows[0] = {**scope_rows[0], "competition_name": "Mutated Name"}
    with pytest.raises(RuntimeError, match="generation is immutable"):
        fbref_pipeline_tasks.export_fbref_publication_scope(
            airflow_run_id="run-1", dag_id="dag_ingest_fbref"
        )

    # Exporting a second control_run_id preserves run_1's rows alongside run_2.
    active_run_id = run_2
    second = fbref_pipeline_tasks.export_fbref_publication_scope(
        airflow_run_id="run-2", dag_id="dag_ingest_fbref"
    )
    assert second["idempotent"] is False
    assert pywriter.scan_table("bronze", "fbref_target_scope").num_rows == 4

    validated_1 = fbref_pipeline_tasks.validate_fbref_publication_scope(
        control_run_id=run_1
    )
    assert validated_1 == {
        "control_run_id": run_1,
        "rows": 2,
        "eligible_male_rows": 1,
        "scope_hash": first["scope_hash"],
        "status": "ready",
    }

    readiness = fbref_pipeline_tasks._check_iceberg_catalog_readiness(pywriter)
    assert readiness == {
        "status": "passed",
        "catalog": "pyiceberg",
        "namespace": "bronze",
    }

    # Verify FBrefPipeline.from_env()-style positional TrinoTableManager() injection
    # binds PyIcebergBronzeWriter and never touches Trino.
    unused_trino_mgr = tm_mod.TrinoTableManager()
    gen_from_env = FBrefGenericBronzeWriter(
        unused_trino_mgr, catalog_factory=catalog_factory
    )
    typ_from_env = FBrefTypedBronzeAdapter(
        FBrefTypedBronzeWriter(unused_trino_mgr, catalog_factory=catalog_factory)
    )
    assert gen_from_env.manager is None
    assert typ_from_env.writer.manager is None
    gen_from_env.persist_page(
        parse_page_document(
            '<table id="t"><tr><th data-stat="x">X</th></tr><tr><td data-stat="x">1</td></tr></table>',
            target_id="fbref:season:9:from-env",
            page_kind="season",
        ),
        canonical_url="https://fbref.com/en/comps/9/from-env",
        run_id="run-from-env",
    )
    _assert_zero_staging_tables(catalog_factory)


def test_pyiceberg_errors_wrap_into_oserror_for_sealed_pipeline_infra_fencing(
    tmp_path: Path, monkeypatch
) -> None:
    """Lakekeeper/PyIceberg CommitFailedException must classify as infra in pipeline.py."""

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefGenericBronzeWriter(pyiceberg_writer=pywriter)
    writer.ensure_tables()

    def _boom(*_args, **_kwargs):
        raise CommitFailedException("simulated Lakekeeper commit conflict")

    monkeypatch.setattr(pywriter, "commit_batch", _boom)
    page = parse_page_document(
        '<table id="t"><tr><th data-stat="x">X</th></tr><tr><td data-stat="x">1</td></tr></table>',
        target_id="fbref:season:9:conflict",
        page_kind="season",
    )
    with pytest.raises(FBrefIcebergIOError) as exc_info:
        writer.persist_page(
            page,
            canonical_url="https://fbref.com/en/comps/9/conflict",
            run_id="run-conflict",
        )
    assert isinstance(exc_info.value, OSError)
    assert isinstance(exc_info.value.__cause__, CommitFailedException)
    assert _is_infrastructure_failure(exc_info.value) is True


def test_all_silver_season_routes_write_readback_and_idempotently_skip_on_sql_catalog(
    tmp_path: Path,
) -> None:
    """Exercise all 5 Silver (#2712) season routes (9 tables) through SqlCatalog Parquet I/O."""

    pywriter, catalog_factory = _make_pywriter(tmp_path)
    adapter = FBrefTypedBronzeAdapter(
        FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    )
    context = TypedSourceContext("9", "2025-2026")
    neighbor_ctx = TypedSourceContext("9", "2025")

    route_html_map = {
        "standard": ("stats_squads_standard_for", "stats_standard"),
        "shooting": ("stats_squads_shooting_for", "stats_shooting"),
        "playingtime": ("stats_squads_playing_time_for", "stats_playing_time"),
        "misc": ("stats_squads_misc_for", "stats_misc"),
        "keepers": (None, "stats_keeper"),
    }
    expected_tables: list[str] = []

    for route, (team_table_id, player_table_id) in route_html_map.items():
        team_block = (
            f"""
            <table id="{team_table_id}">
              <thead><tr><th>Squad</th><th># Pl</th></tr></thead>
              <tbody><tr>
                <th data-stat="team"><a href="/en/squads/18bb7c10/Arsenal">Arsenal</a></th>
                <td data-stat="players_used">24</td>
              </tr></tbody>
            </table>
            """
            if team_table_id
            else ""
        )
        html = f"""
        <html><body>
        {team_block}
        <!--
        <table id="{player_table_id}">
          <thead><tr><th>Player</th><th>Squad</th></tr></thead>
          <tbody><tr>
            <th data-stat="player"><a href="/en/players/22222222/Bukayo-Saka">Bukayo Saka</a></th>
            <td data-stat="team">Arsenal</td>
          </tr></tbody>
        </table>
        -->
        </body></html>
        """
        _parsed, counts = adapter.ingest_season_stats_html(
            html,
            context=context,
            stat_route=route,
            run_id=f"run-{route}-1",
            target_identity=f"fbref:season_stats:9:2025-2026:{route}",
        )
        assert all(v == 1 for v in counts.values())
        # Write calendar-year neighbor in same (league='ENG-Premier League', season=2025) partition.
        adapter.ingest_season_stats_html(
            html,
            context=neighbor_ctx,
            stat_route=route,
            run_id=f"run-{route}-neighbor",
            target_identity=f"fbref:season_stats:9:2025:{route}",
        )
        for dataset in counts:
            table_name = f"fbref_{dataset}"
            expected_tables.append(table_name)
            snap_before = _snapshot_id(pywriter, table_name)
            assert snap_before is not None

        # Idempotent replay of 2025-2026 creates 0 new snapshots and preserves 2025 neighbor.
        snaps_before = {
            f"fbref_{dataset}": _snapshot_id(pywriter, f"fbref_{dataset}")
            for dataset in counts
        }
        adapter.ingest_season_stats_html(
            html,
            context=context,
            stat_route=route,
            run_id=f"run-{route}-replay",
            target_identity=f"fbref:season_stats:9:2025-2026:{route}",
        )
        for dataset in counts:
            table_name = f"fbref_{dataset}"
            assert _snapshot_id(pywriter, table_name) == snaps_before[table_name]
            rows = pywriter.scan_table("bronze", table_name).to_pylist()
            assert sorted(r["source_season_id"] for r in rows) == ["2025", "2025-2026"]

    assert len(expected_tables) == 9
    _assert_zero_staging_tables(catalog_factory)


def test_new_match_availability_append_never_triggers_unfiltered_full_table_scan(
    tmp_path: Path, monkeypatch
) -> None:
    """Appending new matches must use scoped match_id probe + natural_key=() append (0 full-table scans)."""

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    ctx = TypedSourceContext("9", "2025-2026")

    # Seed first match so bronze.fbref_dataset_availability exists with data files.
    first_item = TypedMatchPersistItem(
        parsed=MatchParseResult(
            parser_version="test",
            parsed_at="2026-08-08T00:00:00+00:00",
            status=DatasetStatus.AVAILABLE,
            datasets={
                "match_events": DatasetParseResult("match_events", DatasetStatus.EMPTY),
            },
        ),
        match_id="m0000001",
        context=ctx,
        run_id="run-1",
        target_identity="fbref:match:m0000001",
    )
    writer.persist_matches([first_item])

    # Spy on table.scan(...) for fbref_dataset_availability: every scan MUST carry a non-AlwaysTrue row_filter.
    orig_load_table = pywriter.load_table

    def _guarded_load_table(database: str, table: str):
        tbl = orig_load_table(database, table)
        if table == MATCH_AVAILABILITY_TABLE:
            orig_scan = tbl.scan

            def _checked_scan(*args, **kwargs):
                row_filter = kwargs.get("row_filter")
                assert row_filter is not None, (
                    "Unfiltered full-table scan on fbref_dataset_availability!"
                )
                return orig_scan(*args, **kwargs)

            monkeypatch.setattr(tbl, "scan", _checked_scan)
        return tbl

    monkeypatch.setattr(pywriter, "load_table", _guarded_load_table)

    second_item = TypedMatchPersistItem(
        parsed=MatchParseResult(
            parser_version="test",
            parsed_at="2026-08-08T01:00:00+00:00",
            status=DatasetStatus.AVAILABLE,
            datasets={
                "match_events": DatasetParseResult("match_events", DatasetStatus.EMPTY),
            },
        ),
        match_id="m0000002",
        context=ctx,
        run_id="run-2",
        target_identity="fbref:match:m0000002",
    )
    writer.persist_matches([second_item])
    assert pywriter.scan_table(
        "bronze", MATCH_AVAILABILITY_TABLE, row_filter={"match_id": "m0000002"}
    ).num_rows == 1


def _partition_data_files(
    pywriter: PyIcebergBronzeWriter, table: str, row_filter
) -> set[str]:
    tbl = pywriter.load_table("bronze", table)
    return {
        task.file.file_path
        for task in tbl.scan(row_filter=row_filter).plan_files()
    }


def _spy_plan_files(monkeypatch, pywriter: PyIcebergBronzeWriter, watched_tables: set[str]):
    """Record every `row_filter` and planned file path on watched Iceberg tables."""

    records: list[tuple[str, object, set[str]]] = []
    orig_load_table = pywriter.load_table

    def _guarded_load_table(database: str, table: str):
        tbl = orig_load_table(database, table)
        if table in watched_tables:
            orig_scan = tbl.scan

            def _checked_scan(*args, **kwargs):
                row_filter = kwargs.get("row_filter")
                scan = orig_scan(*args, **kwargs)
                orig_plan = scan.plan_files

                def _recorded_plan():
                    tasks = list(orig_plan())
                    records.append(
                        (table, row_filter, {t.file.file_path for t in tasks})
                    )
                    return tasks

                monkeypatch.setattr(scan, "plan_files", _recorded_plan)
                return scan

            monkeypatch.setattr(tbl, "scan", _checked_scan)
        return tbl

    monkeypatch.setattr(pywriter, "load_table", _guarded_load_table)
    return records


def test_match_repromotion_prunes_by_league_and_season_on_sql_catalog(
    tmp_path: Path, monkeypatch
) -> None:
    """Re-promoting matches (single & multi-partition batch) never plans other partitions."""

    from pyiceberg.expressions import And, EqualTo

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    ctx_ita = TypedSourceContext("11", "2026", competition_name="ITA-Serie A")
    ctx_eng = TypedSourceContext("9", "2025-2026")

    def _match(mid: str, ctx: TypedSourceContext, player: str, status: DatasetStatus = DatasetStatus.EMPTY):
        return TypedMatchPersistItem(
            parsed=MatchParseResult(
                parser_version="test",
                parsed_at="2026-08-08T00:00:00+00:00",
                status=DatasetStatus.AVAILABLE,
                datasets={
                    "lineups": DatasetParseResult(
                        "lineups",
                        DatasetStatus.AVAILABLE,
                        frame=pd.DataFrame(
                            [{"match_id": mid, "player": player, "team": "T"}]
                        ),
                    ),
                    "match_events": DatasetParseResult("match_events", status),
                },
            ),
            match_id=mid,
            context=ctx,
            run_id=f"run-{mid}-{player}",
            target_identity=f"fbref:match:{mid}",
        )

    writer.persist_matches(
        [
            _match("m_ita_1", ctx_ita, "Alpha"),
            _match("m_ita_2", ctx_ita, "Beta"),
            _match("m_eng_1", ctx_eng, "Gamma"),
        ]
    )
    ita_lineup_files = _partition_data_files(
        pywriter,
        "fbref_lineups",
        And(EqualTo("league", ctx_ita.league), EqualTo("season", ctx_ita.season)),
    )
    eng_lineup_files = _partition_data_files(
        pywriter,
        "fbref_lineups",
        And(EqualTo("league", ctx_eng.league), EqualTo("season", ctx_eng.season)),
    )
    eng_avail_files = _partition_data_files(
        pywriter,
        MATCH_AVAILABILITY_TABLE,
        And(EqualTo("league", ctx_eng.league), EqualTo("season", ctx_eng.season)),
    )
    assert ita_lineup_files and eng_lineup_files and eng_avail_files
    assert ita_lineup_files.isdisjoint(eng_lineup_files)

    watched = {"fbref_lineups", MATCH_AVAILABILITY_TABLE}
    records = _spy_plan_files(monkeypatch, pywriter, watched)

    # 1. Single-partition re-promotion must never touch ENG-Premier League files.
    writer.persist_matches([_match("m_ita_1", ctx_ita, "AlphaUpdated", DatasetStatus.EMPTY)])
    assert records
    for table, row_filter, files in records:
        text = str(row_filter)
        assert "league" in text and "season" in text, f"Missing partition predicate on {table}: {text}"
        if table == "fbref_lineups":
            assert files.isdisjoint(eng_lineup_files), f"Touched ENG lineup files: {files & eng_lineup_files}"
        else:
            assert files.isdisjoint(eng_avail_files), f"Touched ENG availability files: {files & eng_avail_files}"

    # 2. Multi-partition batch re-promotion groups scans by exact (league, season) without cross-product.
    records.clear()
    writer.persist_matches(
        [
            _match("m_ita_1", ctx_ita, "AlphaV3", DatasetStatus.EMPTY),
            _match("m_eng_1", ctx_eng, "GammaV2", DatasetStatus.EMPTY),
        ]
    )
    assert records
    for table, row_filter, files in records:
        text = str(row_filter)
        assert "league" in text and "season" in text, f"Missing partition predicate on {table}: {text}"
        # Every scan belongs to strictly one partition.
        assert not (
            ctx_ita.league in text and ctx_eng.league in text
        ), f"Cross-partition scan on {table}: {text}"
        if table == "fbref_lineups" and ctx_ita.league in text:
            assert files.isdisjoint(eng_lineup_files)
        if table == "fbref_lineups" and ctx_eng.league in text:
            assert files.isdisjoint(ita_lineup_files)

    # Neighbor m_ita_2 and updated rows in both partitions remain intact.
    all_lineups = {
        (r["league"], r["season"], r["match_id"], r["player"])
        for r in pywriter.scan_table("bronze", "fbref_lineups").to_pylist()
    }
    assert all_lineups == {
        (ctx_ita.league, ctx_ita.season, "m_ita_1", "AlphaV3"),
        (ctx_ita.league, ctx_ita.season, "m_ita_2", "Beta"),
        (ctx_eng.league, ctx_eng.season, "m_eng_1", "GammaV2"),
    }


def test_squad_roster_prunes_by_season_and_preserves_multileague_and_null_league_rows(
    tmp_path: Path, monkeypatch
) -> None:
    """`fbref_squad_roster` (context=None) prunes by `season` only, preserving multi-league & NULL-league rows."""

    from pyiceberg.expressions import EqualTo

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)

    def _roster_result(season_id: str, rows: list[dict[str, object]]) -> DatasetParseResult:
        return DatasetParseResult(
            dataset="squad_roster",
            status=DatasetStatus.AVAILABLE,
            frame=pd.DataFrame(
                [
                    {
                        "source_table_id": "stats_standard_9",
                        "source_table_caption": "Standard Stats",
                        "source_row_index": idx,
                        "source_competition_id": r["comp_id"],
                        "source_season_id": season_id,
                        "squad_id": "aaa00001",
                        "player_id": r["player_id"],
                        "player": r["player"],
                        "nationality": None,
                        "position": "MF",
                        "age": "24",
                        "shirtnumber": None,
                        "games": pd.array([10], dtype="Int64")[0],
                        "games_starts": pd.array([8], dtype="Int64")[0],
                        "minutes": pd.array([720], dtype="Int64")[0],
                    }
                    for idx, r in enumerate(rows)
                ]
            ),
        )

    # Seed season 2023-2024 (2023) and season 2024-2025 (2024) with a multi-league + NULL-league squad.
    writer.persist_table_snapshot(
        _roster_result("2023-2024", [{"comp_id": "9", "player_id": "p_old", "player": "Old"}]),
        source_target_id="fbref:squad:aaa:2324",
        season_id="2023-2024",
        context=None,
        run_id="r-2324",
    )
    writer.persist_table_snapshot(
        _roster_result("2024-2025", [{"comp_id": "9", "player_id": "p_sib", "player": "Sibling"}]),
        source_target_id="fbref:squad:bbb:2425",
        season_id="2024-2025",
        context=None,
        run_id="r-2425-sib",
    )
    writer.persist_table_snapshot(
        _roster_result(
            "2024-2025",
            [
                {"comp_id": "9", "player_id": "p1", "player": "LeagueOne"},
                {"comp_id": "8", "player_id": "p2", "player": "EuroOne"},
                {"comp_id": None, "player_id": "p3", "player": "DomesticCupNullLeague"},
            ],
        ),
        source_target_id="fbref:squad:aaa:2425",
        season_id="2024-2025",
        context=None,
        run_id="r-2425-a1",
    )

    files_2023 = _partition_data_files(pywriter, SQUAD_ROSTER_TABLE, EqualTo("season", 2023))
    assert files_2023

    records = _spy_plan_files(monkeypatch, pywriter, {SQUAD_ROSTER_TABLE})

    # Update squad in 2024-2025 (multi-league + NULL league).
    writer.persist_table_snapshot(
        _roster_result(
            "2024-2025",
            [
                {"comp_id": "9", "player_id": "p1", "player": "LeagueUpdated"},
                {"comp_id": "8", "player_id": "p2", "player": "EuroOne"},
                {"comp_id": None, "player_id": "p3", "player": "DomesticCupNullLeague"},
            ],
        ),
        source_target_id="fbref:squad:aaa:2425",
        season_id="2024-2025",
        context=None,
        run_id="r-2425-a2",
    )
    assert records
    for _table, row_filter, files in records:
        text = str(row_filter)
        assert "season" in text and "league" not in text, f"Unexpected squad filter: {text}"
        assert files.isdisjoint(files_2023), f"Planned 2023-2024 files: {files & files_2023}"

    # Clear squad in 2024-2025 must also prune by season=2024 only.
    records.clear()
    writer.persist_table_snapshot(
        DatasetParseResult("squad_roster", DatasetStatus.EMPTY),
        source_target_id="fbref:squad:aaa:2425",
        season_id="2024-2025",
        context=None,
        run_id="r-2425-clear",
    )
    assert records
    for _table, row_filter, files in records:
        text = str(row_filter)
        assert "season" in text and "league" not in text, f"Unexpected squad clear filter: {text}"
        assert files.isdisjoint(files_2023)

    remaining = {
        (r["source_target_id"], r["season"], r["league"], r["player"])
        for r in pywriter.scan_table("bronze", SQUAD_ROSTER_TABLE).to_pylist()
    }
    assert remaining == {
        ("fbref:squad:aaa:2324", 2023, "ENG-Premier League", "Old"),
        ("fbref:squad:bbb:2425", 2024, "ENG-Premier League", "Sibling"),
    }


def test_standings_schedule_and_season_stats_prune_partitions_and_handle_opaque_season(
    tmp_path: Path, monkeypatch
) -> None:
    """`replace_scope` for standings/schedule/season_stats prunes by `(league, season)` and handles `season=None`."""

    from pyiceberg.expressions import And, EqualTo

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    ctx_eng = TypedSourceContext("9", "2025-2026")
    ctx_esp = TypedSourceContext("12", "2024-2025")
    ctx_cal = TypedSourceContext("9", "2025")
    ctx_opaque = TypedSourceContext("999", "opaque-edition", competition_name="Opaque Cup")
    assert ctx_opaque.season is None

    # 1. Schedule: seed two partitions + same-year calendar neighbor + opaque season.
    def _sched(ctx: TypedSourceContext, home: str) -> DatasetParseResult:
        return DatasetParseResult(
            dataset="schedule",
            status=DatasetStatus.AVAILABLE,
            frame=pd.DataFrame([{"home": home, "away": "Away"}]),
        )

    writer.persist_schedule(_sched(ctx_eng, "Arsenal"), context=ctx_eng, run_id="s1", target_identity="t1")
    writer.persist_schedule(_sched(ctx_cal, "ArsenalCal"), context=ctx_cal, run_id="s2", target_identity="t2")
    writer.persist_schedule(_sched(ctx_esp, "Barcelona"), context=ctx_esp, run_id="s3", target_identity="t3")
    writer.persist_schedule(_sched(ctx_opaque, "OpaqueFC"), context=ctx_opaque, run_id="s4", target_identity="t4")

    esp_sched_files = _partition_data_files(
        pywriter,
        "fbref_schedule",
        And(EqualTo("league", ctx_esp.league), EqualTo("season", ctx_esp.season)),
    )
    records = _spy_plan_files(monkeypatch, pywriter, {"fbref_schedule"})
    writer.persist_schedule(_sched(ctx_eng, "ArsenalV2"), context=ctx_eng, run_id="s5", target_identity="t1")
    assert records
    saw_source_season = False
    for _table, row_filter, files in records:
        text = str(row_filter)
        assert "name='league'" in text and "name='season'" in text
        if "name='source_season_id'" in text:
            saw_source_season = True
        assert files.isdisjoint(esp_sched_files)
    assert saw_source_season

    # Opaque edition succeeds without None in scope_filter.
    records.clear()
    writer.persist_schedule(_sched(ctx_opaque, "OpaqueFCV2"), context=ctx_opaque, run_id="s6", target_identity="t4")
    assert records
    for _table, row_filter, _files in records:
        text = str(row_filter)
        assert "name='league'" in text and "name='source_season_id'" in text
        assert "name='season'" not in text and "None" not in text

    sched_rows = {
        (r["source_competition_id"], r["source_season_id"], r["home"])
        for r in pywriter.scan_table("bronze", "fbref_schedule").to_pylist()
    }
    assert sched_rows == {
        ("9", "2025-2026", "ArsenalV2"),
        ("9", "2025", "ArsenalCal"),
        ("12", "2024-2025", "Barcelona"),
        ("999", "opaque-edition", "OpaqueFCV2"),
    }

    # 2. Standings & season_stats prune by (league, season).
    def _standings(comp_id: str, season_id: str, league: str, season: int, team: str) -> DatasetParseResult:
        return DatasetParseResult(
            dataset="standings",
            status=DatasetStatus.AVAILABLE,
            frame=pd.DataFrame(
                [
                    {
                        "source_table_id": f"results{comp_id}_overall",
                        "source_table_caption": "Table",
                        "source_row_index": 0,
                        "source_competition_id": comp_id,
                        "source_season_id": season_id,
                        "league": league,
                        "season": season,
                        "team": team,
                        "team_id": team,
                        "rank": 1,
                        "games": 10,
                        "wins": 7,
                        "ties": 2,
                        "losses": 1,
                        "goals_for": 20,
                        "goals_against": 8,
                        "goal_diff": 12,
                        "points": 23,
                        "points_avg": 2.3,
                        "xg_for": 19.0,
                        "xg_against": 9.0,
                        "xg_diff": 10.0,
                        "notes": None,
                    }
                ]
            ),
        )

    def _player_stats(player: str) -> dict[str, DatasetParseResult]:
        return {
            "player_stats": DatasetParseResult(
                dataset="player_stats",
                status=DatasetStatus.AVAILABLE,
                frame=pd.DataFrame([{"player_id": player, "player": player, "stat_type": "standard"}]),
            )
        }

    writer.persist_table_snapshot(_standings("9", "2025-2026", ctx_eng.league, ctx_eng.season, "t_eng"), source_target_id="st-eng", season_id="2025-2026", context=ctx_eng, run_id="st1")
    writer.persist_table_snapshot(_standings("12", "2024-2025", ctx_esp.league, ctx_esp.season, "t_esp"), source_target_id="st-esp", season_id="2024-2025", context=ctx_esp, run_id="st2")
    esp_st_files = _partition_data_files(
        pywriter,
        "fbref_standings",
        And(EqualTo("league", ctx_esp.league), EqualTo("season", ctx_esp.season)),
    )
    records = _spy_plan_files(monkeypatch, pywriter, {"fbref_standings", "fbref_player_stats"})
    writer.persist_table_snapshot(_standings("9", "2025-2026", ctx_eng.league, ctx_eng.season, "t_eng_2"), source_target_id="st-eng", season_id="2025-2026", context=ctx_eng, run_id="st3")
    assert records
    for _table, row_filter, files in records:
        text = str(row_filter)
        assert "league" in text and "season" in text
        assert files.isdisjoint(esp_st_files)

    writer.persist_season_stats(_player_stats("p_eng"), context=ctx_eng, run_id="ps1", target_identity="ps-eng")
    writer.persist_season_stats(_player_stats("p_esp"), context=ctx_esp, run_id="ps2", target_identity="ps-esp")
    esp_ps_files = _partition_data_files(
        pywriter,
        "fbref_player_stats",
        And(EqualTo("league", ctx_esp.league), EqualTo("season", ctx_esp.season)),
    )
    records.clear()
    writer.persist_season_stats(_player_stats("p_eng_2"), context=ctx_eng, run_id="ps3", target_identity="ps-eng")
    assert records
    for _table, row_filter, files in records:
        text = str(row_filter)
        assert "league" in text and "season" in text
        assert files.isdisjoint(esp_ps_files)


def _snapshot_count(pywriter: PyIcebergBronzeWriter, table: str) -> int:
    return len(list(pywriter.load_table("bronze", table).snapshots()))


def test_persist_squad_rosters_batches_commits_with_season_only_pruning(
    tmp_path: Path, monkeypatch
) -> None:
    """`persist_squad_rosters` batches appends/replaces/clears and prunes strictly by season (#2760)."""

    from pyiceberg.expressions import EqualTo

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)

    def _roster(squad_id: str, season_id: str, rows: list[dict[str, object]]) -> DatasetParseResult:
        return DatasetParseResult(
            dataset="squad_roster",
            status=DatasetStatus.AVAILABLE,
            frame=pd.DataFrame(
                [
                    {
                        "source_table_id": "stats_standard_9",
                        "source_table_caption": "Standard Stats",
                        "source_row_index": idx,
                        "source_competition_id": r["comp_id"],
                        "source_season_id": season_id,
                        "squad_id": squad_id,
                        "player_id": r["player_id"],
                        "player": r["player"],
                        "nationality": None,
                        "position": "MF",
                        "age": "24",
                        "shirtnumber": None,
                        "games": pd.array([10], dtype="Int64")[0],
                        "games_starts": pd.array([8], dtype="Int64")[0],
                        "minutes": pd.array([720], dtype="Int64")[0],
                    }
                    for idx, r in enumerate(rows)
                ]
            ),
        )

    # Seed 2023-2024 neighbor + sibling + two 2024-2025 squads in one batched append (1 snapshot).
    writer.persist_squad_rosters(
        [
            TypedSquadRosterPersistItem(
                result=_roster("old00001", "2023-2024", [{"comp_id": "9", "player_id": "p_old", "player": "Old"}]),
                source_target_id="fbref:squad:old:2324",
                season_id="2023-2024",
                run_id="r-batch-1",
            ),
            TypedSquadRosterPersistItem(
                result=_roster("sib00001", "2024-2025", [{"comp_id": "9", "player_id": "p_sib", "player": "Sibling"}]),
                source_target_id="fbref:squad:sib:2425",
                season_id="2024-2025",
                run_id="r-batch-1",
            ),
            TypedSquadRosterPersistItem(
                result=_roster(
                    "aaa00001",
                    "2024-2025",
                    [
                        {"comp_id": "9", "player_id": "p1", "player": "LeagueOne"},
                        {"comp_id": None, "player_id": "p2", "player": "DomesticCupNullLeague"},
                    ],
                ),
                source_target_id="fbref:squad:aaa:2425",
                season_id="2024-2025",
                run_id="r-batch-1",
            ),
            TypedSquadRosterPersistItem(
                result=_roster("bbb00001", "2024-2025", [{"comp_id": "8", "player_id": "p3", "player": "ToClear"}]),
                source_target_id="fbref:squad:bbb:2425",
                season_id="2024-2025",
                run_id="r-batch-1",
            ),
        ]
    )
    assert _snapshot_count(pywriter, SQUAD_ROSTER_TABLE) == 1
    files_2023 = _partition_data_files(pywriter, SQUAD_ROSTER_TABLE, EqualTo("season", 2023))
    assert files_2023

    records = _spy_plan_files(monkeypatch, pywriter, {SQUAD_ROSTER_TABLE})
    # Batch 2: update aaa (multi-comp + NULL comp_id), clear bbb, add new ccc, clear non-existent ddd.
    counts = writer.persist_squad_rosters(
        [
            TypedSquadRosterPersistItem(
                result=_roster(
                    "aaa00001",
                    "2024-2025",
                    [
                        {"comp_id": "9", "player_id": "p1", "player": "LeagueUpdated"},
                        {"comp_id": "8", "player_id": "p4", "player": "EuroAdded"},
                        {"comp_id": None, "player_id": "p2", "player": "DomesticCupNullLeague"},
                    ],
                ),
                source_target_id="fbref:squad:aaa:2425",
                season_id="2024-2025",
                run_id="r-batch-2",
            ),
            TypedSquadRosterPersistItem(
                result=DatasetParseResult("squad_roster", DatasetStatus.EMPTY),
                source_target_id="fbref:squad:bbb:2425",
                season_id="2024-2025",
                run_id="r-batch-2",
            ),
            TypedSquadRosterPersistItem(
                result=_roster("ccc00001", "2024-2025", [{"comp_id": "9", "player_id": "p5", "player": "BrandNew"}]),
                source_target_id="fbref:squad:ccc:2425",
                season_id="2024-2025",
                run_id="r-batch-2",
            ),
            TypedSquadRosterPersistItem(
                result=DatasetParseResult("squad_roster", DatasetStatus.EMPTY),
                source_target_id="fbref:squad:ddd:2425",
                season_id="2024-2025",
                run_id="r-batch-2",
            ),
        ]
    )
    assert counts == [{"squad_roster": 3}, {"squad_roster": 0}, {"squad_roster": 1}, {"squad_roster": 0}]
    # 1 append (ccc) + 1 atomic overwrite commit covering both aaa and bbb (delete+append = 2 snapshots).
    assert _snapshot_count(pywriter, SQUAD_ROSTER_TABLE) == 4
    assert records
    for _table, row_filter, files in records:
        text = str(row_filter)
        assert "season" in text and "league" not in text, f"Unexpected squad filter: {text}"
        assert files.isdisjoint(files_2023)

    remaining = {
        (r["source_target_id"], r["season"], r["league"], r["player"])
        for r in pywriter.scan_table("bronze", SQUAD_ROSTER_TABLE).to_pylist()
    }
    assert remaining == {
        ("fbref:squad:old:2324", 2023, "ENG-Premier League", "Old"),
        ("fbref:squad:sib:2425", 2024, "ENG-Premier League", "Sibling"),
        ("fbref:squad:aaa:2425", 2024, "ENG-Premier League", "LeagueUpdated"),
        ("fbref:squad:aaa:2425", 2024, "UEFA-Champions League", "EuroAdded"),
        ("fbref:squad:aaa:2425", 2024, None, "DomesticCupNullLeague"),
        ("fbref:squad:ccc:2425", 2024, "ENG-Premier League", "BrandNew"),
    }


def test_persist_matches_batches_replace_and_availability_upsert_commits(
    tmp_path: Path,
) -> None:
    """Rewriting multiple matches batches dataset replace_scopes and availability upsert_scopes."""

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    ctx = TypedSourceContext("9", "2025-2026")
    raw_html = gzip.decompress(MATCH_0701.read_bytes()).decode("utf-8")
    parsed_base = parse_match_html(raw_html, match_id="m1", context=ctx)

    def _clone_match(mid: str, player_suffix: str) -> MatchParseResult:
        datasets = {}
        for name, ds in parsed_base.datasets.items():
            if ds.frame is not None:
                df = ds.frame.copy()
                if "match_id" in df.columns:
                    df["match_id"] = mid
                if name == "match_player_stats" and "Player" in df.columns:
                    df["Player"] = df["Player"].astype(str) + player_suffix
                datasets[name] = DatasetParseResult(dataset=name, status=ds.status, frame=df)
            else:
                datasets[name] = ds
        return replace(parsed_base, datasets=datasets)

    writer.persist_matches(
        [
            TypedMatchPersistItem(_clone_match("m1", ":v1"), "m1", ctx, "batch-1", "raw-m1"),
            TypedMatchPersistItem(_clone_match("m2", ":v1"), "m2", ctx, "batch-1", "raw-m2"),
            TypedMatchPersistItem(_clone_match("m3", ":sib"), "m3", ctx, "batch-1", "raw-m3"),
        ]
    )
    snaps_before_ps = _snapshot_count(pywriter, "fbref_match_player_stats")
    snaps_before_avail = _snapshot_count(pywriter, MATCH_AVAILABILITY_TABLE)

    # Empty out match_events on m2 while updating m1 & m2 player stats and appending m4.
    m2_v2 = _clone_match("m2", ":v2")
    m2_v2 = replace(
        m2_v2,
        datasets={
            **m2_v2.datasets,
            "match_events": DatasetParseResult("match_events", DatasetStatus.EMPTY),
        },
    )
    writer.persist_matches(
        [
            TypedMatchPersistItem(_clone_match("m1", ":v2"), "m1", ctx, "batch-2", "raw-m1-2"),
            TypedMatchPersistItem(m2_v2, "m2", ctx, "batch-2", "raw-m2-2"),
            TypedMatchPersistItem(_clone_match("m4", ":new"), "m4", ctx, "batch-2", "raw-m4"),
        ]
    )

    # 1 append (m4) + 1 atomic overwrite covering both m1 and m2 (+3 total vs +5 unbatched).
    assert _snapshot_count(pywriter, "fbref_match_player_stats") - snaps_before_ps == 3
    # 1 append (m4) + 1 atomic commit_upsert_scopes covering both m1 and m2 (+3 total vs +5 unbatched).
    assert _snapshot_count(pywriter, MATCH_AVAILABILITY_TABLE) - snaps_before_avail == 3

    m2_events = [
        r for r in pywriter.scan_table("bronze", "fbref_match_events").to_pylist()
        if r["match_id"] == "m2"
    ]
    assert m2_events == []
    ps_rows = pywriter.scan_table("bronze", "fbref_match_player_stats").to_pylist()
    assert any(r["match_id"] == "m1" and str(r["player"]).endswith(":v2") for r in ps_rows)
    assert not any(r["match_id"] == "m1" and str(r["player"]).endswith(":v1") for r in ps_rows)
    assert any(r["match_id"] == "m3" and str(r["player"]).endswith(":sib") for r in ps_rows)
    assert any(r["match_id"] == "m4" and str(r["player"]).endswith(":new") for r in ps_rows)


def test_new_match_empty_dataset_skips_replace_and_caches_absent_table(
    tmp_path: Path, monkeypatch
) -> None:
    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    ctx = TypedSourceContext("9", "2025-2026")
    commit_calls: list[tuple[str, str]] = []
    orig_commit = pywriter.commit_batch

    def _spy_commit(rows, spec):
        commit_calls.append((spec.table, spec.mode))
        return orig_commit(rows, spec)

    monkeypatch.setattr(pywriter, "commit_batch", _spy_commit)
    item1 = TypedMatchPersistItem(
        parsed=MatchParseResult(
            parser_version="test",
            parsed_at="2026-08-08T00:00:00+00:00",
            status=DatasetStatus.AVAILABLE,
            datasets={
                "match_events": DatasetParseResult("match_events", DatasetStatus.EMPTY),
                "shot_events": DatasetParseResult("shot_events", DatasetStatus.EMPTY),
            },
        ),
        match_id="m_empty_1",
        context=ctx,
        run_id="r1",
        target_identity="raw-1",
    )
    writer.persist_matches([item1])
    assert ("fbref_match_events", "replace_scope") not in commit_calls
    assert "fbref_shot_events" in writer._absent_tables

    exists_calls: list[str] = []
    import scrapers.fbref.typed_bronze as tb_mod
    orig_exists = tb_mod.pyiceberg_table_exists

    def _spy_exists(w, schema, table):
        exists_calls.append(table)
        return orig_exists(w, schema, table)

    monkeypatch.setattr(tb_mod, "pyiceberg_table_exists", _spy_exists)
    item2 = replace(item1, match_id="m_empty_2", run_id="r2", target_identity="raw-2")
    writer.persist_matches([item2])
    assert "fbref_shot_events" not in exists_calls


def test_persist_source_partition_batch_isolates_neighbors_and_batches_writes(
    tmp_path: Path,
) -> None:
    from scrapers.fbref.typed_bronze import (
        TypedSourcePartitionPersistItem,
        parse_schedule_html,
    )

    pywriter, _ = _make_pywriter(tmp_path)
    writer = FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
    ctx_a = TypedSourceContext("9", "2025-2026")
    ctx_b = TypedSourceContext("9", "2025")
    ctx_c = TypedSourceContext("12", "2025-2026")

    def _sched(home: str, mid: str) -> str:
        return f"""
        <html><body><table id="sched_all">
          <thead><tr><th data-stat="date">Date</th><th data-stat="home_team">Home</th>
            <th data-stat="away_team">Away</th><th data-stat="match_report">Match Report</th></tr></thead>
          <tbody><tr><td data-stat="date">2025-08-16</td><td data-stat="home_team">{home}</td>
            <td data-stat="away_team">Opp</td>
            <td data-stat="match_report"><a href="/en/matches/{mid}/m">Match Report</a></td></tr></tbody>
        </table></body></html>
        """

    writer.persist_source_partition_batch(
        [
            TypedSourcePartitionPersistItem(
                dataset="schedule",
                table="fbref_schedule",
                result=parse_schedule_html(_sched("Arsenal", "11111111"), context=ctx_a),
                context=ctx_a,
                run_id="r1",
            ),
            TypedSourcePartitionPersistItem(
                dataset="schedule",
                table="fbref_schedule",
                result=parse_schedule_html(_sched("Liverpool", "22222222"), context=ctx_b),
                context=ctx_b,
                run_id="r1",
            ),
        ]
    )
    snaps_after_seed = _snapshot_count(pywriter, "fbref_schedule")

    writer.persist_source_partition_batch(
        [
            TypedSourcePartitionPersistItem(
                dataset="schedule",
                table="fbref_schedule",
                result=parse_schedule_html(_sched("ArsenalV2", "11111111"), context=ctx_a),
                context=ctx_a,
                run_id="r2",
            ),
            TypedSourcePartitionPersistItem(
                dataset="schedule",
                table="fbref_schedule",
                result=parse_schedule_html(_sched("Barcelona", "33333333"), context=ctx_c),
                context=ctx_c,
                run_id="r2",
            ),
        ]
    )
    rows = pywriter.scan_table("bronze", "fbref_schedule").to_pylist()
    assert {(r["source_competition_id"], r["source_season_id"], r["home"]) for r in rows} == {
        ("9", "2025-2026", "ArsenalV2"),
        ("9", "2025", "Liverpool"),
        ("12", "2025-2026", "Barcelona"),
    }
    assert _snapshot_count(pywriter, "fbref_schedule") >= snaps_after_seed + 1
