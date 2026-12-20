"""Local SqlCatalog tests for the feature-flagged SofaScore PyIceberg Bronze writer."""

from __future__ import annotations

import gzip
import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from scrapers.base.base_scraper import ReplaceGuardError
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.base.trino_manager import TrinoTableManager
from scrapers.sofascore.iceberg_writer import (
    BRONZE_PYICEBERG_TABLES,
    BRONZE_WRITER_ENV,
    PARTITION_SCOPED_TABLES,
    REJECTED_ROWS_TABLE,
    SofaScoreIcebergWriter,
    sofascore_bronze_writer_backend,
    use_pyiceberg_bronze_writer,
)
from scrapers.sofascore.scraper import SofaScoreScraper

REPO_ROOT = Path(__file__).resolve().parents[3]
FIXTURE_SCOPE_ROOT = REPO_ROOT / "tests/fixtures/sofascore_scope_767_69577"
BRONZE_SCHEMAS_PATH = REPO_ROOT / "tests/fixtures/bronze_schemas.json"


def _sql_catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "sofascore_test",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return factory


def _block_trino(monkeypatch) -> None:
    def _fail(*args, **kwargs):
        raise AssertionError("TrinoTableManager must not be called in PyIceberg mode")

    monkeypatch.setattr(TrinoTableManager, "__init__", _fail)
    monkeypatch.setattr(TrinoTableManager, "insert_dataframe_atomic", _fail)
    monkeypatch.setattr(TrinoTableManager, "execute_query", _fail)
    monkeypatch.setattr(TrinoTableManager, "table_exists", _fail)


def _make_pyiceberg_scraper(
    monkeypatch,
    tmp_path: Path,
    *,
    leagues: list[str] | None = None,
    seasons: list[int] | None = None,
) -> tuple[SofaScoreScraper, PyIcebergBronzeWriter]:
    monkeypatch.setenv(BRONZE_WRITER_ENV, "pyiceberg")
    _block_trino(monkeypatch)
    catalog_factory = _sql_catalog_factory(tmp_path)
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=catalog_factory,
        max_commit_retries=3,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    scraper = SofaScoreScraper(leagues=leagues, seasons=seasons)
    scraper._iceberg_writer = SofaScoreIcebergWriter(
        pyiceberg_writer=pywriter,
        catalog_factory=catalog_factory,
    )
    return scraper, pywriter


def _natural_keys_for_table(table: str) -> list[str]:
    if table == REJECTED_ROWS_TABLE:
        return ["table_name", "natural_key", "run_id"]
    if table == "sofascore_schedule":
        return ["league", "season", "game_id"]
    if table == "sofascore_league_table":
        return ["league", "season", "group", "team_id"]
    if table == "sofascore_match_stats":
        return ["league", "season", "match_id", "period", "stat_group", "statistic_key"]
    if table == "sofascore_event_shotmap":
        return ["league", "season", "match_id", "shot_id"]
    if table == "sofascore_venue":
        return ["league", "season", "game_id"]
    if table == "sofascore_events":
        return ["league", "season", "match_id"]
    if table == "sofascore_event_participants":
        return ["league", "season", "match_id", "team_id"]
    if table == "sofascore_incidents":
        return ["league", "season", "match_id", "incident_id"]
    if table in {
        "sofascore_lineups",
        "sofascore_event_player_stats",
        "sofascore_player_ratings",
    }:
        return ["league", "season", "match_id", "player_id"]
    if table == "sofascore_match_capture_status":
        return ["league", "season", "match_id"]
    if table in {"sofascore_player_universe", "sofascore_player_profile"}:
        return ["league", "season", "player_id"]
    if table == "sofascore_player_season_stats":
        return [
            "league",
            "season",
            "player_id",
            "unique_tournament_id",
            "sofascore_season_id",
        ]
    if table == "sofascore_rounds":
        return ["league", "season", "round_id"]
    if table == "sofascore_cup_trees":
        return ["league", "season", "cup_tree_id", "node_id"]
    if table == "sofascore_participants":
        return ["league", "season", "team_id"]
    if table == "sofascore_referee_profile":
        return ["league", "season", "requested_referee_id"]
    raise KeyError(table)


def _sample_row_for_table(
    table: str,
    *,
    league: str = "SS-17",
    season: str = "2526",
    idx: int = 1,
) -> dict:
    row: dict = {"league": league, "season": season}
    for col in _natural_keys_for_table(table):
        if col not in row:
            row[col] = f"{col}-{idx}"
    row["payload_value"] = f"val-{idx}"
    return row


def _trino_type_to_arrow(type_name: str) -> pa.DataType:
    if type_name == "varchar":
        return pa.string()
    if type_name == "bigint":
        return pa.int64()
    if type_name == "integer":
        return pa.int32()
    if type_name == "double":
        return pa.float64()
    if type_name == "boolean":
        return pa.bool_()
    if type_name == "timestamp(6)":
        return pa.timestamp("us")
    if type_name == "date":
        return pa.date32()
    raise ValueError(f"Unsupported Trino type in bronze_schemas.json: {type_name!r}")


def _load_fixture_payload(match_id: str, endpoint: str) -> dict:
    envelope_path = (
        FIXTURE_SCOPE_ROOT / "targets/767/69577/event" / match_id / endpoint / "final.json"
    )
    envelope = json.loads(envelope_path.read_text(encoding="utf-8"))
    blob_bytes = (FIXTURE_SCOPE_ROOT / envelope["blob_key"]).read_bytes()
    return json.loads(gzip.decompress(blob_bytes).decode("utf-8"))


@pytest.mark.unit
def test_writer_backend_defaults_to_pyiceberg_and_rejects_unknown_values():
    assert sofascore_bronze_writer_backend({}) == "pyiceberg"
    assert sofascore_bronze_writer_backend({BRONZE_WRITER_ENV: ""}) == "pyiceberg"
    assert sofascore_bronze_writer_backend({BRONZE_WRITER_ENV: " PyIceberg "}) == "pyiceberg"
    assert use_pyiceberg_bronze_writer({}) is True

    assert sofascore_bronze_writer_backend({BRONZE_WRITER_ENV: "trino"}) == "trino"
    assert sofascore_bronze_writer_backend({BRONZE_WRITER_ENV: " TRINO "}) == "trino"
    assert use_pyiceberg_bronze_writer({BRONZE_WRITER_ENV: "trino"}) is False

    with pytest.raises(ValueError, match=BRONZE_WRITER_ENV):
        sofascore_bronze_writer_backend({BRONZE_WRITER_ENV: "duckdb"})

    writer = SofaScoreIcebergWriter()
    assert writer.uses_pyiceberg(database="bronze", table="sofascore_events") is True
    assert writer.uses_pyiceberg(database="ops", table="sofascore_capture_manifest") is True


@pytest.mark.unit
def test_explicit_trino_fallback_is_preserved_when_flag_is_trino(monkeypatch):
    monkeypatch.setenv(BRONZE_WRITER_ENV, "trino")
    scraper = SofaScoreScraper()
    df = pd.DataFrame({"league": ["SS-17"], "season": ["2526"], "match_id": ["100"]})
    with patch.object(
        TrinoTableManager,
        "table_exists",
        return_value=True,
    ), patch.object(
        TrinoTableManager,
        "get_table_columns",
        return_value={"league": "varchar", "season": "varchar", "match_id": "varchar", "_source": "varchar", "_ingested_at": "timestamp", "_batch_id": "varchar"},
    ), patch.object(
        TrinoTableManager,
        "insert_dataframe_atomic",
        return_value=1,
    ) as insert:
        path = scraper.save_to_iceberg(
            df=df,
            table_name="sofascore_events",
            partition_cols=["league", "season"],
            natural_keys=["league", "season", "match_id"],
        )
    assert path == "iceberg.bronze.sofascore_events"
    assert insert.call_count == 1
    assert insert.call_args.kwargs["merge_partition_cols"] == ["league", "season"]


@pytest.mark.unit
@pytest.mark.parametrize("table", sorted(BRONZE_PYICEBERG_TABLES))
def test_all_20_bronze_tables_write_partitioned_without_trino(monkeypatch, tmp_path, table):
    scraper, pywriter = _make_pyiceberg_scraper(monkeypatch, tmp_path)
    keys = _natural_keys_for_table(table)
    rows = [
        _sample_row_for_table(table, league="SS-17", season="2526", idx=1),
        _sample_row_for_table(table, league="SS-17", season="2526", idx=2),
    ]
    df = scraper._add_metadata(pd.DataFrame(rows), table)

    out = scraper.save_to_iceberg(
        df=df,
        table_name=table,
        partition_cols=["league", "season"],
        natural_keys=keys,
    )

    assert out == f"iceberg.bronze.{table}"
    iceberg_table = pywriter.load_table("bronze", table)
    assert [(f.name, str(f.transform)) for f in iceberg_table.spec().fields] == [
        ("league", "identity"),
        ("season", "identity"),
    ]
    assert iceberg_table.current_snapshot().summary["dpf.source"] == "sofascore"

    stored = pywriter.scan_table("bronze", table).to_pylist()
    assert len(stored) == 2
    assert {r["payload_value"] for r in stored} == {"val-1", "val-2"}


@pytest.mark.unit
@pytest.mark.parametrize("table", sorted(PARTITION_SCOPED_TABLES))
@pytest.mark.parametrize("bad_league", ["ENG", None])
def test_refuses_non_canonical_leagues_in_pyiceberg_mode(
    monkeypatch, tmp_path, table, bad_league
):
    scraper, pywriter = _make_pyiceberg_scraper(monkeypatch, tmp_path)
    df = pd.DataFrame([_sample_row_for_table(table, league=bad_league, season="2526", idx=1)])
    with pytest.raises(ValueError):
        scraper.save_to_iceberg(
            df=df,
            table_name=table,
            partition_cols=["league", "season"],
            natural_keys=_natural_keys_for_table(table),
        )
    with pytest.raises(Exception):
        pywriter.load_table("bronze", table)


@pytest.mark.unit
def test_non_sofascore_tables_ignore_pyiceberg_writer(monkeypatch):
    monkeypatch.delenv(BRONZE_WRITER_ENV, raising=False)
    writer = SofaScoreIcebergWriter()
    assert writer.uses_pyiceberg(database="ops", table="sofascore_capture_manifest") is True
    assert writer.uses_pyiceberg(database="silver", table="sofascore_schedule") is False
    assert writer.uses_pyiceberg(database="bronze", table="other_source") is False
    assert len(BRONZE_PYICEBERG_TABLES) == 20


@pytest.mark.unit
def test_golden_fixture_and_real_schemas_row_parity_and_schema_evolution(
    monkeypatch, tmp_path
):
    scraper, pywriter = _make_pyiceberg_scraper(monkeypatch, tmp_path)

    # 1. Materialize real raw payloads from tests/fixtures/sofascore_scope_767_69577
    match_ids = ("13198314", "13198315", "13443984")
    event_rows = []
    incident_rows = []
    for match_id in match_ids:
        event_payload = _load_fixture_payload(match_id, "event")
        ev = SofaScoreScraper._flatten_full_event(match_id, event_payload)
        assert ev is not None
        ev.update({"league": "SS-767", "season": "2024"})
        event_rows.append(ev)

        inc_payload = _load_fixture_payload(match_id, "incidents")
        for inc in SofaScoreScraper._flatten_incidents(match_id, inc_payload):
            inc.update({"league": "SS-767", "season": "2024"})
            incident_rows.append(inc)

    event_df = scraper._add_metadata(pd.DataFrame(event_rows), "events")
    inc_df = scraper._add_metadata(pd.DataFrame(incident_rows), "incidents")

    scraper.save_to_iceberg(
        df=event_df,
        table_name="sofascore_events",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )
    scraper.save_to_iceberg(
        df=inc_df,
        table_name="sofascore_incidents",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id", "incident_id"],
    )

    read_events = pywriter.scan_table(
        "bronze", "sofascore_events", row_filter={"league": "SS-767", "season": "2024"}
    ).to_pylist()
    assert len(read_events) == len(event_rows)
    assert {r["match_id"] for r in read_events} == set(match_ids)

    read_incidents = pywriter.scan_table(
        "bronze", "sofascore_incidents", row_filter={"league": "SS-767", "season": "2024"}
    ).to_pylist()
    assert len(read_incidents) == len(incident_rows)

    # Evolve schema with a new _auto_flatten column on a follow-up event write
    evolved_row = dict(event_rows[0])
    evolved_row["new_auto_flatten_flag"] = True
    evolved_df = scraper._add_metadata(pd.DataFrame([evolved_row]), "events")
    scraper.save_to_iceberg(
        df=evolved_df,
        table_name="sofascore_events",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )
    after_evolve = {
        r["match_id"]: r
        for r in pywriter.scan_table("bronze", "sofascore_events").to_pylist()
    }
    assert len(after_evolve) == 3
    assert after_evolve["13198314"]["new_auto_flatten_flag"] is True
    assert after_evolve["13198315"]["new_auto_flatten_flag"] is None

    # 2. Pre-create real Bronze schema from tests/fixtures/bronze_schemas.json
    # and verify nullable ints (pandas float64 [1.0, NaN]), all-null columns, and timestamps
    schemas = json.loads(BRONZE_SCHEMAS_PATH.read_text(encoding="utf-8"))["tables"]
    profile_cols = schemas["bronze.sofascore_player_profile"]["columns"]
    pa_profile_schema = pa.schema(
        [
            pa.field(col, _trino_type_to_arrow(t), nullable=True)
            for col, t in profile_cols.items()
        ]
    )
    pywriter.ensure_table(
        "bronze",
        "sofascore_player_profile",
        pa_profile_schema,
        partition_columns=("league", "season"),
    )

    now = datetime(2026, 12, 19, 8, 0, 0, tzinfo=timezone.utc)
    profile_df = pd.DataFrame(
        [
            {
                "league": "SS-17",
                "season": "2526",
                "player_id": "10",
                "name": "Player Ten",
                "height": 185,
                "nationality": None,
                "_source": "sofascore",
                "_entity_type": "player_profile",
                "_ingested_at": now,
                "_batch_id": "b-1",
            },
            {
                "league": "SS-17",
                "season": "2526",
                "player_id": "20",
                "name": "Player Twenty",
                "height": None,
                "nationality": None,
                "_source": "sofascore",
                "_entity_type": "player_profile",
                "_ingested_at": now,
                "_batch_id": "b-1",
            },
        ]
    )
    # Verify pandas turned height into float64 [185.0, NaN] while Iceberg schema expects bigint
    assert profile_df["height"].dtype.kind == "f"

    scraper.save_to_iceberg(
        df=profile_df,
        table_name="sofascore_player_profile",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "player_id"],
    )
    stored_profiles = {
        r["player_id"]: r
        for r in pywriter.scan_table("bronze", "sofascore_player_profile").to_pylist()
    }
    assert stored_profiles["10"]["height"] == 185
    assert stored_profiles["20"]["height"] is None
    assert stored_profiles["10"]["nationality"] is None


@pytest.mark.unit
def test_idempotency_delta_append_and_update_preserve_untouched_rows(monkeypatch, tmp_path):
    scraper, pywriter = _make_pyiceberg_scraper(monkeypatch, tmp_path)

    initial_df = pd.DataFrame(
        [
            {"league": "SS-17", "season": "2526", "match_id": "1", "status_type": "finished", "home_score": 2},
            {"league": "SS-17", "season": "2526", "match_id": "2", "status_type": "notstarted", "home_score": 0},
            {"league": "SS-8", "season": "2526", "match_id": "10", "status_type": "finished", "home_score": 1},
        ]
    )
    scraper.save_to_iceberg(
        df=scraper._add_metadata(initial_df, "events"),
        table_name="sofascore_events",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )

    table = pywriter.load_table("bronze", "sofascore_events")
    snaps_after_init = len(list(table.snapshots()))

    # Exact repeat with new _batch_id/_ingested_at writes 0 snapshots
    scraper.save_to_iceberg(
        df=scraper._add_metadata(initial_df, "events"),
        table_name="sofascore_events",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )
    assert len(list(pywriter.load_table("bronze", "sofascore_events").snapshots())) == snaps_after_init

    # Delta with brand-new match_id uses copy-on-write upsert_scope and keeps existing rows
    delta_df = pd.DataFrame(
        [{"league": "SS-17", "season": "2526", "match_id": "3", "status_type": "finished", "home_score": 3}]
    )
    scraper.save_to_iceberg(
        df=scraper._add_metadata(delta_df, "events"),
        table_name="sofascore_events",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )
    tbl_after_delta = pywriter.load_table("bronze", "sofascore_events")
    assert tbl_after_delta.current_snapshot().summary["dpf.operation"] == "upsert-scope"
    assert tbl_after_delta.current_snapshot().summary["total-position-deletes"] == "0"
    assert tbl_after_delta.current_snapshot().summary["total-equality-deletes"] == "0"
    assert len(list(tbl_after_delta.snapshots())) > snaps_after_init

    # Update match 2 + add match 4 inside SS-17/2526 without losing 1, 3, or SS-8/2526
    update_df = pd.DataFrame(
        [
            {"league": "SS-17", "season": "2526", "match_id": "2", "status_type": "finished", "home_score": 4},
            {"league": "SS-17", "season": "2526", "match_id": "4", "status_type": "finished", "home_score": 1},
        ]
    )
    scraper.save_to_iceberg(
        df=scraper._add_metadata(update_df, "events"),
        table_name="sofascore_events",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )
    tbl_after_update = pywriter.load_table("bronze", "sofascore_events")
    assert tbl_after_update.current_snapshot().summary["dpf.operation"] == "upsert-scope"
    files_df = tbl_after_update.inspect.files()
    assert set(files_df["content"].to_pylist()) == {0}

    all_rows = pywriter.scan_table("bronze", "sofascore_events").to_pylist()
    by_key = {(r["league"], r["season"], r["match_id"]): r for r in all_rows}
    assert len(by_key) == 5
    assert by_key[("SS-17", "2526", "1")]["home_score"] == 2
    assert by_key[("SS-17", "2526", "2")]["status_type"] == "finished"
    assert by_key[("SS-17", "2526", "2")]["home_score"] == 4
    assert by_key[("SS-17", "2526", "3")]["home_score"] == 3
    assert by_key[("SS-17", "2526", "4")]["home_score"] == 1
    assert by_key[("SS-8", "2526", "10")]["home_score"] == 1


@pytest.mark.unit
def test_replace_partitions_completeness_guard_and_idempotency(monkeypatch, tmp_path):
    scraper, pywriter = _make_pyiceberg_scraper(monkeypatch, tmp_path)

    full_rounds = pd.DataFrame(
        [
            {"league": "SS-17", "season": "2526", "round_id": f"r-{i}", "name": f"Round {i}"}
            for i in range(1, 11)
        ]
    )
    scraper.save_to_iceberg(
        df=scraper._add_metadata(full_rounds, "rounds"),
        table_name="sofascore_rounds",
        partition_cols=["league", "season"],
        replace_partitions=["league", "season"],
        min_replace_ratio=0.9,
    )
    snaps_initial = len(list(pywriter.load_table("bronze", "sofascore_rounds").snapshots()))

    # Repeat identical payload -> 0 new snapshots
    scraper.save_to_iceberg(
        df=scraper._add_metadata(full_rounds, "rounds"),
        table_name="sofascore_rounds",
        partition_cols=["league", "season"],
        replace_partitions=["league", "season"],
        min_replace_ratio=0.9,
    )
    assert len(list(pywriter.load_table("bronze", "sofascore_rounds").snapshots())) == snaps_initial

    # Shrunk payload (< 90%) must fail with ReplaceGuardError and leave 10 rows intact
    shrunk_rounds = full_rounds.iloc[:5].copy()
    with pytest.raises(ReplaceGuardError):
        scraper.save_to_iceberg(
            df=scraper._add_metadata(shrunk_rounds, "rounds"),
            table_name="sofascore_rounds",
            partition_cols=["league", "season"],
            replace_partitions=["league", "season"],
            min_replace_ratio=0.9,
        )
    assert pywriter.scan_table("bronze", "sofascore_rounds").num_rows == 10

    # replace_guard_key check also blocks distinct-key shrinkage
    dup_rounds = pd.concat([shrunk_rounds, shrunk_rounds], ignore_index=True)
    with pytest.raises(ReplaceGuardError, match="distinct round_id"):
        scraper.save_to_iceberg(
            df=scraper._add_metadata(dup_rounds, "rounds"),
            table_name="sofascore_rounds",
            partition_cols=["league", "season"],
            replace_partitions=["league", "season"],
            min_replace_ratio=0.9,
            replace_guard_key="round_id",
        )
    assert pywriter.scan_table("bronze", "sofascore_rounds").num_rows == 10

    # Valid full replacement updates rows cleanly
    updated_rounds = full_rounds.copy()
    updated_rounds["name"] = updated_rounds["name"] + " updated"
    scraper.save_to_iceberg(
        df=scraper._add_metadata(updated_rounds, "rounds"),
        table_name="sofascore_rounds",
        partition_cols=["league", "season"],
        replace_partitions=["league", "season"],
        min_replace_ratio=0.9,
    )
    stored = pywriter.scan_table("bronze", "sofascore_rounds").to_pylist()
    assert len(stored) == 10
    assert all(row["name"].endswith("updated") for row in stored)


@pytest.mark.unit
def test_schedule_refresh_write_schedule_rows_uses_pyiceberg_across_partitions(
    monkeypatch, tmp_path
):
    from dags.scripts import run_sofascore_schedule_refresh as refresh
    import scrapers.sofascore.scraper as scraper_module

    monkeypatch.setenv(BRONZE_WRITER_ENV, "pyiceberg")
    monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")
    _block_trino(monkeypatch)

    catalog_factory = _sql_catalog_factory(tmp_path)
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=catalog_factory,
        max_commit_retries=3,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )

    class _LocalScraper(SofaScoreScraper):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._iceberg_writer = SofaScoreIcebergWriter(
                pyiceberg_writer=pywriter,
                catalog_factory=catalog_factory,
            )

    monkeypatch.setattr(scraper_module, "SofaScoreScraper", _LocalScraper)

    out1 = refresh.write_schedule_rows(
        [
            {"league": "SS-7", "season": "2627", "game_id": "1", "status_type": "notstarted"},
            {"league": "SS-17", "season": "2526", "game_id": "2", "status_type": "finished"},
        ]
    )
    assert out1 == "iceberg.bronze.sofascore_schedule"
    # Multi-partition schedule batch must commit in a single atomic Iceberg snapshot, not 1 per partition.
    assert len(list(pywriter.load_table("bronze", "sofascore_schedule").snapshots())) == 1

    out2 = refresh.write_schedule_rows(
        [
            {"league": "SS-7", "season": "2627", "game_id": "1", "status_type": "finished"},
            {"league": "SS-7", "season": "2627", "game_id": "3", "status_type": "finished"},
        ]
    )
    assert out2 == "iceberg.bronze.sofascore_schedule"

    rows = pywriter.scan_table("bronze", "sofascore_schedule").to_pylist()
    by_key = {(r["league"], r["season"], r["game_id"]): r["status_type"] for r in rows}
    assert by_key == {
        ("SS-7", "2627", "1"): "finished",
        ("SS-7", "2627", "3"): "finished",
        ("SS-17", "2526", "2"): "finished",
    }

    sched_table = pywriter.load_table("bronze", "sofascore_schedule")
    assert sched_table.current_snapshot().summary["dpf.operation"] == "upsert-scope"
    # Copy-on-write upsert_scope must never create positional (1) or equality (2) delete files (#1879).
    assert set(sched_table.inspect.files()["content"].to_pylist()) == {0}

    snaps_before_repeat = len(list(sched_table.snapshots()))
    refresh.write_schedule_rows(
        [
            {"league": "SS-7", "season": "2627", "game_id": "1", "status_type": "finished"},
            {"league": "SS-7", "season": "2627", "game_id": "3", "status_type": "finished"},
        ]
    )
    assert len(list(pywriter.load_table("bronze", "sofascore_schedule").snapshots())) == snaps_before_repeat


@pytest.mark.unit
def test_multi_scope_replace_partitions_batches_transaction_and_enforces_guard(
    monkeypatch, tmp_path
):
    scraper, pywriter = _make_pyiceberg_scraper(monkeypatch, tmp_path)

    initial_rows = [
        _sample_row_for_table("sofascore_rounds", league="SS-17", season="2627", idx=i)
        for i in range(1, 11)
    ] + [
        _sample_row_for_table("sofascore_rounds", league="SS-8", season="2627", idx=i)
        for i in range(1, 11)
    ]
    df1 = scraper._add_metadata(pd.DataFrame(initial_rows), "rounds")
    scraper.save_to_iceberg(
        df=df1,
        table_name="sofascore_rounds",
        partition_cols=["league", "season"],
        replace_partitions=["league", "season"],
        min_replace_ratio=0.9,
    )
    tbl = pywriter.load_table("bronze", "sofascore_rounds")
    assert len(list(tbl.snapshots())) == 1
    assert tbl.scan().to_arrow().num_rows == 20

    # Idempotent repeat across both partitions must create zero new snapshots.
    scraper.save_to_iceberg(
        df=df1,
        table_name="sofascore_rounds",
        partition_cols=["league", "season"],
        replace_partitions=["league", "season"],
        min_replace_ratio=0.9,
    )
    assert len(list(pywriter.load_table("bronze", "sofascore_rounds").snapshots())) == 1

    # Shrink one partition below 0.9 -> fails closed without mutating either partition.
    shrunk_rows = [
        _sample_row_for_table("sofascore_rounds", league="SS-17", season="2627", idx=i)
        for i in range(1, 11)
    ] + [
        _sample_row_for_table("sofascore_rounds", league="SS-8", season="2627", idx=i)
        for i in range(1, 5)
    ]
    with pytest.raises(ReplaceGuardError, match="sofascore_rounds"):
        scraper.save_to_iceberg(
            df=scraper._add_metadata(pd.DataFrame(shrunk_rows), "rounds"),
            table_name="sofascore_rounds",
            partition_cols=["league", "season"],
            replace_partitions=["league", "season"],
            min_replace_ratio=0.9,
        )
    assert pywriter.load_table("bronze", "sofascore_rounds").scan().to_arrow().num_rows == 20

    # Valid update across both partitions replaces atomically in one transaction.
    updated_rows = []
    for r in initial_rows:
        nr = dict(r)
        nr["payload_value"] = f"{r['payload_value']}-v2"
        updated_rows.append(nr)
    scraper.save_to_iceberg(
        df=scraper._add_metadata(pd.DataFrame(updated_rows), "rounds"),
        table_name="sofascore_rounds",
        partition_cols=["league", "season"],
        replace_partitions=["league", "season"],
        min_replace_ratio=0.9,
    )
    after_rows = pywriter.scan_table("bronze", "sofascore_rounds").to_pylist()
    assert len(after_rows) == 20
    assert all(str(r["payload_value"]).endswith("-v2") for r in after_rows)


@pytest.mark.unit
def test_pyiceberg_manifest_store_upsert_many_batches_multiple_scopes_in_one_snapshot(
    monkeypatch, tmp_path
):
    from scrapers.sofascore.adapters import PyIcebergManifestStore
    from scrapers.sofascore.manifest import EndpointManifest, ManifestKey, ManifestStatus

    _block_trino(monkeypatch)
    catalog_factory = _sql_catalog_factory(tmp_path)
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=catalog_factory,
        max_commit_retries=3,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    store = PyIcebergManifestStore(writer=pywriter, catalog_factory=catalog_factory)

    def _rec(tid: str, sid: str, ep: str, h: str) -> EndpointManifest:
        return EndpointManifest(
            key=ManifestKey(
                source_tournament_id=tid,
                source_season_id=sid,
                target_type="season",
                target_id=sid,
                endpoint=ep,
                freshness_key="2026-12-20",
            ),
            status=ManifestStatus.SUCCESS,
            run_id="run-1",
            task_id="task-1",
            attempts=1,
            row_count=20,
            http_status=200,
            raw_blob_key=f"raw/{tid}/{sid}/{ep}.json.gz",
            raw_content_hash=h,
            updated_at="2026-12-20T12:00:00+00:00",
        )

    batch1 = [
        _rec("17", "61627", "standings_total", "h1"),
        _rec("8", "97268", "standings_total", "h2"),
        _rec("23", "95836", "standings_total", "h3"),
    ]
    store.upsert_many(batch1)
    manifest_tbl = pywriter.load_table("ops", "sofascore_capture_manifest")
    assert len(list(manifest_tbl.snapshots())) == 1

    # Updating 2 of the 3 scopes + adding 1 new scope commits in 1 single batch transaction
    # (1 DELETE + 1 APPEND snapshot sharing one dpf.batch_id, vs 5 snapshots per-scope).
    batch2 = [
        _rec("17", "61627", "standings_total", "h1-new"),
        _rec("8", "97268", "standings_total", "h2-new"),
        _rec("35", "97464", "standings_total", "h4"),
    ]
    store.upsert_many(batch2)
    manifest_tbl = pywriter.load_table("ops", "sofascore_capture_manifest")
    snaps = list(manifest_tbl.snapshots())
    assert len(snaps) == 3
    batch2_ids = {s.summary.additional_properties.get("dpf.batch_id") for s in snaps[1:]}
    assert len(batch2_ids) == 1
    assert store.get(batch2[0].key).raw_content_hash == "h1-new"
    assert store.get(batch2[1].key).raw_content_hash == "h2-new"
    assert store.get(batch1[2].key).raw_content_hash == "h3"
    assert store.get(batch2[2].key).raw_content_hash == "h4"
