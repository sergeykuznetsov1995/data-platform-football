"""Offline SqlCatalog unit tests for SofaScore Zero-Trino manifests and lane reads (#2728)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.base.safe_raw import safe_gzip_decompress
from scrapers.base.trino_manager import TrinoTableManager
from scrapers.sofascore import history_inventory, iceberg_writer, trino_accounting
from scrapers.sofascore.adapters import (
    MANIFEST_ARROW_SCHEMA,
    MANIFEST_COLUMNS,
    MANIFEST_KEY_COLUMNS,
    MANIFEST_PARTITION_COLUMNS,
    PyIcebergManifestStore,
    manifest_to_row,
    render_manifest_ddl,
)
from scrapers.sofascore.iceberg_reads import (
    read_finished_schedule_matches,
    read_observed_player_ids,
    read_overdue_schedule_partitions,
    read_pending_refresh_partitions,
    read_published_capture_status_ids,
    read_schedule_is_pending,
    read_schedule_sweep_partitions,
    read_season_fields_census,
    record_sofascore_traffic_pyiceberg,
)
from scrapers.sofascore.iceberg_writer import SofaScoreIcebergWriter
from scrapers.sofascore.manifest import (
    BatchingManifestStore,
    EndpointManifest,
    ManifestKey,
    ManifestStatus,
    preload_manifest_scope,
    refresh_manifest_scope,
)
from scrapers.sofascore.match_deadline import match_deadline
from scrapers.sofascore.pipeline import EVENT_PATHS, build_manifest_store
from scrapers.sofascore.scraper import SofaScoreScraper

REPO_ROOT = Path(__file__).resolve().parents[3]
FIXTURE_SCOPE_ROOT = REPO_ROOT / "tests/fixtures/sofascore_scope_767_69577"


def _sql_catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "sofascore_zero_trino_test",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return factory


def _setup_zero_trino_env(monkeypatch, tmp_path: Path) -> PyIcebergBronzeWriter:
    """Bind all SofaScore PyIceberg I/O to a local SqlCatalog and hard-fail any Trino access."""
    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")

    def _forbid_trino(*args, **kwargs):
        raise AssertionError("Zero-Trino SofaScore path attempted to touch Trino")

    monkeypatch.setattr(TrinoTableManager, "__init__", _forbid_trino)
    monkeypatch.setattr(TrinoTableManager, "insert_dataframe_atomic", _forbid_trino)
    monkeypatch.setattr(TrinoTableManager, "execute_query", _forbid_trino)
    monkeypatch.setattr(TrinoTableManager, "table_exists", _forbid_trino)
    try:
        import trino.dbapi

        monkeypatch.setattr(trino.dbapi, "connect", _forbid_trino)
    except ImportError:
        pass
    try:
        import utils.silver_tasks as silver_tasks

        monkeypatch.setattr(silver_tasks, "_get_trino_connection", _forbid_trino)
    except ImportError:
        pass

    catalog_factory = _sql_catalog_factory(tmp_path)
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=catalog_factory,
        max_commit_retries=3,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )
    trino_accounting.reset()
    return pywriter


def _manifest_record(
    *,
    tournament_id: str = "17",
    season_id: str = "76986",
    target_type: str = "event",
    target_id: str = "1001",
    endpoint: str = "event",
    freshness_key: str = "final",
    status: ManifestStatus = ManifestStatus.SUCCESS,
    run_id: str = "run-1",
    attempts: int = 1,
    row_count: int = 1,
    http_status: int | None = 200,
    raw_content_hash: str | None = "a" * 64,
    raw_blob_key: str | None = "blobs/a.json.gz",
    updated_at: str = "2026-12-19T00:00:00+00:00",
) -> EndpointManifest:
    if status == ManifestStatus.NOT_SUPPORTED:
        row_count = 0
        http_status = 404
    elif status in {ManifestStatus.LEGITIMATE_EMPTY, ManifestStatus.RETRYABLE_FAILURE}:
        row_count = 0
    return EndpointManifest(
        key=ManifestKey(
            source_tournament_id=tournament_id,
            source_season_id=season_id,
            target_type=target_type,
            target_id=target_id,
            endpoint=endpoint,
            freshness_key=freshness_key,
        ),
        status=status,
        run_id=run_id,
        task_id="capture",
        attempts=attempts,
        row_count=row_count,
        http_status=http_status,
        raw_content_hash=raw_content_hash,
        raw_blob_key=raw_blob_key,
        request_url=f"https://www.sofascore.com/api/v1/{endpoint}/{target_id}",
        duration_ms=15,
        provider_bytes=512,
        fetched_at="2026-12-19T00:00:00+00:00",
        parsed_at="2026-12-19T00:00:00+00:00",
        updated_at=updated_at,
    )


def _load_fixture_payload(match_id: str, endpoint: str) -> dict:
    envelope_path = (
        FIXTURE_SCOPE_ROOT / "targets/767/69577/event" / match_id / endpoint / "final.json"
    )
    envelope = json.loads(envelope_path.read_text(encoding="utf-8"))
    blob_bytes = (FIXTURE_SCOPE_ROOT / envelope["blob_key"]).read_bytes()
    return json.loads(safe_gzip_decompress(blob_bytes).decode("utf-8"))


@pytest.mark.unit
def test_pyiceberg_manifest_store_schema_preload_idempotency_and_zero_trino(
    monkeypatch, tmp_path
):
    pywriter = _setup_zero_trino_env(monkeypatch, tmp_path)
    store = PyIcebergManifestStore(pywriter)

    table = pywriter.load_table("ops", "sofascore_capture_manifest")
    assert [f.name for f in table.schema().fields] == list(MANIFEST_COLUMNS)
    assert [(f.name, str(f.transform)) for f in table.spec().fields] == [
        ("source_tournament_id", "identity"),
        ("source_season_id", "identity"),
    ]
    ddl = render_manifest_ddl()
    for col in MANIFEST_COLUMNS:
        assert f"{col} " in ddl

    # Batching store via build_manifest_store('trino') uses PyIcebergManifestStore by default
    built = build_manifest_store("trino")
    assert isinstance(built, BatchingManifestStore)
    assert isinstance(built.inner, PyIcebergManifestStore)
    built_explicit = build_manifest_store("pyiceberg")
    assert isinstance(built_explicit, BatchingManifestStore)
    assert isinstance(built_explicit.inner, PyIcebergManifestStore)

    rec1_retry = _manifest_record(
        target_id="1001",
        endpoint="event",
        status=ManifestStatus.RETRYABLE_FAILURE,
        http_status=503,
        raw_content_hash=None,
        raw_blob_key=None,
        attempts=1,
    )
    rec1_ok = _manifest_record(target_id="1001", endpoint="event", attempts=2)
    rec2_ok = _manifest_record(target_id="1001", endpoint="lineups", attempts=1)
    other_scope_rec = _manifest_record(
        tournament_id="8", season_id="77559", target_id="2002", endpoint="event"
    )

    # upsert_many deduplicates duplicate keys (keep_last) and handles multiple scopes
    store.upsert_many([rec1_retry, rec2_ok, rec1_ok, other_scope_rec])
    table_after_first = pywriter.load_table("ops", "sofascore_capture_manifest")
    snaps_after_first = len(list(table_after_first.snapshots()))
    assert set(table_after_first.inspect.files()["content"].to_pylist()) == {0}

    # Exact repeat is idempotent: 0 new Iceberg snapshots
    store.upsert_many([rec1_ok, rec2_ok])
    assert (
        len(list(pywriter.load_table("ops", "sofascore_capture_manifest").snapshots()))
        == snaps_after_first
    )

    # Preload scope: 1 scan loads scope ("17", "76986"); subsequent hits/misses do 0 scans
    reader_store = PyIcebergManifestStore(pywriter, ensure_table=False)
    scan_calls = []
    real_scan_keys = pywriter.scan_keys

    def counting_scan_keys(*args, **kwargs):
        scan_calls.append((args, kwargs))
        return real_scan_keys(*args, **kwargs)

    monkeypatch.setattr(pywriter, "scan_keys", counting_scan_keys)

    assert preload_manifest_scope(reader_store, "17", "76986") == 2
    assert len(scan_calls) == 1
    assert reader_store.get(rec1_ok.key) == rec1_ok
    assert reader_store.get(rec2_ok.key) == rec2_ok
    missing_in_scope = ManifestKey("17", "76986", "event", "9999", "shotmap", "final")
    assert reader_store.get(missing_in_scope) is None
    assert len(scan_calls) == 1

    # Out-of-scope get performs 1 targeted scan
    assert reader_store.get(other_scope_rec.key) == other_scope_rec
    assert len(scan_calls) == 2

    # refresh_manifest_scope picks up external commits while flushing local pending buffer
    batched = BatchingManifestStore(reader_store, max_pending=50)
    rec3_pending = _manifest_record(target_id="1001", endpoint="shotmap")
    batched.upsert(rec3_pending)
    rec4_external = _manifest_record(target_id="1001", endpoint="incidents")
    store.upsert(rec4_external)

    assert refresh_manifest_scope(batched, "17", "76986") == 4
    assert batched.get(rec3_pending.key) == rec3_pending
    assert batched.get(rec4_external.key) == rec4_external
    assert len(batched.list_for_scope("17", "76986")) == 4
    assert len(reader_store.list_for_run("run-1")) == 5
    assert trino_accounting.snapshot() == {"select": 0, "merge": 0, "other": 0}


@pytest.mark.unit
def test_pyiceberg_manifest_store_fails_closed_on_duplicate_natural_key(
    monkeypatch, tmp_path
):
    pywriter = _setup_zero_trino_env(monkeypatch, tmp_path)
    store = PyIcebergManifestStore(pywriter)
    rec = _manifest_record(target_id="1001", endpoint="event")
    row = manifest_to_row(rec)
    # Force two raw append snapshots with the same 6-column key (no natural_key dedup)
    for idx in range(2):
        dup_row = dict(row, attempts=idx + 1)
        pywriter.commit_batch(
            [dup_row],
            WriteSpec(
                database="ops",
                table="sofascore_capture_manifest",
                mode="append",
                natural_key=(),
                scope_filter={"source_tournament_id": "17", "source_season_id": "76986"},
                source="sofascore",
            ),
        )

    fresh_store = PyIcebergManifestStore(pywriter, ensure_table=False)
    with pytest.raises(RuntimeError, match="natural key is duplicated"):
        fresh_store.get(rec.key)
    with pytest.raises(RuntimeError, match="natural key is duplicated"):
        fresh_store.preload_scope("17", "76986")


@pytest.mark.unit
def test_refresh_lane_reads_and_schedule_upsert_without_delete_files(
    monkeypatch, tmp_path
):
    from dags.scripts import run_sofascore_schedule_refresh as refresh

    pywriter = _setup_zero_trino_env(monkeypatch, tmp_path)
    scraper = SofaScoreScraper()
    scraper._iceberg_writer = SofaScoreIcebergWriter(pyiceberg_writer=pywriter)

    now = 1_800_000_000.0
    t_old = datetime(2026, 12, 18, 10, 0, 0)
    t_new = datetime(2026, 12, 18, 12, 0, 0)

    current_slugs = sorted(refresh.current_season_slugs())
    cur_season = current_slugs[0]

    # Seed initial schedule rows, including a game ("2") that will transition
    # from stale non-terminal -> finished via upsert_scope
    sched_batch_1 = pd.DataFrame(
        [
            {
                "league": "SS-17",
                "season": cur_season,
                "season_id": 76986.0,
                "game_id": 1,
                "status_type": "finished",
                "start_timestamp": now - 2 * 3600,
                "changes_change_timestamp": now - 300,
                "_ingested_at": t_old,
            },
            {
                "league": "SS-17",
                "season": cur_season,
                "season_id": 76986.0,
                "game_id": 2,
                "status_type": "notstarted",
                "start_timestamp": now - 20 * 86400,
                "changes_change_timestamp": None,
                "_ingested_at": t_old,
            },
            {
                "league": "SS-17",
                "season": cur_season,
                "season_id": 76986.0,
                "game_id": 3,
                "status_type": "finished",
                "start_timestamp": now - 40 * 3600,
                "changes_change_timestamp": None,
                "_ingested_at": t_old,
            },
            {
                "league": "SS-17",
                "season": cur_season,
                "season_id": 76986.0,
                "game_id": 4,
                "status_type": "finished",
                "start_timestamp": now - 5 * 3600,
                "changes_change_timestamp": None,
                "_ingested_at": t_old,
            },
            # Overdue stuck game in SS-23 (10 hours ago, still inprogress)
            {
                "league": "SS-23",
                "season": cur_season,
                "season_id": 88001.0,
                "game_id": 10,
                "status_type": "inprogress",
                "start_timestamp": now - 10 * 3600,
                "changes_change_timestamp": None,
                "_ingested_at": t_old,
            },
            # Future-only unplayed fixture in SS-31 (not known, not played, not due)
            {
                "league": "SS-31",
                "season": cur_season,
                "season_id": 99001.0,
                "game_id": 20,
                "status_type": "notstarted",
                "start_timestamp": now + 72 * 3600,
                "changes_change_timestamp": None,
                "_ingested_at": t_old,
            },
        ]
    )
    scraper.save_to_iceberg(
        df=sched_batch_1,
        table_name="sofascore_schedule",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "game_id"],
    )

    # Update game 2 to finished via write_schedule_rows -> copy-on-write upsert_scope
    refresh.write_schedule_rows(
        [
            {
                "league": "SS-17",
                "season": cur_season,
                "season_id": 76986.0,
                "game_id": 2,
                "status_type": "finished",
                "start_timestamp": now - 20 * 86400,
                "changes_change_timestamp": None,
                "_ingested_at": t_new,
            }
        ]
    )
    sched_tbl = pywriter.load_table("bronze", "sofascore_schedule")
    assert set(sched_tbl.inspect.files()["content"].to_pylist()) == {0}

    known, due, played = read_schedule_sweep_partitions(
        36, grace_hours=6, pywriter=pywriter, now_ts=now
    )
    assert known == {
        ("SS-17", cur_season): int(now - 2 * 3600),
        ("SS-23", cur_season): None,
    }
    assert due == {("SS-17", cur_season), ("SS-23", cur_season)}
    assert played == {("SS-17", cur_season), ("SS-23", cur_season)}

    # Game 2 in SS-17 was updated to finished, so only SS-23 remains overdue
    overdue_all = read_overdue_schedule_partitions(
        seasons={cur_season}, grace_hours=6, pywriter=pywriter, now_ts=now
    )
    assert overdue_all == {("SS-23", cur_season): int(now - 10 * 3600)}
    overdue_recent = read_overdue_schedule_partitions(
        seasons={cur_season},
        grace_hours=6,
        recent_days=7,
        pywriter=pywriter,
        now_ts=now,
    )
    assert overdue_recent == {("SS-23", cur_season): int(now - 10 * 3600)}

    # Mark game 1 completed in sofascore_match_capture_status and game 4 rejected as season_mismatch
    scraper.save_to_iceberg(
        df=scraper._add_metadata(
            pd.DataFrame(
                [
                    {
                        "league": "SS-17",
                        "season": cur_season,
                        "match_id": "1",
                        "capture_complete": True,
                    }
                ]
            ),
            "match_capture_status",
        ),
        table_name="sofascore_match_capture_status",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )
    scraper.save_to_iceberg(
        df=scraper._add_metadata(
            pd.DataFrame(
                [
                    {
                        "table_name": "sofascore_events",
                        "natural_key": "76986|4",
                        "run_id": "r-1",
                        "reason_code": "season_mismatch",
                        "league": "SS-17",
                        "season": cur_season,
                    }
                ]
            ),
            "rejected_rows",
        ),
        table_name="sofascore_rejected_rows",
        partition_cols=["league", "season"],
        natural_keys=["table_name", "natural_key", "run_id"],
    )

    # Remaining pending finished games in SS-17 are game 2 (overdue deadline) and game 3 (overdue deadline);
    # add game 5 with an open deadline to verify both open and overdue aggregations.
    refresh.write_schedule_rows(
        [
            {
                "league": "SS-17",
                "season": cur_season,
                "season_id": 76986.0,
                "game_id": 5,
                "status_type": "finished",
                "start_timestamp": now - 3 * 3600,
                "changes_change_timestamp": None,
                "_ingested_at": t_new,
            }
        ]
    )
    expected_open_dl = match_deadline(now - 3 * 3600, None)
    expected_overdue_dl = match_deadline(now - 40 * 3600, None)

    pending_rows = read_pending_refresh_partitions(pywriter=pywriter, now_ts=now)
    assert pending_rows == [
        (
            "SS-17",
            cur_season,
            3,  # games 2, 3, 5 (game 1 completed, game 4 season_mismatch)
            expected_open_dl,
            1,
            76986,
            expected_overdue_dl,
        )
    ]

    # Season fields census joins ongoing schedule partitions with max(_ingested_at) of league_table
    lt_time = datetime(2026, 12, 19, 8, 30, 0)
    lt_df = scraper._add_metadata(
        pd.DataFrame(
            [{"league": "SS-17", "season": cur_season, "group": "ALL", "team_id": "100"}]
        ),
        "league_table",
    )
    lt_df["_ingested_at"] = lt_time
    scraper._iceberg_writer.write_dataframe(
        df=lt_df,
        database="bronze",
        table="sofascore_league_table",
        partition_spec=[("league", "identity"), ("season", "identity")],
        add_metadata=False,
        source="sofascore",
        merge_keys=["league", "season", "group", "team_id"],
    )
    census = read_season_fields_census(window_hours=36, pywriter=pywriter, now_ts=now)
    assert census == [
        ("SS-17", cur_season, lt_time),
        ("SS-23", cur_season, None),
    ]
    assert trino_accounting.snapshot() == {"select": 0, "merge": 0, "other": 0}


@pytest.mark.unit
def test_backfill_history_inventory_collect_runs_zero_trino_on_sql_catalog(
    monkeypatch, tmp_path
):
    pywriter = _setup_zero_trino_env(monkeypatch, tmp_path)
    scraper = SofaScoreScraper()
    scraper._iceberg_writer = SofaScoreIcebergWriter(pyiceberg_writer=pywriter)
    manifest_store = PyIcebergManifestStore(pywriter)

    now = datetime.now(timezone.utc).timestamp()

    # Schedule for SS-17 / 2526 (tid=17, sid=76986): 2 finished games (101 closed, 102 missing shotmap), 0 future
    scraper.save_to_iceberg(
        df=scraper._add_metadata(
            pd.DataFrame(
                [
                    {
                        "league": "SS-17",
                        "season": "2526",
                        "season_id": 76986.0,
                        "game_id": 101,
                        "status_type": "finished",
                        "start_timestamp": now - 86400,
                    },
                    {
                        "league": "SS-17",
                        "season": "2526",
                        "season_id": 76986.0,
                        "game_id": 102,
                        "status_type": "finished",
                        "start_timestamp": now - 43200,
                    },
                ]
            ),
            "schedule",
        ),
        table_name="sofascore_schedule",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "game_id"],
    )

    # Match capture status: both 101 and 102 marked capture_complete=True,
    # but manifest only has all 5 endpoints terminal for 101 (4 for 102) -> only 101 is closed!
    scraper.save_to_iceberg(
        df=scraper._add_metadata(
            pd.DataFrame(
                [
                    {"league": "SS-17", "season": "2526", "match_id": "101", "capture_complete": True},
                    {"league": "SS-17", "season": "2526", "match_id": "102", "capture_complete": True},
                ]
            ),
            "match_capture_status",
        ),
        table_name="sofascore_match_capture_status",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )

    records = [
        _manifest_record(tournament_id="17", season_id="76986", target_id="101", endpoint=ep)
        for ep in EVENT_PATHS
    ] + [
        _manifest_record(tournament_id="17", season_id="76986", target_id="102", endpoint=ep)
        for ep in EVENT_PATHS
        if ep != "shotmap"
    ]
    manifest_store.upsert_many(records)

    # July cohort match (103) in sofascore_match_stats ingested in July 2026 without sofascore_events
    july_df = scraper._add_metadata(
        pd.DataFrame(
            [
                {
                    "league": "SS-17",
                    "season": "2526",
                    "match_id": "103",
                    "period": "ALL",
                    "stat_group": "Match overview",
                    "statistic_key": "ballPossession",
                }
            ]
        ),
        "match_stats",
    )
    july_df["_ingested_at"] = datetime(2026, 7, 15, 12, 0, 0)
    scraper._iceberg_writer.write_dataframe(
        df=july_df,
        database="bronze",
        table="sofascore_match_stats",
        partition_spec=[("league", "identity"), ("season", "identity")],
        add_metadata=False,
        source="sofascore",
        merge_keys=["league", "season", "match_id", "period", "stat_group", "statistic_key"],
    )

    snapshot = {
        "campaign_id": "camp-1",
        "tournaments": [
            {
                "unique_tournament_id": 17,
                "capture_key": "SS-17",
                "seasons": [
                    {"source_season_id": 76986, "canonical_season": "2526"},
                ],
            }
        ],
    }
    registry_path = tmp_path / "tournaments.json"
    registry_path.write_text(json.dumps({"tournaments": []}), encoding="utf-8")
    result_dir = tmp_path / "results"
    result_dir.mkdir()
    (result_dir / "17-76986.json").write_text(
        json.dumps(
            {
                "tournament_id": 17,
                "source_season_id": 76986,
                "phases": [{"phase": "season", "status": "success"}],
            }
        ),
        encoding="utf-8",
    )

    inv = history_inventory.collect(
        snapshot,
        result_dir=result_dir,
        checkpoint_path=tmp_path / "controller.json",
        registry_path=registry_path,
    )
    scopes_by_pair = {(s["tournament_id"], s["season_id"]): s for s in inv["scopes"]}
    scope_17 = scopes_by_pair[(17, 76986)]
    assert scope_17["finished"] == 2
    assert scope_17["closed"] == 1
    assert scope_17["ongoing"] is False
    assert scope_17["schedule_complete"] is True
    assert scope_17["july_match_ids"] == ["103"]
    assert trino_accounting.snapshot() == {"select": 0, "merge": 0, "other": 0}


@pytest.mark.unit
def test_players_universe_runner_probes_and_traffic_telemetry_zero_trino(
    monkeypatch, tmp_path
):
    from dags.scripts import prepare_sofascore_workload as planner
    from dags.scripts import run_sofascore_scraper as runner

    pywriter = _setup_zero_trino_env(monkeypatch, tmp_path)
    scraper = SofaScoreScraper()
    scraper._iceberg_writer = SofaScoreIcebergWriter(pyiceberg_writer=pywriter)

    # Empty catalog returns [] when no player tables exist yet
    assert scraper._resolve_player_ids_from_bronze("SS-767", "2024") == []

    # Materialize real match lineups and incidents from golden fixtures (14023925)
    match_id = "14023925"
    fixtures_dir = REPO_ROOT / "tests/fixtures"
    lineups_payload = json.loads(
        (fixtures_dir / f"sofascore_event_{match_id}_lineups.json").read_text(encoding="utf-8")
    )
    incidents_payload = json.loads(
        (fixtures_dir / f"sofascore_event_{match_id}_incidents.json").read_text(encoding="utf-8")
    )

    rating_rows = [
        dict(row, league="SS-767", season="2024")
        for side in ("home", "away")
        for row in SofaScoreScraper._flatten_lineup_side(
            match_id, side, lineups_payload.get(side) or {}
        )
    ]
    lineup_rows = [
        {k: v for k, v in row.items() if k != "rating"} for row in rating_rows
    ]
    incident_rows = [
        dict(row, league="SS-767", season="2024")
        for row in SofaScoreScraper._flatten_incidents(match_id, incidents_payload)
    ]
    # Add a synthetic incident actor stored as float64 (nullable pandas int -> float64 -> Iceberg double)
    incident_rows.append(
        {
            "league": "SS-767",
            "season": "2024",
            "match_id": match_id,
            "incident_id": "synthetic-sub",
            "incident_order": 999,
            "incident_type": "substitution",
            "player_in_id": 9876543.0,
            "assist1_id": 8765432.0,
        }
    )

    scraper.save_to_iceberg(
        df=scraper._add_metadata(pd.DataFrame(lineup_rows), "lineups"),
        table_name="sofascore_lineups",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id", "player_id"],
    )
    scraper.save_to_iceberg(
        df=scraper._add_metadata(pd.DataFrame(incident_rows), "incidents"),
        table_name="sofascore_incidents",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id", "incident_id"],
    )

    resolved_players = scraper._resolve_player_ids_from_bronze("SS-767", "2024")
    assert "9876543" in resolved_players
    assert "8765432" in resolved_players
    assert all("." not in pid and "E" not in pid for pid in resolved_players)
    assert resolved_players == sorted(set(resolved_players))
    assert len(scraper._resolve_player_ids_from_bronze("SS-767", "2024", limit=3)) == 3

    # Seed shared canonical season schedule (two native source_season_ids under '2026', #1577/#2468)
    now = datetime.now(timezone.utc).timestamp()
    scraper.save_to_iceberg(
        df=scraper._add_metadata(
            pd.DataFrame(
                [
                    {
                        "league": "SS-13614",
                        "season": "2026",
                        "season_id": 98037.0,
                        "game_id": 16478404,
                        "status_type": "finished",
                        "start_timestamp": now - 7200,
                        "changes_change_timestamp": None,
                    },
                    {
                        "league": "SS-13614",
                        "season": "2026",
                        "season_id": 98037.0,
                        "game_id": 16478405,
                        "status_type": "finished",
                        "start_timestamp": now - 3600,
                        "changes_change_timestamp": None,
                    },
                    {
                        "league": "SS-13614",
                        "season": "2026",
                        "season_id": 95576.0,
                        "game_id": 15000001,
                        "status_type": "finished",
                        "start_timestamp": now - 86400,
                        "changes_change_timestamp": None,
                    },
                ]
            ),
            "schedule",
        ),
        table_name="sofascore_schedule",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "game_id"],
    )

    assert planner._finished_match_ids("SS-13614", "2026", 98037) == {
        "16478404",
        "16478405",
    }
    deadlines = planner._finished_match_deadlines("SS-13614", "2026", 98037)
    assert set(deadlines) == {"16478404", "16478405"}
    # Ordered by max(start_timestamp) DESC -> 16478405 first
    assert runner._resolve_match_ids_from_bronze(
        "SS-13614", "2026", None, source_season_id=98037
    ) == ["16478405", "16478404"]
    assert runner._resolve_match_ids_from_bronze(
        "SS-13614", "2026", 1, source_season_id=98037
    ) == ["16478405"]

    # Unstarted season presence probe (#1109)
    scraper.save_to_iceberg(
        df=scraper._add_metadata(
            pd.DataFrame(
                [
                    {
                        "league": "SS-500",
                        "season": "2027",
                        "season_id": 99999.0,
                        "game_id": 50001,
                        "status_type": "notstarted",
                        "start_timestamp": now + 48 * 3600,
                    }
                ]
            ),
            "schedule",
        ),
        table_name="sofascore_schedule",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "game_id"],
    )
    assert read_schedule_is_pending("SS-500", "2027", pywriter=pywriter, now_ts=now) is True
    assert read_schedule_is_pending("SS-999", "2027", pywriter=pywriter, now_ts=now) is False

    # Published capture status probe (#1957)
    scraper.save_to_iceberg(
        df=scraper._add_metadata(
            pd.DataFrame(
                [
                    {
                        "league": "SS-13614",
                        "season": "2026",
                        "match_id": "16478404",
                        "capture_complete": True,
                    },
                    {
                        "league": "SS-13614",
                        "season": "2026",
                        "match_id": "16478405",
                        "capture_complete": False,
                    },
                ]
            ),
            "match_capture_status",
        ),
        table_name="sofascore_match_capture_status",
        partition_cols=["league", "season"],
        natural_keys=["league", "season", "match_id"],
    )
    assert read_published_capture_status_ids(
        "SS-13614", "2026", ["16478404", "16478405", "999"], pywriter=pywriter
    ) == {"16478404"}

    # Passive ops.proxy_traffic_runs telemetry via PyIceberg
    assert (
        record_sofascore_traffic_pyiceberg(
            {
                "source": "sofascore",
                "provider_metered_bytes": 2 * 1024 * 1024,
                "entity": "match_capture",
                "requests": 10,
                "retries": 1,
                "failures": 0,
            },
            dag_run_id="scheduled__2026-12-19",
            pywriter=pywriter,
        )
        is True
    )
    traffic_rows = pywriter.scan_table("ops", "proxy_traffic_runs").to_pylist()
    assert len(traffic_rows) == 1
    assert traffic_rows[0]["source"] == "sofascore"
    assert traffic_rows[0]["total_mb"] == 2.0
    assert traffic_rows[0]["request_count"] == 10
    assert trino_accounting.snapshot() == {"select": 0, "merge": 0, "other": 0}


@pytest.mark.unit
def test_resolve_player_ids_respects_custom_non_pyiceberg_writer_parity(monkeypatch):
    """If a scraper instance swaps _iceberg_writer for a non-PyIceberg writer, read agrees with save."""
    from types import SimpleNamespace
    import scrapers.sofascore.iceberg_reads as iceberg_reads

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    scraper = SofaScoreScraper(leagues=["ENG-Premier League"], seasons=[2025])
    scraper._iceberg_writer = SimpleNamespace(catalog="iceberg")
    monkeypatch.setattr(
        iceberg_reads,
        "read_observed_player_ids",
        lambda *a, **kw: (_ for _ in ()).throw(
            AssertionError("PyIceberg read must not run when _iceberg_writer lacks uses_pyiceberg")
        ),
    )
    try:
        import trino.dbapi

        monkeypatch.setattr(
            trino.dbapi,
            "connect",
            lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("expected trino fallback")),
        )
    except ImportError:
        pytest.skip("trino client not installed")

    with pytest.raises(RuntimeError, match="expected trino fallback"):
        scraper._resolve_player_ids_from_bronze("SS-17", "2526")


@pytest.mark.unit
def test_iter_projected_batches_chunks_plan_files_and_prunes_history_scans(
    tmp_path: Path, monkeypatch
):
    """Streaming scans must bound in-flight FileScanTasks and push down July/partition predicates."""
    import pyiceberg.io.pyarrow as pio
    from scrapers.sofascore import iceberg_reads

    pywriter = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))

    # Write 5 separate data files into bronze.sofascore_match_stats across June, July, Aug, Sep
    stats_schema = pa.schema(
        [
            pa.field("league", pa.string()),
            pa.field("season", pa.string()),
            pa.field("match_id", pa.string()),
            pa.field("statistic_key", pa.string()),
            pa.field("_ingested_at", pa.timestamp("us")),
        ]
    )
    pywriter.ensure_table("bronze", "sofascore_match_stats", stats_schema, partition_columns=("league", "season"))
    stats_batches = [
        # June + July on m_june -> min is June -> must NOT be in July cohort
        [{"league": "SS-17", "season": "2526", "match_id": "m_june", "statistic_key": "k1", "_ingested_at": datetime(2026, 6, 30, 23, 0)}],
        [{"league": "SS-17", "season": "2526", "match_id": "m_june", "statistic_key": "k2", "_ingested_at": datetime(2026, 7, 2, 10, 0)}],
        # July + Sep on m_july -> min is July -> MUST be in July cohort even with Sep pruned
        [{"league": "SS-17", "season": "2526", "match_id": "m_july", "statistic_key": "k1", "_ingested_at": datetime(2026, 7, 15, 12, 0)}],
        [{"league": "SS-17", "season": "2526", "match_id": "m_july", "statistic_key": "k2", "_ingested_at": datetime(2026, 9, 1, 12, 0)}],
        # August-only on m_aug -> file must be pruned by _ingested_at < 2026-08-01
        [{"league": "SS-8", "season": "2627", "match_id": "m_aug", "statistic_key": "k1", "_ingested_at": datetime(2026, 8, 5, 12, 0)}],
    ]
    for idx, rows in enumerate(stats_batches):
        pywriter.commit_batch(
            rows,
            WriteSpec(
                database="bronze",
                table="sofascore_match_stats",
                mode="append",
                natural_key=("league", "season", "match_id", "statistic_key"),
                scope_filter={},
                source="sofascore",
                batch_id=f"stats-b{idx}",
            ),
        )

    # 1. Verify _iter_projected_batches chunks plan_files() by task_batch_size=2
    chunk_sizes: list[int] = []
    orig_to_rb = pio.ArrowScan.to_record_batches

    def spy_to_rb(self, tasks):
        task_list = list(tasks)
        chunk_sizes.append(len(task_list))
        return orig_to_rb(self, task_list)

    monkeypatch.setattr(pio.ArrowScan, "to_record_batches", spy_to_rb)
    stream = iceberg_reads._iter_projected_batches(
        pywriter,
        "bronze",
        "sofascore_match_stats",
        ("league", "season", "match_id"),
        task_batch_size=2,
    )
    assert stream is not None
    total_rows = sum(n for n, _cols in stream)
    assert total_rows == 5
    assert chunk_sizes == [2, 2, 1]

    # 2. Seed events (one in SS-17/2526, one in unrelated SS-99/1819) and verify pushdown pruning
    ev_schema = pa.schema(
        [
            pa.field("league", pa.string()),
            pa.field("season", pa.string()),
            pa.field("match_id", pa.string()),
        ]
    )
    pywriter.ensure_table("bronze", "sofascore_events", ev_schema, partition_columns=("league", "season"))
    for idx, row in enumerate(
        [
            {"league": "SS-17", "season": "2526", "match_id": "m_july"},
            {"league": "SS-99", "season": "1819", "match_id": "m_old"},
        ]
    ):
        pywriter.commit_batch(
            [row],
            WriteSpec(
                database="bronze",
                table="sofascore_events",
                mode="append",
                natural_key=("league", "season", "match_id"),
                scope_filter={},
                source="sofascore",
                batch_id=f"ev-b{idx}",
            ),
        )

    planned_counts: list[int] = []

    def spy_to_rb_counts(self, tasks):
        task_list = list(tasks)
        planned_counts.append(len(task_list))
        return orig_to_rb(self, task_list)

    monkeypatch.setattr(pio.ArrowScan, "to_record_batches", spy_to_rb_counts)
    scope_rows, july_rows = iceberg_reads.read_history_inventory_rows(
        aliases_map={"SS-17": 17, "SS-8": 8, "SS-99": 99},
        pywriter=pywriter,
    )
    assert scope_rows == []
    # Only m_july is in the July cohort, with has_event=True; m_june and m_aug excluded
    assert july_rows == [(17, "2526", "m_july", True, False, None, None)]
    # match_stats pruned the Aug and Sep files (3 of 5 files scanned), events pruned SS-99/1819 (1 of 2 files)
    assert planned_counts == [3, 1]


@pytest.mark.unit
def test_schedule_partition_dedup_prunes_non_ss_and_seasons(tmp_path: Path, monkeypatch):
    """Schedule streaming dedups per partition, skips non-SS partitions, and pushes down season filters."""
    import pyiceberg.io.pyarrow as pio
    from scrapers.sofascore import iceberg_reads

    pywriter = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    sched_schema = pa.schema(
        [
            pa.field("league", pa.string()),
            pa.field("season", pa.string()),
            pa.field("game_id", pa.string()),
            pa.field("status_type", pa.string()),
            pa.field("start_timestamp", pa.float64()),
            pa.field("_ingested_at", pa.timestamp("us")),
        ]
    )
    pywriter.ensure_table(
        "bronze",
        "sofascore_schedule",
        sched_schema,
        partition_columns=("league", "season"),
    )
    now = 1_760_000_000.0
    t_old = datetime(2026, 12, 18, 10, 0)
    t_new = datetime(2026, 12, 19, 10, 0)
    # 4 separate files: 2 in SS-17/2627 (same game_id updated from notstarted -> finished),
    # 1 in SS-17/2425 (historical season), 1 in legacy ENG-Premier League/2627 (non-SS).
    batches = [
        [{"league": "SS-17", "season": "2627", "game_id": "10", "status_type": "notstarted", "start_timestamp": now - 10 * 3600, "_ingested_at": t_old}],
        [{"league": "SS-17", "season": "2627", "game_id": "10", "status_type": "finished", "start_timestamp": now - 10 * 3600, "_ingested_at": t_new}],
        [{"league": "SS-17", "season": "2425", "game_id": "20", "status_type": "notstarted", "start_timestamp": now - 10 * 3600, "_ingested_at": t_new}],
        [{"league": "ENG-Premier League", "season": "2627", "game_id": "30", "status_type": "notstarted", "start_timestamp": now - 10 * 3600, "_ingested_at": t_new}],
    ]
    for idx, rows in enumerate(batches):
        pywriter.commit_batch(
            rows,
            WriteSpec(
                database="bronze",
                table="sofascore_schedule",
                mode="append",
                natural_key=("league", "season", "game_id", "status_type"),
                scope_filter={},
                source="sofascore",
                batch_id=f"sched-b{idx}",
            ),
        )

    orig_to_rb = pio.ArrowScan.to_record_batches
    opened_files: list[int] = []

    def spy_to_rb(self, tasks):
        task_list = list(tasks)
        opened_files.append(len(task_list))
        return orig_to_rb(self, task_list)

    monkeypatch.setattr(pio.ArrowScan, "to_record_batches", spy_to_rb)

    # read_overdue_schedule_partitions(seasons={"2627"}):
    # - prunes 2425 at Iceberg level (In("season", ["2627"]))
    # - skips ENG-Premier League partition before opening S3 file (ss_only=True)
    # - deduplicates both files of SS-17/2627 together so game 10 resolves to "finished" (not overdue)
    overdue = iceberg_reads.read_overdue_schedule_partitions(
        seasons={"2627"},
        grace_hours=6,
        pywriter=pywriter,
        now_ts=now,
    )
    assert overdue == {}
    assert opened_files == [2]

    # Verify ss_only=False still reads ENG-Premier League and all 3 partitions across bounded chunks
    opened_files.clear()
    all_recs = list(
        iceberg_reads._iter_latest_schedule_records(
            pywriter,
            ss_only=False,
            extra_columns=("status_type",),
            task_batch_size=2,
        )
        or ()
    )
    assert {(r["league"], r["season"], r["game_id"], r["status_type"]) for r in all_recs} == {
        ("SS-17", "2627", "10", "finished"),
        ("SS-17", "2425", "20", "notstarted"),
        ("ENG-Premier League", "2627", "30", "notstarted"),
    }
    assert sorted(opened_files) == [2, 2]

    # Single-pass read_schedule_sweep_state returns exact parity with individual readers in 1 scan
    scan_calls = 0
    orig_iter_sched = iceberg_reads._iter_latest_schedule_records

    def counting_iter_sched(*args, **kwargs):
        nonlocal scan_calls
        scan_calls += 1
        return orig_iter_sched(*args, **kwargs)

    monkeypatch.setattr(iceberg_reads, "_iter_latest_schedule_records", counting_iter_sched)
    known, due, played, ov_all, ov_rec = iceberg_reads.read_schedule_sweep_state(
        36,
        seasons={"2425", "2627"},
        grace_hours=6,
        recent_days=7,
        pywriter=pywriter,
        now_ts=now,
    )
    assert scan_calls == 1
    assert (known, due, played) == iceberg_reads.read_schedule_sweep_partitions(
        36, grace_hours=6, pywriter=pywriter, now_ts=now
    )
    assert ov_all == iceberg_reads.read_overdue_schedule_partitions(
        seasons={"2425", "2627"}, grace_hours=6, pywriter=pywriter, now_ts=now
    )
    assert ov_rec == iceberg_reads.read_overdue_schedule_partitions(
        seasons={"2425", "2627"}, grace_hours=6, recent_days=7, pywriter=pywriter, now_ts=now
    )
