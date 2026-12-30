"""Offline SqlCatalog unit tests for WhoScored Zero-Trino PyIceberg Bronze (#2726)."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

from scrapers.base.pyiceberg_writer import (
    CompletenessGuardError,
    PyIcebergBronzeWriter,
)
from scrapers.whoscored import history
from scrapers.whoscored.catalog import (
    CatalogCompetition,
    CatalogSeason,
    WhoScoredCatalog,
)
from scrapers.whoscored.domain import SeasonFormat, WhoScoredScope
from scrapers.whoscored.repository import (
    BatchConflict,
    CATALOG_MANIFEST_TABLE,
    EVENT_TYPE_DICTIONARY_TABLE,
    IncidentsCompletenessError,
    MATCH_MANIFEST_TABLE,
    MATCH_REFRESH_DAYS,
    ManifestFailure,
    MatchCommit,
    NOT_AVAILABLE_REPROBE_HOURS,
    PREVIEW_MANIFEST_TABLE,
    PROFILE_MANIFEST_TABLE,
    PROFILE_VERSIONS_TABLE,
    PreviewCommit,
    PreviewFailure,
    ProfileCandidateCapacityExceeded,
    ProfileCommit,
    STAGE_XG_FEED_POLICY,
    ScheduleCompletenessError,
    WHOSCORED_ALL_TABLE_CONTRACTS,
    WHOSCORED_BUSINESS_TABLES,
    WHOSCORED_MANIFEST_COLUMN_CONTRACTS,
    WhoScoredRepository,
    WhoScoredScopeRowSpool,
    catalog_payload_sha256,
    catalog_raw_provenance_sha256,
)
from scrapers.whoscored.trino import WhoScoredWriter, _iceberg_type_to_sql
from scrapers.whoscored.trino_budget import TrinoBudget


@pytest.fixture(autouse=True)
def _forbid_trino_and_budget(monkeypatch, tmp_path):
    """Prove every test runs 100% Zero-Trino and without TrinoBudget waits."""
    monkeypatch.delenv("TRINO_SRC_WHOSCORED_PASSWORD", raising=False)
    monkeypatch.delenv("WHOSCORED_BRONZE_WRITER", raising=False)
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(
        "trino.dbapi.connect",
        lambda *a, **kw: pytest.fail(
            f"Unexpected Trino connection in Zero-Trino mode: {a!r} {kw!r}"
        ),
    )
    monkeypatch.setattr(
        TrinoBudget,
        "statement",
        lambda *a, **kw: pytest.fail("Unexpected TrinoBudget.statement call"),
    )
    monkeypatch.setattr(
        TrinoBudget,
        "snapshot",
        lambda *a, **kw: pytest.fail("Unexpected TrinoBudget.snapshot call"),
    )


def _make_catalog_factory(tmp_path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "whoscored_sql_test",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return factory


def _make_repo(tmp_path) -> WhoScoredRepository:
    return WhoScoredRepository(catalog_factory=_make_catalog_factory(tmp_path))


def _sample_events(count: int = 95, *, max_min: int = 94) -> tuple[dict, ...]:
    return tuple(
        {
            "source_event_id": 10_000 + idx,
            "opta_event_id": 50_000 + idx,
            "team_event_id": idx + 1,
            "team_id": 13 if idx % 2 == 0 else 14,
            "team": "Arsenal" if idx % 2 == 0 else "Chelsea",
            "player_id": 101 if idx % 2 == 0 else 202,
            "player": "Saka" if idx % 2 == 0 else "Palmer",
            "period": "FirstHalf" if idx < 45 else "SecondHalf",
            "minute": min(idx, max_min),
            "second": 12.5,
            "expanded_minute": max_min if idx == count - 1 else min(idx, max_min - 1),
            "type": "Pass",
            "outcome_type": "Successful",
            "x": 52.3,
            "y": 48.1,
            "is_touch": True,
            "is_shot": False,
            "is_goal": False,
            "qualifiers": "[]",
        }
        for idx in range(count)
    )


def _sample_match_commit(
    *,
    league: str = "ENG-Premier League",
    season: str = "2526",
    game_id: int = 1800001,
    payload_sha256: str = "a" * 64,
    kickoff: datetime = datetime(2026, 9, 10, 15, 0),
    fetched_at: datetime = datetime(2026, 9, 11, 10, 0),
    events_count: int = 95,
    player_ids: tuple[int, int] = (101, 202),
) -> MatchCommit:
    events = _sample_events(events_count)
    lineups = (
        {
            "team_id": 13,
            "team": "Arsenal",
            "side": "home",
            "player_id": player_ids[0],
            "player": "Saka",
            "shirt_no": 7.0,
            "position": "AMR",
            "is_starter": True,
            "is_man_of_the_match": True,
            "minutes_played": 90.0,
            "rating": 8.2,
        },
        {
            "team_id": 14,
            "team": "Chelsea",
            "side": "away",
            "player_id": player_ids[1],
            "player": "Palmer",
            "shirt_no": 20.0,
            "position": "AMC",
            "is_starter": True,
            "is_man_of_the_match": False,
            "minutes_played": 90.0,
            "rating": 7.5,
        },
    )
    matches = (
        {
            "home_team_id": 13,
            "home_team": "Arsenal",
            "away_team_id": 14,
            "away_team": "Chelsea",
            "home_score": 2,
            "away_score": 1,
            "status": "FT",
            "status_code": 6,
            "expanded_max_minute": 94,
        },
    )
    subs = (
        {
            "side": "home",
            "team_id": 13,
            "team": "Arsenal",
            "player_id": 303,
            "player": "Trossard",
            "action": "sub_in",
            "expanded_minute": 75,
            "related_player_id": 304,
        },
    )
    return MatchCommit(
        game_id=game_id,
        league=league,
        season=season,
        game="Arsenal-Chelsea",
        payload_sha256=payload_sha256,
        raw_uri=f"s3://raw/matches/{game_id}.html.gz",
        events=events,
        lineups=lineups,
        lineups_available=True,
        transport_mode="direct",
        kickoff=kickoff,
        fetched_at=fetched_at,
        schedule_status=6,
        is_opta=True,
        datasets={"matches": matches, "substitutions": subs},
        dataset_statuses={
            "events": "available",
            "lineups": "available",
            "matches": "available",
            "substitutions": "available",
        },
    )


@pytest.mark.unit
def test_ensure_schema_creates_all_32_tables_with_exact_contracts_and_partitioning(
    tmp_path,
):
    repo = _make_repo(tmp_path)
    assert repo.uses_pyiceberg is True
    assert repo.trino is None
    assert repo.budget is None

    repo.ensure_schema()

    assert len(WHOSCORED_BUSINESS_TABLES) == 27
    assert len(WHOSCORED_MANIFEST_COLUMN_CONTRACTS) == 5
    assert len(WHOSCORED_ALL_TABLE_CONTRACTS) == 32

    unpartitioned = {
        "whoscored_competitions",
        "whoscored_seasons",
        "whoscored_stages",
        CATALOG_MANIFEST_TABLE,
        EVENT_TYPE_DICTIONARY_TABLE,
    }
    player_bucketed = {
        PROFILE_VERSIONS_TABLE,
        "whoscored_player_stage_participations",
        "whoscored_player_characteristics",
        PROFILE_MANIFEST_TABLE,
    }

    for table_name, expected_contract in WHOSCORED_ALL_TABLE_CONTRACTS.items():
        target = repo.pyiceberg_writer.load_table("bronze", table_name)
        actual_cols = {
            field.name: _iceberg_type_to_sql(field.field_type)
            for field in target.schema().fields
        }
        assert actual_cols == expected_contract, f"Schema mismatch on {table_name}"

        spec = target.spec()
        if table_name in unpartitioned:
            assert len(spec.fields) == 0, f"{table_name} must be unpartitioned"
        elif table_name in player_bucketed:
            assert len(spec.fields) == 1
            pf = spec.fields[0]
            assert isinstance(pf.transform, BucketTransform)
            assert pf.transform.num_buckets == 32
            source_col = target.schema().find_field(pf.source_id).name
            assert source_col == "player_id"
        else:
            assert len(spec.fields) == 2
            source_cols = [
                target.schema().find_field(pf.source_id).name
                for pf in spec.fields
            ]
            assert source_cols == ["league", "season"]
            assert all(
                isinstance(pf.transform, IdentityTransform) for pf in spec.fields
            )


@pytest.mark.unit
def test_schema_additive_evolution_preserves_legacy_extras_and_rejects_type_drift(
    tmp_path,
):
    factory = _make_catalog_factory(tmp_path)
    catalog = factory()
    catalog.create_namespace_if_not_exists("bronze")

    # Pre-seed whoscored_missing_players missing 'reason'/'status' + extra 'legacy_note'
    partial_schema = Schema(
        NestedField(1, "league", StringType(), required=False),
        NestedField(2, "season", StringType(), required=False),
        NestedField(3, "game", StringType(), required=False),
        NestedField(4, "game_id", LongType(), required=False),
        NestedField(5, "legacy_note", StringType(), required=False),
    )
    catalog.create_table(
        "bronze.whoscored_missing_players",
        schema=partial_schema,
        partition_spec=PartitionSpec(
            PartitionField(1, 1000, IdentityTransform(), "league"),
            PartitionField(2, 1001, IdentityTransform(), "season"),
        ),
    )

    repo = WhoScoredRepository(catalog_factory=factory)
    repo.ensure_schema()

    evolved = repo.pyiceberg_writer.load_table(
        "bronze", "whoscored_missing_players"
    )
    evolved_names = {f.name for f in evolved.schema().fields}
    assert "legacy_note" in evolved_names
    assert set(
        WHOSCORED_ALL_TABLE_CONTRACTS["whoscored_missing_players"]
    ).issubset(evolved_names)

    # Create a table with conflicting column type (event_type_code VARCHAR instead of BIGINT)
    catalog.drop_table(f"bronze.{EVENT_TYPE_DICTIONARY_TABLE}")
    bad_schema = Schema(
        NestedField(1, "dictionary_sha256", StringType(), required=False),
        NestedField(2, "event_type_code", StringType(), required=False),
    )
    catalog.create_table(
        f"bronze.{EVENT_TYPE_DICTIONARY_TABLE}", schema=bad_schema
    )
    with pytest.raises(ValueError, match="column types disagree with the contract"):
        repo._ensure_business_table_contract(EVENT_TYPE_DICTIONARY_TABLE)


@pytest.mark.unit
def test_whoscored_writer_modes_append_replace_scope_and_upsert_scope(tmp_path):
    writer = WhoScoredWriter(catalog_factory=_make_catalog_factory(tmp_path))
    assert writer.uses_pyiceberg() is True
    contracts = {
        "league": "VARCHAR",
        "season": "VARCHAR",
        "game_id": "BIGINT",
        "label": "VARCHAR",
        "_source": "VARCHAR",
        "_ingested_at": "TIMESTAMP(6)",
        "_batch_id": "VARCHAR",
    }
    part = [("league", "identity"), ("season", "identity")]

    # 1. append
    writer.write_dataframe(
        pd.DataFrame(
            [
                {"league": "L1", "season": "2526", "game_id": 1, "label": "a"},
                {"league": "L2", "season": "2526", "game_id": 9, "label": "other"},
            ]
        ),
        database="bronze",
        table="whoscored_custom_test",
        partition_spec=part,
        mode="append",
        column_contracts=contracts,
    )
    assert writer.table_exists("bronze", "whoscored_custom_test") is True

    # 2. replace_scope replaces only L1/2526, leaving L2/2526 intact
    writer.write_dataframe(
        pd.DataFrame(
            [
                {"league": "L1", "season": "2526", "game_id": 1, "label": "a2"},
                {"league": "L1", "season": "2526", "game_id": 2, "label": "b2"},
            ]
        ),
        database="bronze",
        table="whoscored_custom_test",
        partition_spec=part,
        mode="replace_scope",
        natural_key=("league", "season", "game_id"),
        scope_filter={"league": "L1", "season": "2526"},
        column_contracts=contracts,
    )
    # Completeness guard blocks catastrophic shrink when min_replace_ratio=0.8
    with pytest.raises(CompletenessGuardError):
        writer.write_dataframe(
            pd.DataFrame(
                [{"league": "L1", "season": "2526", "game_id": 1, "label": "shrink"}]
            ),
            database="bronze",
            table="whoscored_custom_test",
            partition_spec=part,
            mode="replace_scope",
            natural_key=("league", "season", "game_id"),
            scope_filter={"league": "L1", "season": "2526"},
            min_replace_ratio=0.8,
            column_contracts=contracts,
        )

    # 3. upsert_scope updates game_id=2 and inserts game_id=3 while keeping game_id=1
    writer.write_dataframe(
        pd.DataFrame(
            [
                {"league": "L1", "season": "2526", "game_id": 2, "label": "b3"},
                {"league": "L1", "season": "2526", "game_id": 3, "label": "c3"},
            ]
        ),
        database="bronze",
        table="whoscored_custom_test",
        partition_spec=part,
        mode="upsert_scope",
        natural_key=("league", "season", "game_id"),
        scope_filter={"league": "L1", "season": "2526"},
        column_contracts=contracts,
    )

    l1_rows = writer.scan_keys(
        "bronze",
        "whoscored_custom_test",
        ("game_id", "label"),
        scope_filter={"league": "L1", "season": "2526"},
    ).to_pylist()
    assert sorted((r["game_id"], r["label"]) for r in l1_rows) == [
        (1, "a2"),
        (2, "b3"),
        (3, "c3"),
    ]
    l2_rows = writer.scan_table(
        "bronze",
        "whoscored_custom_test",
        row_filter={"league": "L2", "season": "2526"},
    ).to_pylist()
    assert [(r["game_id"], r["label"]) for r in l2_rows] == [(9, "other")]


@pytest.mark.unit
def test_catalog_persist_lineage_and_idempotency_on_sql_catalog(tmp_path):
    repo = _make_repo(tmp_path)
    scope = WhoScoredScope(
        "ENG-Premier League", "2526", SeasonFormat.SPLIT_YEAR
    )
    comp_row = {
        "competition_id": "ENG-Premier League",
        "region_id": 252,
        "region_name": "England",
        "tournament_id": 2,
        "tournament_name": "Premier League",
        "eligibility": "included",
        "classification_reason": "senior_men",
        "classifier_version": "senior-men-v3",
    }
    season_row_1 = {
        "competition_id": "ENG-Premier League",
        "region_id": 252,
        "tournament_id": 2,
        "season_id": "2526",
        "source_season_id": 9155,
        "season_format": "split_year",
        "start": "2025-08-01",
        "end": "2026-05-31",
        "is_active": True,
        "eligibility": "included",
        "classification_reason": "inherited_from_tournament",
    }
    stage_rows_1 = [
        {
            "competition_id": "ENG-Premier League",
            "league": "ENG-Premier League",
            "season": "2526",
            "region_id": 252,
            "tournament_id": 2,
            "source_season_id": 9155,
            "stage_id": sid,
            "stage": "Premier League",
            "eligibility": "included",
            "classification_reason": "inherited_from_tournament",
        }
        for sid in (22001, 22002)
    ]
    catalog_v1 = WhoScoredCatalog.from_discovery_rows(
        [comp_row], [season_row_1], stage_rows_1
    )
    as_of_1 = date(2026, 10, 1)
    inputs_1 = [
        {
            "target_id": "whoscored:catalog:home",
            "url": "https://www.whoscored.com/",
            "raw_uri": "s3://raw/cat1.html.gz",
            "sha256": "1" * 64,
            "as_of_date": as_of_1.isoformat(),
        }
    ]
    prov_1 = catalog_raw_provenance_sha256(inputs_1)
    payload_1 = catalog_payload_sha256(catalog_v1.to_rows())

    batch_1 = repo.persist_discovered_catalog(
        catalog_v1,
        discovery_batch_id="wscat-test-001",
        raw_uri="s3://raw/cat1.html.gz",
        payload_sha256=payload_1,
        raw_inputs=inputs_1,
        raw_provenance_sha256=prov_1,
        discovery_mode="full_history",
        as_of_date=as_of_1,
        parent_catalog_batch_id=None,
        parent_catalog_payload_sha256=None,
        parent_catalog_raw_provenance_sha256=None,
    )
    # Idempotent retry does not duplicate rows
    assert (
        repo.persist_discovered_catalog(
            catalog_v1,
            discovery_batch_id="wscat-test-001",
            raw_uri="s3://raw/cat1.html.gz",
            payload_sha256=payload_1,
            raw_inputs=inputs_1,
            raw_provenance_sha256=prov_1,
            discovery_mode="full_history",
            as_of_date=as_of_1,
            parent_catalog_batch_id=None,
            parent_catalog_payload_sha256=None,
            parent_catalog_raw_provenance_sha256=None,
        )
        == batch_1
    )
    assert (
        repo.pyiceberg_writer.scan_table("bronze", CATALOG_MANIFEST_TABLE).num_rows
        == 1
    )
    assert (
        repo.pyiceberg_writer.scan_table("bronze", "whoscored_stages").num_rows
        == 2
    )

    gen_1, loaded_1 = repo.load_catalog_generation_snapshot()
    assert gen_1["catalog_batch_id"] == batch_1
    assert repo.latest_source_season_id("ENG-Premier League", "2526") == 9155
    assert repo.list_catalog_scopes(active_only=True) == [scope]
    assert loaded_1.to_rows() == catalog_v1.to_rows()

    # Incremental child generation referencing parent batch_1
    season_row_2 = {
        "competition_id": "ENG-Premier League",
        "region_id": 252,
        "tournament_id": 2,
        "season_id": "2627",
        "source_season_id": 9999,
        "season_format": "split_year",
        "is_active": True,
        "eligibility": "included",
        "classification_reason": "inherited_from_tournament",
    }
    stage_row_2 = {
        "competition_id": "ENG-Premier League",
        "league": "ENG-Premier League",
        "season": "2627",
        "region_id": 252,
        "tournament_id": 2,
        "source_season_id": 9999,
        "stage_id": 23001,
        "stage": "Premier League",
        "eligibility": "included",
        "classification_reason": "inherited_from_tournament",
    }
    catalog_v2 = WhoScoredCatalog.from_discovery_rows(
        [comp_row], [season_row_1, season_row_2], [*stage_rows_1, stage_row_2]
    )
    as_of_2 = date(2026, 10, 2)
    inputs_2 = [
        {
            "target_id": "whoscored:catalog:inc",
            "url": "https://www.whoscored.com/",
            "raw_uri": "s3://raw/cat2.html.gz",
            "sha256": "2" * 64,
            "as_of_date": as_of_2.isoformat(),
        }
    ]
    prov_2 = catalog_raw_provenance_sha256(inputs_2)
    payload_2 = catalog_payload_sha256(catalog_v2.to_rows())
    batch_2 = repo.persist_discovered_catalog(
        catalog_v2,
        discovery_batch_id="wscat-test-002",
        raw_uri="s3://raw/cat2.html.gz",
        payload_sha256=payload_2,
        raw_inputs=inputs_2,
        raw_provenance_sha256=prov_2,
        discovery_mode="incremental",
        as_of_date=as_of_2,
        parent_catalog_batch_id=batch_1,
        parent_catalog_payload_sha256=gen_1["catalog_payload_sha256"],
        parent_catalog_raw_provenance_sha256=gen_1[
            "catalog_raw_provenance_sha256"
        ],
    )
    gen_2, _ = repo.load_catalog_generation_snapshot()
    assert gen_2["catalog_batch_id"] == batch_2
    assert gen_2["parent_catalog_batch_id"] == batch_1
    assert repo.latest_source_season_id("ENG-Premier League", "2627") == 9999


@pytest.mark.unit
def test_scope_bundle_replace_scope_orphan_recovery_spool_and_xg_cleanup(
    tmp_path, monkeypatch
):
    repo = _make_repo(tmp_path)
    repo.ensure_schema()
    league, season = "ENG-Premier League", "2526"

    sched_rows = [
        {
            "league": league,
            "season": season,
            "game_id": 1001,
            "game": "A-B",
            "date": datetime(2026, 8, 15, 14, 0),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": True,
            "stage_id": 10,
        },
        {
            "league": league,
            "season": season,
            "game_id": 1002,
            "game": "C-D",
            "date": datetime(2026, 8, 16, 14, 0),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": True,
            "stage_id": 10,
        },
    ]
    incident_rows = [
        {
            "entity_key": f"inc-{gid}-{idx}",
            "league": league,
            "season": season,
            "game_id": gid,
            "game": "A-B",
            "stage_id": 10,
            "source_ordinal": idx,
            "incident_type": "Goal",
        }
        for gid in (1001, 1002)
        for idx in range(2)
    ]

    batch_1 = repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="schedule",
        datasets={
            "whoscored_schedule": sched_rows,
            "whoscored_match_incidents": incident_rows,
        },
        distinct_keys={
            "whoscored_schedule": "game_id",
            "whoscored_match_incidents": "entity_key",
        },
        payload_sha256="a" * 64,
        raw_uris=["s3://raw/sched1.json.gz"],
        checked_stage_ids=[10, 11],
    )
    # Idempotent retry
    assert (
        repo.commit_scope_bundle(
            league=league,
            season=season,
            entity_group="schedule",
            datasets={
                "whoscored_schedule": sched_rows,
                "whoscored_match_incidents": incident_rows,
            },
            distinct_keys={
                "whoscored_schedule": "game_id",
                "whoscored_match_incidents": "entity_key",
            },
            payload_sha256="a" * 64,
            raw_uris=["s3://raw/sched1.json.gz"],
            checked_stage_ids=[10, 11],
        )
        == batch_1
    )
    assert repo.latest_schedule_stage_ids(league, season) == (10, 11)
    assert repo.missing_schedule_game_ids(league, season, [1001]) == (1002,)

    # Completeness guards: schedule shrink and incidents per-game drop
    with pytest.raises(ScheduleCompletenessError):
        repo.commit_scope_bundle(
            league=league,
            season=season,
            entity_group="schedule",
            datasets={"whoscored_schedule": sched_rows[:1]},
            distinct_keys={"whoscored_schedule": "game_id"},
            payload_sha256="b" * 64,
            raw_uris=["s3://raw/sched2.json.gz"],
        )

    with pytest.raises(IncidentsCompletenessError) as inc_err:
        repo.commit_scope_bundle(
            league=league,
            season=season,
            entity_group="schedule",
            datasets={
                "whoscored_schedule": sched_rows,
                "whoscored_match_incidents": [
                    r for r in incident_rows if r["game_id"] == 1002
                ],
            },
            distinct_keys={
                "whoscored_schedule": "game_id",
                "whoscored_match_incidents": "entity_key",
            },
            payload_sha256="c" * 64,
            raw_uris=["s3://raw/sched3.json.gz"],
        )
    assert inc_err.value.dropped_games == {1001: (2, 0)}
    retained, uris, psha = repo.load_published_scope_incidents(
        league=league, season=season, batch_id=batch_1, game_ids=[1001]
    )
    assert len(retained) == 2
    assert uris == ["s3://raw/sched1.json.gz"]
    assert psha == "a" * 64

    # Partial orphan recovery + multi-chunk spool + xg-only-v1 superseded cleanup
    monkeypatch.setenv("WHOSCORED_SCOPE_WRITE_CHUNK_ROWS", "2")
    feed_checks = {
        "10": {"checked_at": "2026-10-01T10:00:00+00:00", "final": True}
    }
    feed_states = {
        "10:team:xg-teamstats:summary": "available",
        "10:player:xg-stats:summary": "available",
    }

    with (
        WhoScoredScopeRowSpool(
            table="whoscored_team_stage_stats",
            league=league,
            season=season,
            directory=str(tmp_path / "spool"),
        ) as team_spool,
        WhoScoredScopeRowSpool(
            table="whoscored_player_stage_stats",
            league=league,
            season=season,
            directory=str(tmp_path / "spool"),
        ) as player_spool,
    ):
        team_spool.append_entity_rows(
            [
                {
                    "league": league,
                    "season": season,
                    "stage_id": 10,
                    "row_index": i,
                    "entity_type": "team",
                    "source_category": "xg-teamstats",
                    "team_id": 13 + i,
                    "stat": "xG",
                    "numeric_value": 1.5 + i,
                }
                for i in range(2)
            ]
        )
        player_spool.append_entity_rows(
            [
                {
                    "league": league,
                    "season": season,
                    "stage_id": 10,
                    "row_index": i,
                    "entity_type": "player",
                    "source_category": "xg-stats",
                    "player_id": 500 + i,
                    "stat": "xG",
                    "numeric_value": 0.4 + i,
                }
                for i in range(5)
            ]
        )

        # Inject a 1-row partial orphan carrying the upcoming deterministic batch_id
        # by computing it via a previewed identity or pre-seeding another batch first
        xg_batch_1 = repo.commit_scope_bundle(
            league=league,
            season=season,
            entity_group="stages",
            datasets={
                "whoscored_team_stage_stats": team_spool,
                "whoscored_player_stage_stats": player_spool,
            },
            distinct_keys={
                "whoscored_team_stage_stats": "entity_key",
                "whoscored_player_stage_stats": "entity_key",
            },
            payload_sha256="d" * 64,
            raw_uris=["s3://raw/xg1.json.gz"],
            feed_states=feed_states,
            feed_policy=STAGE_XG_FEED_POLICY,
            feed_checks=feed_checks,
        )

    assert repo.published_stage_xg_counts(league, season, stage_ids=[10]) == {
        (10, "xg-teamstats"): 2,
        (10, "xg-stats"): 5,
    }
    paged = list(
        repo.iter_stage_xg_rows(
            league, season, table="whoscored_player_stage_stats", stage_ids=[10]
        )
    )
    assert len(paged) == 5
    snap = repo.latest_stage_feed_snapshot(league, season)
    assert snap is not None and snap["batch_id"] == xg_batch_1

    # Publish a 6-row second xG batch and verify xg_batch_1 player rows are cleaned
    with (
        WhoScoredScopeRowSpool(
            table="whoscored_team_stage_stats",
            league=league,
            season=season,
            directory=str(tmp_path / "spool2"),
        ) as team_spool_2,
        WhoScoredScopeRowSpool(
            table="whoscored_player_stage_stats",
            league=league,
            season=season,
            directory=str(tmp_path / "spool2"),
        ) as player_spool_2,
    ):
        team_spool_2.append_published_rows(
            repo.iter_stage_xg_rows(
                league,
                season,
                table="whoscored_team_stage_stats",
                stage_ids=[10],
                batch_id=xg_batch_1,
            )
        )
        player_spool_2.append_published_rows(paged)
        player_spool_2.append_entity_rows(
            [
                {
                    "league": league,
                    "season": season,
                    "stage_id": 10,
                    "row_index": 99,
                    "entity_type": "player",
                    "source_category": "xg-stats",
                    "player_id": 599,
                    "stat": "xG",
                    "numeric_value": 1.1,
                }
            ]
        )
        xg_batch_2 = repo.commit_scope_bundle(
            league=league,
            season=season,
            entity_group="stages",
            datasets={
                "whoscored_team_stage_stats": team_spool_2,
                "whoscored_player_stage_stats": player_spool_2,
            },
            distinct_keys={
                "whoscored_team_stage_stats": "entity_key",
                "whoscored_player_stage_stats": "entity_key",
            },
            payload_sha256="e" * 64,
            raw_uris=["s3://raw/xg2.json.gz"],
            feed_states=feed_states,
            feed_policy=STAGE_XG_FEED_POLICY,
            feed_checks=feed_checks,
            expected_previous_stage_batch_id=xg_batch_1,
        )

    assert xg_batch_2 != xg_batch_1
    total_player_rows = repo.pyiceberg_writer.scan_table(
        "bronze", "whoscored_player_stage_stats"
    ).to_pylist()
    assert len(total_player_rows) == 6
    assert {r["_scope_batch_id"] for r in total_player_rows} == {xg_batch_2}
    # Retry cleanup entrypoint is idempotent
    repo.cleanup_stage_feed_snapshot(league, season, batch_id=xg_batch_2)


@pytest.mark.unit
def test_matches_previews_profiles_and_event_dictionary_commits_on_sql_catalog(
    tmp_path,
):
    repo = _make_repo(tmp_path)
    repo.ensure_schema()
    league, season = "ENG-Premier League", "2526"

    # Event type dictionary (upsert_scope idempotency)
    assert (
        repo.record_event_type_dictionary({"Pass": 1, "Shot": 13}, game_id=1800001)
        is True
    )
    assert (
        repo.record_event_type_dictionary({"Pass": 1, "Shot": 13}, game_id=1800002)
        is False
    )
    assert (
        repo.pyiceberg_writer.scan_table(
            "bronze", EVENT_TYPE_DICTIONARY_TABLE
        ).num_rows
        == 2
    )

    # Match commit + idempotency (fresh fetched_at) + refresh heartbeat (stale fetched_at)
    fresh_fetched = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
        hours=1
    )
    mc = _sample_match_commit(
        league=league,
        season=season,
        game_id=1800001,
        fetched_at=fresh_fetched,
    )
    assert repo.commit_matches([mc]) == (mc.batch_id,)
    assert repo.commit_matches([mc]) == (mc.batch_id,)
    assert (
        repo.pyiceberg_writer.scan_table("bronze", MATCH_MANIFEST_TABLE).num_rows
        == 1
    )
    assert (
        repo.pyiceberg_writer.scan_table("bronze", "whoscored_events").num_rows
        == 95
    )

    # Refresh heartbeat when prior fetched_at is older than MATCH_REFRESH_DAYS
    stale_mc = _sample_match_commit(
        league=league,
        season=season,
        game_id=1800099,
        fetched_at=fresh_fetched - timedelta(days=MATCH_REFRESH_DAYS + 5),
    )
    repo.commit_matches([stale_mc])
    refreshed_mc = replace(stale_mc, fetched_at=fresh_fetched)
    repo.commit_matches([refreshed_mc])
    assert (
        repo.pyiceberg_writer.scan_table("bronze", MATCH_MANIFEST_TABLE).num_rows
        == 3
    )
    assert (
        repo.pyiceberg_writer.scan_table("bronze", "whoscored_events").num_rows
        == 190
    )

    shrunk_mc = replace(
        _sample_match_commit(
            league=league,
            season=season,
            game_id=1800001,
            payload_sha256="b" * 64,
            events_count=94,
        )
    )
    with pytest.raises(BatchConflict, match="completeness regression"):
        repo.commit_matches([shrunk_mc])

    # Match failure rows
    na_id = repo.record_failure(
        ManifestFailure(
            game_id=1800002,
            league=league,
            season=season,
            state="not_available",
            failure_code="no_match_centre",
            error="absent",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )
    assert na_id is not None and na_id.startswith("wsna2-v3-")
    assert repo.list_match_ingest_states(
        league, season, match_ids=[1800001, 1800002, 9999999]
    ) == {
        1800001: "success",
        1800002: "not_available",
    }

    # Preview commit + idempotency + dataset-hiding guard + preview failure
    pc = PreviewCommit(
        game_id=1800001,
        league=league,
        season=season,
        game="Arsenal-Chelsea",
        payload_sha256="c" * 64,
        raw_uri="s3://raw/prev/1800001.html.gz",
        missing_players=(
            {
                "team": "Arsenal",
                "player": "Odegaard",
                "player_id": 401,
                "reason": "Injured",
                "status": "Out",
            },
        ),
        transport_mode="direct",
        datasets={
            "preview_lineups": (
                {
                    "side": "home",
                    "team": "Arsenal",
                    "player_id": 402,
                    "player": "Raya",
                    "position": "GK",
                },
            ),
            "preview_sections": (),
        },
        dataset_statuses={
            "missing_players": "available",
            "preview_lineups": "available",
            "preview_sections": "empty",
        },
    )
    assert repo.commit_previews([pc]) == (pc.batch_id,)
    assert repo.commit_previews([pc]) == (pc.batch_id,)
    assert (
        repo.pyiceberg_writer.scan_table("bronze", PREVIEW_MANIFEST_TABLE).num_rows
        == 1
    )

    hiding_pc = replace(
        pc,
        payload_sha256="f" * 64,
        missing_players=(),
        dataset_statuses={
            "missing_players": "not_available",
            "preview_lineups": "available",
            "preview_sections": "empty",
        },
    )
    with pytest.raises(ValueError, match="refusing to hide"):
        repo.commit_previews([hiding_pc])

    pna = repo.record_preview_failure(
        PreviewFailure(
            game_id=1800003,
            league=league,
            season=season,
            game="E-F",
            state="not_available",
            failure_code="http_404",
            error="missing",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )
    assert pna is not None and pna.startswith("wspna2-v3-")

    # Profile commits (BucketTransform(32)) + idempotency + failure
    prof = ProfileCommit(
        player_id=101,
        profile={
            "player_id": 101,
            "name": "Bukayo Saka",
            "current_team_id": 13,
            "current_team_name": "Arsenal",
            "shirt_number": 7,
            "age": 25,
            "date_of_birth": date(2001, 9, 5),
            "height_cm": 178,
            "nationality": "England",
            "country_code": "gb-eng",
            "positions": "AMR",
        },
        payload_sha256="9" * 64,
        raw_uri="s3://raw/profiles/101.html.gz",
        transport_mode="direct",
        participations=(
            {
                "record_type": "history_row",
                "tournament_id": 2,
                "source_season_id": 9155,
                "stage_id": 22001,
                "team_id": 13,
                "team": "Arsenal",
                "payload_json": '{"apps":30}',
            },
        ),
        participations_status="available",
        characteristics=(
            {
                "kind": "strength",
                "name": "Dribbling",
                "category": "Offensive",
                "level": "Very Strong",
                "level_class": "verystrong",
                "position": 1,
            },
        ),
    )
    assert repo.commit_profiles([prof]) == (prof.batch_id,)
    assert repo.commit_profiles([prof]) == (prof.batch_id,)
    assert (
        repo.pyiceberg_writer.scan_table("bronze", PROFILE_VERSIONS_TABLE).num_rows
        == 1
    )
    assert (
        repo.pyiceberg_writer.scan_table("bronze", PROFILE_MANIFEST_TABLE).num_rows
        == 1
    )
    assert (
        repo.pyiceberg_writer.scan_table(
            "bronze", "whoscored_player_characteristics"
        ).num_rows
        == 1
    )

    prof_na = repo.record_profile_failure(
        player_id=999,
        state="not_available",
        failure_code="http_404",
        error="gone",
        retry_after=None,
        http_status=404,
    )
    assert prof_na is not None and prof_na.startswith("wsprna2-")


@pytest.mark.unit
def test_planner_candidates_coverage_and_legacy_cleanup_via_pyiceberg_scans(
    tmp_path,
):
    repo = _make_repo(tmp_path)
    repo.ensure_schema()
    now = datetime(2026, 11, 20, 12, 0)
    league, season = "ENG-Premier League", "2526"
    scope = WhoScoredScope(league, season, SeasonFormat.SPLIT_YEAR)

    # 1. Empty published schedule scope still enters history_coverage
    repo.commit_scope_bundle(
        league="EMPTY-League",
        season="2026",
        entity_group="schedule",
        datasets={"whoscored_schedule": []},
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="0" * 64,
        raw_uris=["s3://raw/empty.json.gz"],
        source_empty=("whoscored_schedule",),
        checked_stage_ids=[77],
    )
    cov_empty = repo.history_coverage(now=now)
    assert cov_empty[("EMPTY-League", "2026")] == {
        "schedule_ready": True,
        "closeable": 0,
        "closed": 0,
        "unknown_stages": 0,
        "closed_day": 0,
        "stage_ids": (),
        "checked_stage_ids": (77,),
        "deferred_stages": 0,
    }

    # 2. Rich schedule across stages:
    # - stage 10 (available): game 101 (historical, committed), game 102 (historical, 1x NA > 72h ago),
    #                         game 103 (current within 2 days, has_preview=True)
    # - stage 20 (unknown -> 2 historical games 201 & 202; 201 gets 1x NA just now; history lane immediately probes 202!)
    # - stage 30 (single-game stage -> 301 gets 1x NA -> stage becomes unavailable & exits closeable!)
    # - stage 40 (deferred -> 401 status=6, is_lineup_confirmed=False, 10 days old)
    sched_rows = [
        {
            "league": league,
            "season": season,
            "game_id": 101,
            "game": "G101",
            "date": now - timedelta(days=20),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": True,
            "has_preview": True,
            "stage_id": 10,
        },
        {
            "league": league,
            "season": season,
            "game_id": 102,
            "game": "G102",
            "date": now - timedelta(days=18),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": False,
            "has_preview": False,
            "stage_id": 10,
        },
        {
            "league": league,
            "season": season,
            "game_id": 103,
            "game": "G103",
            "date": now - timedelta(hours=12),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": True,
            "has_preview": True,
            "stage_id": 10,
        },
        {
            "league": league,
            "season": season,
            "game_id": 201,
            "game": "G201",
            "date": now - timedelta(days=15),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": True,
            "has_preview": False,
            "stage_id": 20,
        },
        {
            "league": league,
            "season": season,
            "game_id": 202,
            "game": "G202",
            "date": now - timedelta(days=16),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": True,
            "has_preview": False,
            "stage_id": 20,
        },
        {
            "league": league,
            "season": season,
            "game_id": 301,
            "game": "G301",
            "date": now - timedelta(days=25),
            "status": 6,
            "is_lineup_confirmed": True,
            "match_is_opta": False,
            "has_preview": False,
            "stage_id": 30,
        },
        {
            "league": league,
            "season": season,
            "game_id": 401,
            "game": "G401",
            "date": now - timedelta(days=10),
            "status": 6,
            "is_lineup_confirmed": False,
            "match_is_opta": False,
            "has_preview": False,
            "stage_id": 40,
        },
    ]
    repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="schedule",
        datasets={"whoscored_schedule": sched_rows},
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="1" * 64,
        raw_uris=["s3://raw/s.json.gz"],
        checked_stage_ids=[10, 20, 30, 40],
    )

    # Commit game 101 as success
    mc_101 = _sample_match_commit(
        league=league,
        season=season,
        game_id=101,
        kickoff=now - timedelta(days=20),
        fetched_at=now - timedelta(hours=2),
        player_ids=(101, 202),
    )
    repo.commit_matches([mc_101])

    # Record 1x NA on 102 older than NOT_AVAILABLE_REPROBE_HOURS (reprobe due in available stage 10!)
    old_na_row, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=102,
            league=league,
            season=season,
            state="not_available",
            failure_code="no_match_centre",
            error="na",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )
    old_na_row["fetched_at"] = now - timedelta(
        hours=NOT_AVAILABLE_REPROBE_HOURS + 5
    )
    old_na_row["completed_at"] = old_na_row["fetched_at"]

    # Record 1x recent NA on 201 (unknown stage 20) and 1x recent NA on 301 (single-game stage 30)
    na_201, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=201,
            league=league,
            season=season,
            state="not_available",
            failure_code="no_match_centre",
            error="na",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )
    na_201["fetched_at"] = now - timedelta(hours=1)
    na_201["completed_at"] = na_201["fetched_at"]

    na_301, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=301,
            league=league,
            season=season,
            state="not_available",
            failure_code="no_match_centre",
            error="na",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )
    na_301["fetched_at"] = now - timedelta(hours=1)
    na_301["completed_at"] = na_301["fetched_at"]
    repo.write_failure_rows([old_na_row, na_201, na_301])

    # Current lane sees only 103
    current_cands = repo.list_match_candidates(
        league, season, lane="current", include_exact_count=True, now=now
    )
    assert [c.game_id for c in current_cands] == [103]
    assert current_cands[0].exact_candidate_count == 1

    # History lane sees 202 (immediate second probe of unknown stage 20!) and 102 (72h reprobe due in stage 10),
    # while 201 (already probed) and 301 (unavailable single-game stage within 30d cooldown) are excluded!
    hist_cands = repo.list_match_candidates(
        league,
        season,
        lane="history",
        limit=1,
        include_exact_count=True,
        now=now,
    )
    assert len(hist_cands) == 1
    assert hist_cands[0].game_id == 202
    assert hist_cands[0].exact_candidate_count == 2

    # Unbounded daily does NOT immediately probe 202 because stage 20 had an attempt 1h ago (< STAGE_REPROBE_DAYS)
    daily_cands = repo.list_match_candidates(league, season, now=now)
    assert [c.game_id for c in daily_cands] == [103, 102]

    # Verify history_coverage:
    # Stage 10: 2 historical games (101 covered, 102 only 1x NA so not yet final_absent) -> closeable=2, closed=1
    # Stage 20: 2 historical games, 1x NA -> unknown_stages=1, closeable+=2
    # Stage 30: 1 historical game, 1x NA -> absent >= absent_needed(1) -> excluded from closeable!
    # Stage 40: deferred_stages=1
    cov = repo.history_coverage(now=now)[(league, season)]
    assert cov["closeable"] == 4
    assert cov["closed"] == 1
    assert cov["unknown_stages"] == 1
    assert cov["deferred_stages"] == 1

    # Append 2nd NA on 102 and 1st NA on 202 -> stage 20 becomes unavailable (closeable drops to 2)
    # and 102 becomes final_absent in available stage 10 (closed rises to 2 == closeable!)
    na_102_second, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=102,
            league=league,
            season=season,
            state="not_available",
            failure_code="no_match_centre",
            error="na2",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )
    na_102_second["fetched_at"] = now
    na_102_second["completed_at"] = now
    na_202, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=202,
            league=league,
            season=season,
            state="not_available",
            failure_code="no_match_centre",
            error="na",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )
    na_202["fetched_at"] = now
    na_202["completed_at"] = now
    repo.write_failure_rows([na_102_second, na_202])

    # Snapshot-ID cache automatically invalidates when MATCH_MANIFEST_TABLE advances!
    cov_after = repo.history_coverage(now=now)[(league, season)]
    assert cov_after["closeable"] == 2
    assert cov_after["closed"] == 2
    assert cov_after["unknown_stages"] == 0

    # Preview candidates: daily window [-48h, +3h] picks 103; historical (< -7d) picks 101
    assert [
        p["game_id"] for p in repo.list_preview_candidates(league, season, now=now)
    ] == [103]
    assert [
        p["game_id"]
        for p in repo.list_preview_candidates(
            league, season, historical=True, now=now
        )
    ] == [101]

    # Roster & profile candidates from committed match 101 (players 101, 202, subs 303, 304)
    assert repo.list_roster_player_ids(scopes=[scope]) == [101, 202, 303, 304]
    assert repo.list_profile_candidates(scopes=[scope], now=now) == [
        101,
        202,
        303,
        304,
    ]
    snap = repo.profile_candidate_snapshot(scopes=[scope], hard_cap=10, now=now)
    assert snap.player_ids == (101, 202, 303, 304)
    with pytest.raises(ProfileCandidateCapacityExceeded):
        repo.profile_candidate_snapshot(scopes=[scope], hard_cap=2, now=now)

    # Legacy physical row detection & cleanup (#1482)
    assert repo.has_physical_legacy_rows(league, season) is False
    repo._write_pyiceberg_table(
        "whoscored_events",
        repo._normalise_frame_types(
            pd.DataFrame(
                [
                    {
                        "league": league,
                        "season": season,
                        "game": "G101",
                        "game_id": 101,
                        "source_event_id": 1,
                        "_game_batch_id": None,
                    },
                    {
                        "league": league,
                        "season": season,
                        "game": "G999",
                        "game_id": 999,
                        "source_event_id": 2,
                        "_game_batch_id": None,
                    },
                ]
            ),
            table="whoscored_events",
        ),
        mode="append",
    )
    assert repo.has_physical_legacy_rows(league, season) is True
    dry = repo.cleanup_legacy_scope_matches(league, season, dry_run=True)
    assert dry["whoscored_events"]["legacy_before"] == 2
    assert dry["whoscored_events"]["replaceable"] == 1
    assert dry["whoscored_events"]["deleted"] == 0

    cleaned = repo.cleanup_legacy_scope_matches(league, season)
    assert cleaned["whoscored_events"] == {
        "legacy_before": 2,
        "replaceable": 1,
        "deleted": 1,
        "legacy_after": 1,
        "v2_rows": 95,
    }


@pytest.mark.unit
def test_stale_stage_janitor_and_history_run_chunk_end_to_end_zero_trino(
    tmp_path,
):
    factory = _make_catalog_factory(tmp_path)
    repo = WhoScoredRepository(catalog_factory=factory)
    repo.ensure_schema()

    # Create an abandoned __stg_ table and write 1 row so it has a snapshot
    stg_writer = PyIcebergBronzeWriter(catalog_factory=factory)
    stg_schema = pa.schema([pa.field("x", pa.int64(), nullable=True)])
    stg_writer.ensure_table("bronze", "whoscored_events__stg_abandoned", stg_schema)
    stg_tbl = stg_writer.load_table("bronze", "whoscored_events__stg_abandoned")
    stg_tbl.append(pa.Table.from_pylist([{"x": 1}], schema=stg_schema))
    assert repo.drop_stale_stage_tables(max_age_hours=6) == []
    assert repo.drop_stale_stage_tables(max_age_hours=-1) == [
        "whoscored_events__stg_abandoned"
    ]

    # End-to-end history.run_chunk over SqlCatalog
    league, slug = "ENG-Premier League", "2526"
    scope = WhoScoredScope(league, slug, SeasonFormat.SPLIT_YEAR)
    season = CatalogSeason(
        scope=scope,
        start=date(2025, 8, 1),
        end=date(2026, 5, 31),
        source_season_id=9155,
        stage_ids=(10,),
        is_active=False,
    )
    catalog = WhoScoredCatalog(
        (CatalogCompetition(league, (season,), True, tournament_id=2),)
    )
    moment = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)

    checkpoint = MagicMock()
    checkpoint.reserve.side_effect = lambda items, now: (items[0], "tok-1")
    checkpoint.parked.return_value = 0

    class _FakeService:
        def __init__(self, target_season, *, catalog, repository):
            self.season = target_season
            self.repo = repository

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

        def probe_egress(self):
            return None

        def sync_schedule(self):
            self.repo.commit_scope_bundle(
                league=league,
                season=slug,
                entity_group="schedule",
                datasets={
                    "whoscored_schedule": [
                        {
                            "league": league,
                            "season": slug,
                            "game_id": 5001,
                            "game": "Arsenal-Chelsea",
                            "date": datetime(2026, 10, 1, 15, 0),
                            "status": 6,
                            "is_lineup_confirmed": True,
                            "match_is_opta": True,
                            "has_preview": False,
                            "stage_id": 10,
                        },
                        {
                            "league": league,
                            "season": slug,
                            "game_id": 5002,
                            "game": "Liverpool-Spurs",
                            "date": datetime(2026, 10, 2, 15, 0),
                            "status": 6,
                            "is_lineup_confirmed": True,
                            "match_is_opta": True,
                            "has_preview": False,
                            "stage_id": 10,
                        },
                    ]
                },
                distinct_keys={"whoscored_schedule": "game_id"},
                payload_sha256="5" * 64,
                raw_uris=["s3://raw/sched5001.json.gz"],
                checked_stage_ids=[10],
            )
            return SimpleNamespace(attempted=1, skipped=0, errors=0, metadata={})

        def sync_matches(self, *, limit, lane):
            cands = self.repo.list_match_candidates(
                league,
                slug,
                limit=limit,
                lane=lane,
                include_exact_count=True,
                now=datetime(2026, 11, 20, 12, 0),
            )
            for cand in cands:
                mc = _sample_match_commit(
                    league=league,
                    season=slug,
                    game_id=cand.game_id,
                    kickoff=cand.kickoff,
                    fetched_at=datetime(2026, 11, 20, 12, 0),
                )
                self.repo.commit_matches([mc])
            exact_total = cands[0].exact_candidate_count if cands else 0
            remaining = max(0, int(exact_total or 0) - len(cands))
            return SimpleNamespace(
                attempted=len(cands),
                skipped=0,
                errors=0,
                retryable=0,
                terminal=0,
                metadata={"match_candidates": {"remaining": remaining}},
            )

        def sync_profiles(self, **_kwargs):
            return SimpleNamespace(attempted=0, skipped=0, errors=0, metadata={})

        def sync_stage_feeds(self):
            return SimpleNamespace(
                attempted=0,
                skipped=1,
                errors=0,
                metadata={"stage_xg_checked": []},
            )

    # Chunk 1: schedule is missing -> publishes schedule into SqlCatalog
    r1 = history.run_chunk(
        catalog=catalog,
        repository=repo,
        checkpoint=checkpoint,
        service_cls=_FakeService,
        enabled=lambda: True,
        current_running=lambda: False,
        consume=lambda _res: None,
        now=moment,
    )
    assert r1["did_work"] is True
    assert r1["pace"]["remaining"] == 2
    assert r1["pace"]["closed_day"] == 0

    # Seed a legacy physical row on game 5001 before closing the scope
    repo._write_pyiceberg_table(
        "whoscored_events",
        repo._normalise_frame_types(
            pd.DataFrame(
                [
                    {
                        "league": league,
                        "season": slug,
                        "game": "Arsenal-Chelsea",
                        "game_id": 5001,
                        "source_event_id": 7,
                        "_game_batch_id": None,
                    }
                ]
            ),
            table="whoscored_events",
        ),
        mode="append",
    )

    # Chunk 2: unknown-stage probe (limit=1) commits match 5002 and resolves stage 10
    r2 = history.run_chunk(
        catalog=catalog,
        repository=repo,
        checkpoint=checkpoint,
        service_cls=_FakeService,
        enabled=lambda: True,
        current_running=lambda: False,
        consume=lambda _res: None,
        now=moment,
    )
    assert r2["attempted"] == 1
    assert r2["pace"]["remaining"] == 1

    # Chunk 3: full batch commits remaining match 5001, closes coverage, and deletes legacy row!
    r3 = history.run_chunk(
        catalog=catalog,
        repository=repo,
        checkpoint=checkpoint,
        service_cls=_FakeService,
        enabled=lambda: True,
        current_running=lambda: False,
        consume=lambda _res: None,
        now=moment,
    )
    assert r3["attempted"] == 1
    assert r3["pace"]["remaining"] == 0
    assert r3["pace"]["closed_day"] == 2
    assert r3["legacy_deleted"]["whoscored_events"]["deleted"] == 1
    assert repo.has_physical_legacy_rows(league, slug) is False


@pytest.mark.unit
def test_orphan_scope_batch_recovery_parser_replay_and_retry_caps(tmp_path):
    import hashlib
    from scrapers.whoscored.repository import (
        DAILY_RETRYABLE_MAX_ATTEMPTS,
        PARSER_VERSION,
        PREVIEW_REFRESH_HOURS,
    )

    repo = _make_repo(tmp_path)
    repo.ensure_schema()
    league, season = "ESP-LaLiga", "2526"
    now = datetime(2026, 11, 25, 14, 0)

    # Precompute deterministic scope batch_id and seed a 1-row partial orphan
    identity = repo._canonical_json(
        {
            "league": league,
            "season": season,
            "entity_group": "schedule",
            "payload_sha256": "7" * 64,
            "parser_version": PARSER_VERSION,
            "feed_states": {},
        }
    )
    expected_batch_id = (
        "wss2-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()
    )
    repo._write_pyiceberg_table(
        "whoscored_schedule",
        repo._normalise_frame_types(
            pd.DataFrame(
                [
                    {
                        "league": league,
                        "season": season,
                        "game_id": 7001,
                        "game": "Orphan-Row",
                        "date": now - timedelta(hours=1),
                        "status": 6,
                        "is_lineup_confirmed": True,
                        "_scope_batch_id": expected_batch_id,
                    }
                ]
            ),
            table="whoscored_schedule",
        ),
        mode="append",
    )

    # commit_scope_bundle atomically replaces the partial orphan via replace_scope
    committed_batch = repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="schedule",
        datasets={
            "whoscored_schedule": [
                {
                    "league": league,
                    "season": season,
                    "game_id": 7001,
                    "game": "Real-Barca",
                    "date": now - timedelta(hours=1),
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "has_preview": True,
                    "stage_id": 50,
                },
                {
                    "league": league,
                    "season": season,
                    "game_id": 7002,
                    "game": "Atleti-Sevilla",
                    "date": now - timedelta(days=10),
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "has_preview": False,
                    "stage_id": 50,
                },
                {
                    "league": league,
                    "season": season,
                    "game_id": 7003,
                    "game": "Valencia-Betis",
                    "date": now - timedelta(days=12),
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "has_preview": False,
                    "stage_id": 50,
                },
            ]
        },
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="7" * 64,
        raw_uris=["s3://raw/esp.json.gz"],
    )
    assert committed_batch == expected_batch_id
    assert (
        repo.pyiceberg_writer.scan_table("bronze", "whoscored_schedule").num_rows
        == 3
    )

    # 7001: parse_failed with an older parser_version -> parser_replay=True!
    pf_row, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=7001,
            league=league,
            season=season,
            state="parse_failed",
            failure_code="schema_error",
            error="old parser",
            retry_after=None,
            attempt_no=1,
            raw_uri="s3://raw/7001.html.gz",
            payload_sha256="8" * 64,
            parser_version="whoscored-parser-v8",
        )
    )
    # 7002: retryable at DAILY_RETRYABLE_MAX_ATTEMPTS -> excluded from daily and frozen plan!
    capped_row, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=7002,
            league=league,
            season=season,
            state="retryable",
            failure_code="timeout",
            error="exhausted",
            retry_after=now - timedelta(hours=1),
            attempt_no=DAILY_RETRYABLE_MAX_ATTEMPTS,
        )
    )
    # 7003: terminal/truncated -> excluded from frozen plan!
    trunc_row, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=7003,
            league=league,
            season=season,
            state="terminal",
            failure_code="truncated",
            error="partial stream",
            retry_after=None,
            attempt_no=3,
        )
    )
    repo.write_failure_rows([pf_row, capped_row, trunc_row])

    cands = repo.list_match_candidates(league, season, now=now)
    assert [c.game_id for c in cands] == [7001]
    assert cands[0].parser_replay is True

    completed_plan = repo.list_completed_match_candidates(league, season)
    assert [c.game_id for c in completed_plan] == [7001]
    # Explicit match_ids bypasses the retry/truncated ceiling for manual replay
    explicit_plan = repo.list_completed_match_candidates(
        league, season, match_ids=[7002, 7003]
    )
    assert [c.game_id for c in explicit_plan] == [7003, 7002]

    # Preview refresh after PREVIEW_REFRESH_HOURS + force_replay
    pc_7001 = PreviewCommit(
        game_id=7001,
        league=league,
        season=season,
        game="Real-Barca",
        payload_sha256="6" * 64,
        raw_uri="s3://raw/prev7001.html.gz",
        missing_players=(),
        transport_mode="direct",
        fetched_at=now - timedelta(hours=PREVIEW_REFRESH_HOURS + 1),
        kickoff=now - timedelta(hours=1),
        dataset_statuses={"missing_players": "empty"},
    )
    repo.commit_previews([pc_7001])
    prev_cands = repo.list_preview_candidates(league, season, now=now)
    assert len(prev_cands) == 1
    assert prev_cands[0]["game_id"] == 7001
    assert prev_cands[0]["force_refresh"] is True

    # Null-attempt_no retryable preview manifest row mirrors SQL COALESCE(attempt_no, 0) + 1 == 1
    retry_prev_row, _ = repo.build_preview_failure_row(
        PreviewFailure(
            game_id=7001,
            league=league,
            season=season,
            game="Real-Barca",
            state="retryable",
            failure_code="timeout",
            error="transient",
            retry_after=now - timedelta(minutes=5),
            attempt_no=1,
            kickoff=now - timedelta(hours=1),
        )
    )
    retry_prev_row["attempt_no"] = None
    retry_prev_row["fetched_at"] = now - timedelta(minutes=1)
    repo.write_preview_failure_rows([retry_prev_row])
    null_attempt_cands = repo.list_preview_candidates(league, season, now=now)
    assert len(null_attempt_cands) == 1
    assert null_attempt_cands[0]["attempt_no"] == 1

    # Profile parser replay detection
    old_prof_fail, _ = repo.build_profile_failure_row(
        player_id=777,
        state="parse_failed",
        failure_code="old_dom",
        error="dom",
        retry_after=None,
        raw_uri="s3://raw/p777.html.gz",
        payload_sha256="a" * 64,
    )
    old_prof_fail["parser_version"] = "whoscored-parser-v8"
    repo.write_profile_failure_rows([old_prof_fail])
    assert repo.list_profile_parser_replays([777, 888]) == {777}

    # Historical fractional OffsideGiven parse_failed row under the CURRENT
    # parser_version must re-enter candidates without a PARSER_VERSION bump,
    # whereas an unrelated parse_failed error under the current parser stays out.
    frac_fail_row, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=7001,
            league=league,
            season=season,
            state="parse_failed",
            failure_code="content_error",
            error=(
                "content validator failed: events[75].id is not an exactly "
                "representable integer: 1988384934.1"
            ),
            retry_after=None,
            attempt_no=1,
            raw_uri="s3://raw/7001.html.gz",
            payload_sha256="9" * 64,
        )
    )
    frac_fail_row["fetched_at"] = now + timedelta(minutes=1)
    repo.write_failure_rows([frac_fail_row])
    assert 7001 in [c.game_id for c in repo.list_match_candidates(league, season, now=now)]

    unrelated_fail_row, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=7001,
            league=league,
            season=season,
            state="parse_failed",
            failure_code="content_error",
            error="unrelated current parse failure",
            retry_after=None,
            attempt_no=2,
            raw_uri="s3://raw/7001.html.gz",
            payload_sha256="7" * 64,
        )
    )
    unrelated_fail_row["fetched_at"] = now + timedelta(minutes=2)
    repo.write_failure_rows([unrelated_fail_row])
    assert 7001 not in [c.game_id for c in repo.list_match_candidates(league, season, now=now)]

    # #2177: a stored maintenance shell under the current parser is
    # re-selectable by its payload SHA.
    shell_fail_row, _ = repo.build_failure_row(
        ManifestFailure(
            game_id=7001,
            league=league,
            season=season,
            state="parse_failed",
            failure_code="content",
            error=(
                "content validator failed: JavaScript assignment "
                "'matchCentreData' not found"
            ),
            retry_after=None,
            attempt_no=3,
            raw_uri="s3://raw/7001-shell.html.gz",
            payload_sha256=(
                "3dfadd5aff7c27f4362ce38884095bec118b357d02cf3cf973614af96548ab1f"
            ),
        )
    )
    shell_fail_row["fetched_at"] = now + timedelta(minutes=3)
    repo.write_failure_rows([shell_fail_row])
    assert 7001 in [c.game_id for c in repo.list_match_candidates(league, season, now=now)]


@pytest.mark.unit
def test_pyiceberg_arrow_timezone_normalization_and_snapshot_cache_invalidation(
    tmp_path,
):
    aware_plus3 = datetime(
        2026, 12, 20, 12, 30, 45, 123456, tzinfo=timezone(timedelta(hours=3))
    )
    tbl = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "ts_utc": pa.array(
                [aware_plus3, None], type=pa.timestamp("us", tz="UTC")
            ),
            "ts_plus3": pa.array(
                [aware_plus3, None], type=pa.timestamp("us", tz="+03:00")
            ),
        }
    )
    rows = WhoScoredRepository._arrow_to_rows(tbl, missing=("extra_col",))
    expected_naive = datetime(2026, 12, 20, 9, 30, 45, 123456)
    assert rows == [
        {
            "id": 1,
            "ts_utc": expected_naive,
            "ts_plus3": expected_naive,
            "extra_col": None,
        },
        {
            "id": 2,
            "ts_utc": None,
            "ts_plus3": None,
            "extra_col": None,
        },
    ]

    # Cross-instance snapshot-ID invalidation across all manifest + schedule caches.
    factory = _make_catalog_factory(tmp_path)
    repo_reader = WhoScoredRepository(catalog_factory=factory)
    repo_writer = WhoScoredRepository(catalog_factory=factory)
    repo_writer.ensure_schema()

    now = datetime(2026, 12, 20, 10, 0)
    league, season = "ENG-Premier League", "2526"
    repo_writer.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="schedule",
        datasets={
            "whoscored_schedule": [
                {
                    "league": league,
                    "season": season,
                    "game_id": 9101,
                    "game": "Arsenal-Chelsea",
                    "date": now - timedelta(days=14),
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "has_preview": True,
                    "stage_id": 10,
                }
            ]
        },
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="1" * 64,
        raw_uris=["s3://raw/sched1.json.gz"],
        checked_stage_ids=[10],
    )

    # Warm all reader caches via history_coverage + candidate queries.
    cov1 = repo_reader.history_coverage(now=now)
    assert cov1[(league, season)]["closeable"] == 1
    assert cov1[(league, season)]["closed"] == 0
    assert [
        c.game_id
        for c in repo_reader.list_match_candidates(
            league, season, lane="history", now=now
        )
    ] == [9101]
    assert [
        p["game_id"]
        for p in repo_reader.list_preview_candidates(
            league, season, historical=True, now=now
        )
    ] == [9101]

    # Writer commits match + preview + expanded schedule; reader must immediately see new snapshots.
    repo_writer.commit_matches(
        [
            _sample_match_commit(
                league=league,
                season=season,
                game_id=9101,
                payload_sha256="2" * 64,
                kickoff=now - timedelta(days=14),
                fetched_at=now - timedelta(days=13),
            )
        ]
    )
    repo_writer.commit_previews(
        [
            PreviewCommit(
                game_id=9101,
                league=league,
                season=season,
                game="Arsenal-Chelsea",
                payload_sha256="3" * 64,
                raw_uri="s3://raw/prev9101.html.gz",
                missing_players=(),
                transport_mode="direct",
                fetched_at=now - timedelta(days=14),
                kickoff=now - timedelta(days=14),
                dataset_statuses={"missing_players": "empty"},
            )
        ]
    )
    assert (
        repo_reader.list_match_candidates(
            league, season, lane="history", now=now
        )
        == []
    )
    assert (
        repo_reader.list_preview_candidates(
            league, season, historical=True, now=now
        )
        == []
    )
    cov2 = repo_reader.history_coverage(now=now)
    assert cov2[(league, season)]["closed"] == 1


@pytest.mark.unit
def test_pyiceberg_history_wave1_fast_scan_reaches_wave2_and_invalidates_on_new_batch(
    tmp_path, monkeypatch
):
    from scrapers.whoscored import history_state as state

    factory = _make_catalog_factory(tmp_path)
    repo = WhoScoredRepository(catalog_factory=factory)
    repo.ensure_schema()

    moment = datetime(2026, 12, 20, 8, 0, tzinfo=timezone.utc)
    naive_now = moment.replace(tzinfo=None)

    def _make_season(
        comp_id: str,
        season_id: str,
        source_season_id: int,
        stage_id: int,
        start_d: date,
        end_d: date,
        active: bool,
    ) -> CatalogSeason:
        return CatalogSeason(
            WhoScoredScope(comp_id, season_id, SeasonFormat.SPLIT_YEAR),
            source_season_id=source_season_id,
            source_label=f"{start_d.year}/{str(end_d.year)[-2:]}",
            stage_ids=(stage_id,),
            start=start_d,
            end=end_d,
            is_active=active,
        )

    s_eng_w1 = _make_season(
        "ENG-Premier League",
        "2526",
        10901,
        22001,
        date(2025, 8, 1),
        date(2026, 5, 30),
        False,
    )
    s_esp_w1 = _make_season(
        "ESP-La Liga",
        "2526",
        10902,
        22002,
        date(2025, 8, 1),
        date(2026, 5, 30),
        False,
    )
    s_eng_2425 = _make_season(
        "ENG-Premier League",
        "2425",
        10801,
        21001,
        date(2024, 8, 1),
        date(2025, 5, 30),
        False,
    )
    s_eng_w2 = _make_season(
        "ENG-Premier League",
        "2324",
        10701,
        20001,
        date(2023, 8, 1),
        date(2024, 5, 30),
        False,
    )

    catalog = WhoScoredCatalog(
        (
            CatalogCompetition(
                "ENG-Premier League",
                (s_eng_w1, s_eng_2425, s_eng_w2),
                True,
                tournament_id=2,
            ),
            CatalogCompetition(
                "ESP-La Liga",
                (s_esp_w1,),
                True,
                tournament_id=4,
            ),
        )
    )

    # Seed all 3 Wave-1 scopes as 100% closed (schedule + match + preview + finalized stage feeds).
    for idx, season_obj in enumerate((s_eng_w1, s_esp_w1, s_eng_2425), start=1):
        lg = season_obj.scope.competition_id
        sn = season_obj.scope.season_id
        sid = season_obj.stage_ids[0]
        gid = 8100 + idx
        ko = naive_now - timedelta(days=40 + idx)
        repo.commit_scope_bundle(
            league=lg,
            season=sn,
            entity_group="schedule",
            datasets={
                "whoscored_schedule": [
                    {
                        "league": lg,
                        "season": sn,
                        "game_id": gid,
                        "game": f"Game-{gid}",
                        "date": ko,
                        "status": 6,
                        "is_lineup_confirmed": True,
                        "match_is_opta": True,
                        "has_preview": True,
                        "stage_id": sid,
                    }
                ]
            },
            distinct_keys={"whoscored_schedule": "game_id"},
            payload_sha256=f"{idx}" * 64,
            raw_uris=[f"s3://raw/sched-{gid}.json.gz"],
            checked_stage_ids=[sid],
        )
        repo.commit_matches(
            [
                _sample_match_commit(
                    league=lg,
                    season=sn,
                    game_id=gid,
                    payload_sha256=f"{idx + 3}" * 64,
                    kickoff=ko,
                    fetched_at=ko + timedelta(days=1),
                    player_ids=(101, 202),
                )
            ]
        )
        repo.commit_previews(
            [
                PreviewCommit(
                    game_id=gid,
                    league=lg,
                    season=sn,
                    game=f"Game-{gid}",
                    payload_sha256=f"{idx + 6}" * 64,
                    raw_uri=f"s3://raw/prev-{gid}.html.gz",
                    missing_players=(),
                    transport_mode="direct",
                    fetched_at=ko,
                    kickoff=ko,
                    dataset_statuses={"missing_players": "empty"},
                )
            ]
        )
        with (
            WhoScoredScopeRowSpool(
                table="whoscored_team_stage_stats",
                league=lg,
                season=sn,
                directory=str(tmp_path / f"ts-{idx}"),
            ) as ts_spool,
            WhoScoredScopeRowSpool(
                table="whoscored_player_stage_stats",
                league=lg,
                season=sn,
                directory=str(tmp_path / f"ps-{idx}"),
            ) as ps_spool,
        ):
            ts_spool.append_entity_rows(
                [
                    {
                        "league": lg,
                        "season": sn,
                        "stage_id": sid,
                        "row_index": 0,
                        "entity_type": "team",
                        "source_category": "xg-teamstats",
                        "team_id": 13,
                        "stat": "xG",
                        "numeric_value": 1.4,
                    }
                ]
            )
            ps_spool.append_entity_rows(
                [
                    {
                        "league": lg,
                        "season": sn,
                        "stage_id": sid,
                        "row_index": 0,
                        "entity_type": "player",
                        "source_category": "xg-stats",
                        "player_id": 101,
                        "stat": "xG",
                        "numeric_value": 0.7,
                    }
                ]
            )
            repo.commit_scope_bundle(
                league=lg,
                season=sn,
                entity_group="stages",
                datasets={
                    "whoscored_team_stage_stats": ts_spool,
                    "whoscored_player_stage_stats": ps_spool,
                },
                distinct_keys={
                    "whoscored_team_stage_stats": "entity_key",
                    "whoscored_player_stage_stats": "entity_key",
                },
                payload_sha256=chr(ord("a") + idx) * 64,
                raw_uris=[f"s3://raw/xg-{gid}.json.gz"],
                feed_states={
                    f"{sid}:team:xg-teamstats:summary": "available",
                    f"{sid}:player:xg-stats:summary": "available",
                },
                feed_policy=STAGE_XG_FEED_POLICY,
                feed_checks={
                    str(sid): {
                        "final": True,
                        "checked_at": (moment - timedelta(days=2)).isoformat(),
                    }
                },
            )

    # Commit all 4 roster player profiles (101, 202 from lineups/events, 303, 304 from substitutions).
    repo.commit_profiles(
        [
            ProfileCommit(
                player_id=pid,
                profile={
                    "name": f"Player-{pid}",
                    "current_team_id": 13,
                    "current_team_name": "Arsenal",
                    "shirt_number": 7,
                    "age": 24,
                    "date_of_birth": date(2002, 1, 1),
                    "height_cm": 180,
                    "nationality": "England",
                    "country_code": "gb-eng",
                    "positions": "FW",
                },
                payload_sha256=f"{pid:064x}"[-64:],
                raw_uri=f"s3://raw/prof-{pid}.html.gz",
                transport_mode="direct",
                participations=(),
                participations_status="empty",
                characteristics=(),
                fetched_at=naive_now - timedelta(days=1),
            )
            for pid in (101, 202, 303, 304)
        ]
    )

    # Seed Wave-2 scope ENG-Premier League=2324 with 1 uncollected historical match (92324).
    repo.commit_scope_bundle(
        league="ENG-Premier League",
        season="2324",
        entity_group="schedule",
        datasets={
            "whoscored_schedule": [
                {
                    "league": "ENG-Premier League",
                    "season": "2324",
                    "game_id": 92324,
                    "game": "Arsenal-Liverpool",
                    "date": datetime(2024, 2, 4, 16, 30),
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "has_preview": False,
                    "stage_id": 20001,
                }
            ]
        },
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="e" * 64,
        raw_uris=["s3://raw/sched-2324.json.gz"],
        checked_stage_ids=[20001],
    )

    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    touched_services: list[tuple[str, str, list[int] | None]] = []

    class FakeService:
        def __init__(self, season_arg, *, catalog, repository):
            self.season_arg = season_arg

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def probe_egress(self):
            return None

        def sync_matches(self, *, limit, lane):
            touched_services.append((self.season_arg.scope.spec, "matches", None))
            return SimpleNamespace(
                attempted=1,
                errors=[],
                retryable=[],
                terminal=[],
                metadata={"match_candidates": {"remaining": 1}},
            )

        def sync_profiles(self, *, player_ids, limit, candidate_scopes):
            touched_services.append(
                (self.season_arg.scope.spec, "profiles", list(player_ids))
            )
            return SimpleNamespace(
                attempted=len(player_ids),
                errors=[],
                retryable=[],
                terminal=[],
                metadata={},
            )

        def sync_stage_feeds(self):
            return SimpleNamespace(
                attempted=0,
                skipped=0,
                errors=[],
                retryable=[],
                terminal=[],
                metadata={"stage_xg_checked": []},
            )

    # 1) Cold chunk: populates HistoryState.scope_rosters for all 3 Wave-1 scopes and reaches Wave 2!
    repo_run1 = WhoScoredRepository(catalog_factory=factory)
    out1 = history.run_chunk(
        catalog=catalog,
        repository=repo_run1,
        checkpoint=checkpoint,
        service_cls=FakeService,
        enabled=lambda: True,
        current_running=lambda: False,
        consume=lambda _: None,
        now=moment,
    )
    assert out1["scope"] == "ENG-Premier League=2324"
    assert out1["wave"] == 2
    assert out1["did_work"] is True
    assert touched_services == [("ENG-Premier League=2324", "matches", None)]
    assert repo_run1._history_roster_cache is None

    # 2) Warm chunk after 1h lease cooldown (within 2-3h roster TTL) on a fresh repository instance:
    #    ZERO business-table roster scans on unchanged Wave-1 scopes!
    repo_run2 = WhoScoredRepository(catalog_factory=factory)
    roster_scans_run2: list[tuple[str, dict]] = []
    orig_scan_unique = repo_run2._scan_unique_arrow_columns

    def _spy_scan_unique(table, columns, *, scope_filter=None):
        roster_scans_run2.append((table, dict(scope_filter or {})))
        return orig_scan_unique(table, columns, scope_filter=scope_filter)

    monkeypatch.setattr(repo_run2, "_scan_unique_arrow_columns", _spy_scan_unique)
    touched_services.clear()
    moment_2 = moment + timedelta(seconds=state.COOLDOWN_SECONDS + 10)
    out2 = history.run_chunk(
        catalog=catalog,
        repository=repo_run2,
        checkpoint=checkpoint,
        service_cls=FakeService,
        enabled=lambda: True,
        current_running=lambda: False,
        consume=lambda _: None,
        now=moment_2,
    )
    assert out2["scope"] == "ENG-Premier League=2324"
    assert out2["wave"] == 2
    wave1_scans = [
        call
        for call in roster_scans_run2
        if call[1].get("season") in {"2526", "2425"}
    ]
    assert wave1_scans == []

    # 3) New match batch committed on Wave-1 ENG-Premier League=2526 with new player 909:
    #    manifest fingerprint changes immediately -> invalidates cached roster -> syncs player 909!
    ko_new = naive_now - timedelta(days=20)
    repo.commit_scope_bundle(
        league="ENG-Premier League",
        season="2526",
        entity_group="schedule",
        datasets={
            "whoscored_schedule": [
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 8101,
                    "game": "Game-8101",
                    "date": naive_now - timedelta(days=41),
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "has_preview": True,
                    "stage_id": 22001,
                },
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 8199,
                    "game": "Game-8199",
                    "date": ko_new,
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "has_preview": False,
                    "stage_id": 22001,
                },
            ]
        },
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="f" * 64,
        raw_uris=["s3://raw/sched-8199.json.gz"],
        checked_stage_ids=[22001],
    )
    repo.commit_matches(
        [
            _sample_match_commit(
                league="ENG-Premier League",
                season="2526",
                game_id=8199,
                payload_sha256="0" * 63 + "9",
                kickoff=ko_new,
                fetched_at=ko_new + timedelta(days=1),
                player_ids=(101, 909),
            )
        ]
    )

    repo_run3 = WhoScoredRepository(catalog_factory=factory)
    touched_services.clear()
    moment_3 = moment_2 + timedelta(seconds=state.COOLDOWN_SECONDS + 10)
    out3 = history.run_chunk(
        catalog=catalog,
        repository=repo_run3,
        checkpoint=checkpoint,
        service_cls=FakeService,
        enabled=lambda: True,
        current_running=lambda: False,
        consume=lambda _: None,
        now=moment_3,
    )
    assert out3["scope"] == "ENG-Premier League=2526"
    assert out3["wave"] == 1
    assert touched_services == [("ENG-Premier League=2526", "profiles", [909])]


def test_pyiceberg_filtered_batch_counts_identities_and_legacy_check(tmp_path):
    repo = _make_repo(tmp_path)
    repo.ensure_schema()

    ko1 = datetime(2025, 10, 1, 15, 0)
    ko2 = datetime(2025, 10, 8, 15, 0)
    c1 = _sample_match_commit(
        league="ENG-Premier League",
        season="2526",
        game_id=7101,
        payload_sha256="1" * 64,
        kickoff=ko1,
        fetched_at=ko1 + timedelta(hours=2),
        player_ids=(101, 202),
    )
    c2 = _sample_match_commit(
        league="ENG-Premier League",
        season="2526",
        game_id=7102,
        payload_sha256="2" * 64,
        kickoff=ko2,
        fetched_at=ko2 + timedelta(hours=2),
        player_ids=(303, 404),
    )
    repo.commit_matches([c1, c2])

    # Filtered match physical counts match exact event counts for only the requested batch.
    ev_counts = repo._match_physical_counts(
        "whoscored_events",
        [c1.batch_id, "missing-batch"],
        league="ENG-Premier League",
        season="2526",
    )
    assert ev_counts == {c1.batch_id: len(c1.events)}
    assert repo.has_physical_legacy_rows("ENG-Premier League", "2526") is False

    # Filtered profile counts & identities work and detect player_id BatchConflict.
    p1 = ProfileCommit(
        player_id=101,
        profile={
            "name": "Player-101",
            "current_team_id": 13,
            "current_team_name": "Arsenal",
            "shirt_number": 7,
            "age": 24,
            "date_of_birth": date(2002, 1, 1),
            "height_cm": 180,
            "nationality": "England",
            "country_code": "gb-eng",
            "positions": "FW",
        },
        payload_sha256="a" * 64,
        raw_uri="s3://raw/p101.html.gz",
        transport_mode="direct",
        participations=(
            {
                "record_type": "season",
                "region_id": 252,
                "tournament_id": 2,
                "source_season_id": 10901,
                "stage_id": 22001,
                "game_id": None,
                "tournament": "Premier League",
                "season": "2025/2026",
                "stage": None,
                "team_id": 13,
                "team": "Arsenal",
                "position": "FW",
                "source_path": "/Players/101/Show",
                "payload_json": "{}",
            },
        ),
        participations_status="available",
        characteristics=({"kind": "strength", "name": "Passing", "category": "Passing", "level": "Very Strong"},),
        fetched_at=ko1 + timedelta(hours=3),
    )
    repo.commit_profiles([p1])
    assert repo._profile_batch_counts_pyiceberg(
        "whoscored_player_characteristics", [p1.batch_id, "other"]
    ) == {p1.batch_id: 1}
    assert repo._profile_version_identities_pyiceberg([p1.batch_id]) == [
        (p1.batch_id, 101, p1.payload_sha256, p1.parser_version, 1)
    ]

    # Legacy NULL-batch detection via IsNull(batch_col) fast path.
    repo.writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 7199,
                    "team_id": 13,
                    "team": "Arsenal",
                    "player_id": 999,
                    "player": "Legacy",
                    "shirt_no": 9,
                    "position": "FW",
                    "is_first_eleven": True,
                    "is_man_of_the_match": False,
                    "rating": 7.0,
                    "formation": "433",
                    "_game_batch_id": None,
                    "_ingested_at": ko1,
                }
            ]
        ),
        database=repo.schema,
        table="whoscored_lineups",
        mode="append",
        partition_spec=[("league", "identity"), ("season", "identity")],
        source="whoscored",
    )
    assert repo.has_physical_legacy_rows("ENG-Premier League", "2526") is True


def test_whoscored_writer_append_arrow_fast_path_handles_nullable_float_ints(tmp_path):
    from unittest.mock import patch

    repo = _make_repo(tmp_path)
    df = pd.DataFrame(
        [
            {"league": "L1", "season": "2526", "game_id": 10, "minute": 1.0, "label": "goal"},
            {"league": "L1", "season": "2526", "game_id": 11, "minute": float("nan"), "label": "card"},
        ]
    )
    contracts = {
        "league": "VARCHAR",
        "season": "VARCHAR",
        "game_id": "BIGINT",
        "minute": "BIGINT",
        "label": "VARCHAR",
        "_source": "VARCHAR",
        "_ingested_at": "TIMESTAMP(6)",
        "_batch_id": "VARCHAR",
    }
    with patch.object(
        repo.writer,
        "commit_arrow_append",
        wraps=repo.writer.commit_arrow_append,
    ) as arrow_spy:
        repo.writer.write_dataframe(
            df,
            database="bronze",
            table="whoscored_arrow_fast",
            partition_spec=[("league", "identity"), ("season", "identity")],
            mode="append",
            column_contracts=contracts,
        )
    arrow_spy.assert_called_once()
    rows = repo.writer.scan_keys(
        "bronze", "whoscored_arrow_fast", ("game_id", "minute", "label")
    ).to_pylist()
    assert sorted(rows, key=lambda r: r["game_id"]) == [
        {"game_id": 10, "minute": 1, "label": "goal"},
        {"game_id": 11, "minute": None, "label": "card"},
    ]


def test_history_coverage_sqlite_cache_round_trip_and_batch_pruning(tmp_path):
    from datetime import datetime, timezone
    from unittest.mock import patch
    from scrapers.whoscored.history_state import HistoryState

    repo = _make_repo(tmp_path)
    hs = HistoryState(tmp_path / "history.sqlite")
    now_ts = 1_800_000_000.0
    sample = {
        ("ENG-Premier League", "2526"): {
            "schedule_ready": True,
            "closeable": 10,
            "closed": 8,
            "unknown_stages": 0,
            "closed_day": 2,
            "stage_ids": (101, 102),
            "checked_stage_ids": (101,),
            "deferred_stages": 1,
        }
    }
    hs.put_coverage_cache("1:2:3:2026-12-30T10:00:00", sample, now=now_ts, ttl_seconds=55.0)
    got = hs.get_coverage_cache("1:2:3:2026-12-30T10:00:00", now=now_ts + 10.0)
    assert got == sample
    assert isinstance(got[("ENG-Premier League", "2526")]["stage_ids"], tuple)
    assert isinstance(got[("ENG-Premier League", "2526")]["checked_stage_ids"], tuple)
    assert hs.get_coverage_cache("1:2:3:2026-12-30T10:00:00", now=now_ts + 60.0) is None
    assert hs.get_coverage_cache("9:2:3:2026-12-30T10:00:00", now=now_ts + 10.0) is None

    # Verify _current_schedule_rows_pyiceberg passes in_filters for _scope_batch_id.
    repo.writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 1,
                    "status": 6,
                    "date": datetime(2026, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None),
                    "is_lineup_confirmed": True,
                    "stage_id": 101,
                    "_scope_batch_id": "wss2-live",
                    "_ingested_at": datetime(2026, 1, 2, tzinfo=timezone.utc).replace(tzinfo=None),
                },
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 1,
                    "status": 6,
                    "date": datetime(2026, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None),
                    "is_lineup_confirmed": True,
                    "stage_id": 101,
                    "_scope_batch_id": "wss2-dead",
                    "_ingested_at": datetime(2026, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None),
                },
            ]
        ),
        database=repo.schema,
        table="whoscored_schedule",
        mode="append",
        partition_spec=[("league", "identity"), ("season", "identity")],
        source="whoscored",
    )
    with patch.object(
        repo,
        "_latest_scope_batches_by_group",
        return_value={"schedule": {"batch_id": "wss2-live"}},
    ), patch.object(
        repo, "_scan_projected", wraps=repo._scan_projected
    ) as scan_spy:
        rows = repo._current_schedule_rows_pyiceberg(
            "ENG-Premier League", "2526", ("game_id", "status", "stage_id")
        )
    assert len(rows) == 1 and rows[0]["_scope_batch_id"] == "wss2-live"
    assert scan_spy.call_args.kwargs["in_filters"] == {"_scope_batch_id": ["wss2-live"]}


def test_match_manifest_incremental_update_tracks_na_counts_and_concurrent_writes(tmp_path):
    from datetime import datetime, timezone

    repo = _make_repo(tmp_path)
    t0 = datetime(2026, 12, 30, 10, 0, 0)
    t1 = datetime(2026, 12, 30, 10, 5, 0)
    base_row = {
        "league": "ENG-Premier League",
        "season": "2526",
        "game_id": 77,
        "batch_id": "wsna2-1",
        "state": "not_available",
        "raw_uri": "s3://raw/1",
        "payload_sha256": "a" * 64,
        "fetched_at": t0,
        "completed_at": t0,
        "_ingested_at": t0,
    }
    repo.write_failure_rows([base_row])
    full = repo._match_manifest_all_scopes()
    assert full[("ENG-Premier League", "2526")][2][77] == 1
    assert repo._match_manifest_all_loaded is True

    # Sequential append keeps cache hot and increments na_counts accurately.
    prev_snap = repo._match_manifest_snap_id
    second_row = {**base_row, "batch_id": "wsna2-2", "fetched_at": t1, "completed_at": t1, "_ingested_at": t1}
    repo.write_failure_rows([second_row])
    assert repo._match_manifest_all_loaded is True
    assert repo._match_manifest_snap_id != prev_snap
    assert repo._match_manifest_by_scope[("ENG-Premier League", "2526")][2][77] == 2

    # External/concurrent append changes parent_snapshot_id -> invalidates cleanly.
    stale_snap = repo._match_manifest_snap_id
    ext_row = {**base_row, "game_id": 88, "batch_id": "wsna2-ext", "fetched_at": t1, "completed_at": t1, "_ingested_at": t1}
    repo._write_pyiceberg_table("whoscored_match_ingest_manifest", pd.DataFrame([ext_row]), mode="append")
    repo._match_manifest_snap_id = stale_snap  # simulate sibling worker winning commit race
    repo._match_manifest_all_loaded = True
    third_row = {**base_row, "game_id": 99, "batch_id": "wsna2-3", "fetched_at": t1, "completed_at": t1, "_ingested_at": t1}
    repo.write_failure_rows([third_row])
    assert repo._match_manifest_all_loaded is False
    reloaded = repo._match_manifest_all_scopes()
    assert set(reloaded[("ENG-Premier League", "2526")][0]) == {77, 88, 99}


def test_cleanup_superseded_player_stage_batches_skips_delete_when_zero_rows(
    tmp_path, monkeypatch
):
    import json
    from scrapers.whoscored.repository import (
        PARSER_VERSION,
        SCOPE_MANIFEST_TABLE,
        STAGE_XG_FEED_POLICY,
    )

    repo = _make_repo(tmp_path)
    t0 = datetime(2026, 12, 20, 10, 0, 0)
    t1 = datetime(2026, 12, 27, 10, 0, 0)
    states_json = json.dumps(
        {
            "__feed_policy__": STAGE_XG_FEED_POLICY,
            "__feed_checks__": {"100": {"checked_at": t1.isoformat(), "final": True}},
            "__feeds__": {},
        }
    )
    manifests = [
        {
            "league": "INT-World Cup",
            "season": "2026",
            "entity_group": "stages",
            "batch_id": "wss2-old",
            "entity_counts_json": json.dumps({"whoscored_player_stage_stats": 1}),
            "dataset_states_json": states_json,
            "payload_sha256": "a" * 64,
            "raw_uris_json": "[]",
            "parser_version": PARSER_VERSION,
            "state": "success",
            "completed_at": t0,
            "_ingested_at": t0,
        },
        {
            "league": "INT-World Cup",
            "season": "2026",
            "entity_group": "stages",
            "batch_id": "wss2-new",
            "entity_counts_json": json.dumps({"whoscored_player_stage_stats": 1}),
            "dataset_states_json": states_json,
            "payload_sha256": "b" * 64,
            "raw_uris_json": "[]",
            "parser_version": PARSER_VERSION,
            "state": "success",
            "completed_at": t1,
            "_ingested_at": t1,
        },
    ]
    repo._write_pyiceberg_table(
        SCOPE_MANIFEST_TABLE, pd.DataFrame(manifests), mode="append"
    )
    player_row = {
        "league": "INT-World Cup",
        "season": "2026",
        "stage_id": 100,
        "source_category": "xg-stats",
        "entity_key": "k1",
        "_scope_batch_id": "wss2-new",
    }
    repo._write_pyiceberg_table(
        "whoscored_player_stage_stats", pd.DataFrame([player_row]), mode="append"
    )

    delete_calls = []
    orig_delete = repo._delete_pyiceberg_rows

    def spy_delete(table, predicate):
        delete_calls.append((table, predicate))
        return orig_delete(table, predicate)

    monkeypatch.setattr(repo, "_delete_pyiceberg_rows", spy_delete)
    # No physical rows for wss2-old -> must NOT invoke target.delete()!
    repo.cleanup_stage_feed_snapshot("INT-World Cup", "2026", batch_id="wss2-new")
    assert delete_calls == []

    # Now add a physical superseded row -> MUST invoke delete and remove only old row.
    old_row = {**player_row, "entity_key": "k0", "_scope_batch_id": "wss2-old"}
    repo._write_pyiceberg_table(
        "whoscored_player_stage_stats", pd.DataFrame([old_row]), mode="append"
    )
    repo.cleanup_stage_feed_snapshot("INT-World Cup", "2026", batch_id="wss2-new")
    assert len(delete_calls) == 1
    assert repo._scope_batch_count(
        "whoscored_player_stage_stats",
        league="INT-World Cup",
        season="2026",
        batch_id="wss2-old",
    ) == 0
    assert repo._scope_batch_count(
        "whoscored_player_stage_stats",
        league="INT-World Cup",
        season="2026",
        batch_id="wss2-new",
    ) == 1


def test_iter_stage_xg_rows_pyiceberg_streams_chunks_and_frozen_daily_scopes(
    tmp_path, monkeypatch
):
    import json
    from datetime import date
    from types import SimpleNamespace
    import scrapers.whoscored.repository as repo_mod
    from scrapers.whoscored.repository import (
        PARSER_VERSION,
        SCOPE_MANIFEST_TABLE,
        STAGE_XG_FEED_POLICY,
    )

    repo = _make_repo(tmp_path)
    t1 = datetime(2026, 12, 20, 10, 0, 0)
    states_json = json.dumps(
        {
            "__feed_policy__": STAGE_XG_FEED_POLICY,
            "__feed_checks__": {
                "1": {"checked_at": t1.isoformat(), "final": True},
                "2": {"checked_at": t1.isoformat(), "final": True},
            },
            "__feeds__": {},
        }
    )
    manifests = [
        {
            "league": "L",
            "season": "2526",
            "entity_group": "season",
            "batch_id": "wss2-sched",
            "entity_counts_json": json.dumps({"whoscored_schedule": 10}),
            "dataset_states_json": json.dumps({"__checked_stage_ids__": [1, 2]}),
            "payload_sha256": "c" * 64,
            "raw_uris_json": "[]",
            "parser_version": PARSER_VERSION,
            "state": "success",
            "completed_at": t1,
            "_ingested_at": t1,
        },
        {
            "league": "L",
            "season": "2526",
            "entity_group": "stages",
            "batch_id": "wss2-xg",
            "entity_counts_json": json.dumps(
                {
                    "whoscored_player_stage_stats": 3,
                    "whoscored_team_stage_stats": 2,
                }
            ),
            "dataset_states_json": states_json,
            "payload_sha256": "d" * 64,
            "raw_uris_json": "[]",
            "parser_version": PARSER_VERSION,
            "state": "success",
            "completed_at": t1,
            "_ingested_at": t1,
        },
    ]
    repo._write_pyiceberg_table(
        SCOPE_MANIFEST_TABLE, pd.DataFrame(manifests), mode="append"
    )
    xg_rows = [
        {
            "league": "L",
            "season": "2526",
            "stage_id": sid,
            "source_category": "xg-stats",
            "entity_key": key,
            "_scope_batch_id": "wss2-xg",
        }
        for sid, key in ((1, "b"), (1, "a"), (2, "c"))
    ]
    repo._write_pyiceberg_table(
        "whoscored_player_stage_stats", pd.DataFrame(xg_rows), mode="append"
    )

    monkeypatch.setattr(repo_mod, "_STAGE_XG_STAGE_CHUNK", 1)
    streamed = list(
        repo.iter_stage_xg_rows(
            "L",
            "2526",
            table="whoscored_player_stage_stats",
            stage_ids=[1, 2],
            batch_id="wss2-xg",
        )
    )
    assert [r["entity_key"] for r in streamed] == ["a", "b", "c"]
    assert all("_scope_batch_id" not in r for r in streamed)

    closed_season = SimpleNamespace(
        scope=SimpleNamespace(competition_id="L", season_id="2526"),
        is_active=False,
        end=date(2026, 5, 24),
    )
    active_season = SimpleNamespace(
        scope=SimpleNamespace(competition_id="L", season_id="2627"),
        is_active=True,
        end=date(2027, 5, 24),
    )
    assert repo.frozen_daily_scopes_ready(
        [closed_season, active_season],
        daily_part="matches",
        split_lanes=True,
        as_of=date(2026, 12, 30),
    ) == {"L=2526"}
    assert repo.frozen_daily_scopes_ready(
        [closed_season, active_season],
        daily_part="stages",
        as_of=date(2026, 12, 30),
    ) == {"L=2526"}
    # With split_lanes=False and missing history coverage, closed season stays active.
    assert repo.frozen_daily_scopes_ready(
        [closed_season],
        daily_part="matches",
        split_lanes=False,
        as_of=date(2026, 12, 30),
    ) == set()
    # Empty expected_stage_ids fails open (must NOT freeze).
    with monkeypatch.context() as mp:
        mp.setattr(repo, "latest_schedule_stage_ids", lambda *_args: ())
        assert repo.frozen_daily_scopes_ready(
            [closed_season],
            daily_part="stages",
            as_of=date(2026, 12, 30),
        ) == set()
    # A newer partial stage manifest missing one STAGE_XG_CATEGORIES key must NOT freeze.
    t2 = datetime(2026, 12, 21, 10, 0, 0)
    repo._write_pyiceberg_table(
        SCOPE_MANIFEST_TABLE,
        pd.DataFrame(
            [
                {
                    "league": "L",
                    "season": "2526",
                    "entity_group": "stages",
                    "batch_id": "wss2-xg-partial",
                    "entity_counts_json": json.dumps(
                        {"whoscored_team_stage_stats": 2}
                    ),
                    "dataset_states_json": states_json,
                    "payload_sha256": "e" * 64,
                    "raw_uris_json": "[]",
                    "parser_version": PARSER_VERSION,
                    "state": "success",
                    "completed_at": t2,
                    "_ingested_at": t2,
                }
            ]
        ),
        mode="append",
    )
    assert repo.frozen_daily_scopes_ready(
        [closed_season],
        daily_part="stages",
        as_of=date(2026, 12, 30),
    ) == set()


@pytest.mark.unit
def test_pyiceberg_cleans_superseded_scope_and_catalog_batches_safely(tmp_path):
    """Wave 3: CoW cleanup purges displaced batches while protecting siblings, NULL legacy, and catalog parent."""
    import json
    from datetime import date

    from scrapers.whoscored.catalog import WhoScoredCatalog
    from scrapers.whoscored.repository import (
        CATALOG_MANIFEST_TABLE,
        catalog_payload_sha256,
        catalog_raw_provenance_sha256,
    )

    repo = _make_repo(tmp_path)
    repo.ensure_schema()
    league, season = "ENG-Premier League", "2526"

    # 1. Seed NULL legacy schedule row + unpublished orphan batch (neither may be deleted)
    base_sched = {
        "league": league,
        "season": season,
        "game_id": 1001,
        "game": "A-B",
        "date": datetime(2026, 8, 15, 14, 0),
        "status": 6,
        "is_lineup_confirmed": True,
        "match_is_opta": True,
        "stage_id": 10,
    }
    repo._write_pyiceberg_table(
        "whoscored_schedule",
        pd.DataFrame(
            [
                {**base_sched, "game_id": 9001, "_scope_batch_id": None},
                {**base_sched, "game_id": 9002, "_scope_batch_id": "wss2-orphan"},
            ]
        ),
        mode="append",
    )

    # 2. Commit schedule generation 1 under entity_group="schedule" and sibling group="season"
    b_sched_1 = repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="schedule",
        datasets={"whoscored_schedule": [base_sched]},
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="1" * 64,
        raw_uris=["s3://raw/sched-1.json.gz"],
    )
    sibling_row = {**base_sched, "game_id": 2001}
    b_season_sibling = repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="season",
        datasets={"whoscored_schedule": [sibling_row]},
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="2" * 64,
        raw_uris=["s3://raw/season-sib.json.gz"],
    )
    # 3. Commit schedule generation 2 under entity_group="schedule" -> must purge b_sched_1 ONLY
    sched_2 = [base_sched, {**base_sched, "game_id": 1002}]
    b_sched_2 = repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="schedule",
        datasets={"whoscored_schedule": sched_2},
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="3" * 64,
        raw_uris=["s3://raw/sched-2.json.gz"],
    )
    sched_tbl = repo.pyiceberg_writer.scan_table("bronze", "whoscored_schedule")
    batch_col = sched_tbl["_scope_batch_id"].to_pylist()
    assert b_sched_1 not in batch_col
    assert batch_col.count(b_sched_2) == 2
    assert batch_col.count(b_season_sibling) == 1
    assert batch_col.count("wss2-orphan") == 1
    assert batch_col.count(None) == 1

    # 4. Catalog cleanup: 3 generations -> gen 3 keeps gen 3 + parent gen 2, purges gen 1 rows, keeps all 3 manifests
    comp_row = {
        "competition_id": "ENG-Premier League",
        "region_id": 252,
        "region_name": "England",
        "tournament_id": 2,
        "tournament_name": "Premier League",
        "eligibility": "included",
        "classification_reason": "senior_men",
        "classifier_version": "senior-men-v3",
    }

    def _commit_cat(gen_idx: int, src_season_id: int, parent=None):
        season_row = {
            "competition_id": "ENG-Premier League",
            "region_id": 252,
            "tournament_id": 2,
            "season_id": "2526",
            "source_season_id": src_season_id,
            "season_format": "split_year",
            "is_active": True,
            "eligibility": "included",
            "classification_reason": "inherited_from_tournament",
        }
        stage_row = {
            "competition_id": "ENG-Premier League",
            "league": "ENG-Premier League",
            "season": "2526",
            "region_id": 252,
            "tournament_id": 2,
            "source_season_id": src_season_id,
            "stage_id": 20000 + gen_idx,
            "stage": "Premier League",
            "eligibility": "included",
            "classification_reason": "inherited_from_tournament",
        }
        cat = WhoScoredCatalog.from_discovery_rows(
            [comp_row], [season_row], [stage_row]
        )
        as_of = date(2026, 10, gen_idx)
        inputs = [
            {
                "target_id": f"whoscored:catalog:g{gen_idx}",
                "url": "https://www.whoscored.com/",
                "raw_uri": f"s3://raw/cat{gen_idx}.html.gz",
                "sha256": str(gen_idx) * 64,
                "as_of_date": as_of.isoformat(),
            }
        ]
        prov = catalog_raw_provenance_sha256(inputs)
        payload = catalog_payload_sha256(cat.to_rows())
        bid = repo.persist_discovered_catalog(
            cat,
            discovery_batch_id=f"wscat-clean-{gen_idx}",
            raw_uri=f"s3://raw/cat{gen_idx}.html.gz",
            payload_sha256=payload,
            raw_inputs=inputs,
            raw_provenance_sha256=prov,
            discovery_mode="full_history" if parent is None else "incremental",
            as_of_date=as_of,
            parent_catalog_batch_id=None if parent is None else parent[0],
            parent_catalog_payload_sha256=None if parent is None else parent[1],
            parent_catalog_raw_provenance_sha256=None if parent is None else parent[2],
        )
        return (bid, payload, prov)

    g1 = _commit_cat(1, 9101)
    g2 = _commit_cat(2, 9102, parent=g1)
    g3 = _commit_cat(3, 9103, parent=g2)

    stages_tbl = repo.pyiceberg_writer.scan_table("bronze", "whoscored_stages")
    stage_batches = set(stages_tbl["_catalog_batch_id"].to_pylist())
    assert stage_batches == {g2[0], g3[0]}
    assert (
        repo.pyiceberg_writer.scan_table("bronze", CATALOG_MANIFEST_TABLE).num_rows
        == 3
    )
    # Full lineage validation to genesis still succeeds!
    loaded_gen, _ = repo.load_catalog_generation_snapshot(batch_id=g3[0])
    assert loaded_gen["catalog_batch_id"] == g3[0]

    # 5. Stage feed (team + player) cleanup + idempotent retry under STAGE_XG_FEED_POLICY
    from scrapers.whoscored.repository import STAGE_XG_FEED_POLICY

    feed_states = {
        "10:team:xg-teamstats:summary": "available",
        "10:player:xg-stats:summary": "available",
    }
    feed_checks = {
        "10": {"checked_at": "2026-10-01T10:00:00+00:00", "final": True}
    }

    def _xg_rows(table, key_prefix, count, category):
        return [
            {
                "league": league,
                "season": season,
                "stage_id": 10,
                "source_category": category,
                "entity_key": f"{key_prefix}-{i}",
            }
            for i in range(count)
        ]

    b_xg_1 = repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="stages",
        datasets={
            "whoscored_team_stage_stats": _xg_rows(
                "whoscored_team_stage_stats", "t", 2, "xg-teamstats"
            ),
            "whoscored_player_stage_stats": _xg_rows(
                "whoscored_player_stage_stats", "p", 2, "xg-stats"
            ),
        },
        distinct_keys={
            "whoscored_team_stage_stats": "entity_key",
            "whoscored_player_stage_stats": "entity_key",
        },
        payload_sha256="4" * 64,
        raw_uris=["s3://raw/xg-1.json.gz"],
        feed_states=feed_states,
        feed_policy=STAGE_XG_FEED_POLICY,
        feed_checks=feed_checks,
    )
    xg_2_args = dict(
        league=league,
        season=season,
        entity_group="stages",
        datasets={
            "whoscored_team_stage_stats": _xg_rows(
                "whoscored_team_stage_stats", "t", 3, "xg-teamstats"
            ),
            "whoscored_player_stage_stats": _xg_rows(
                "whoscored_player_stage_stats", "p", 3, "xg-stats"
            ),
        },
        distinct_keys={
            "whoscored_team_stage_stats": "entity_key",
            "whoscored_player_stage_stats": "entity_key",
        },
        payload_sha256="5" * 64,
        raw_uris=["s3://raw/xg-2.json.gz"],
        feed_states=feed_states,
        feed_policy=STAGE_XG_FEED_POLICY,
        feed_checks=feed_checks,
    )
    b_xg_2 = repo.commit_scope_bundle(**xg_2_args)
    assert repo.commit_scope_bundle(**xg_2_args) == b_xg_2
    for tbl in ("whoscored_team_stage_stats", "whoscored_player_stage_stats"):
        tbl_batches = repo.pyiceberg_writer.scan_table("bronze", tbl)[
            "_scope_batch_id"
        ].to_pylist()
        assert b_xg_1 not in tbl_batches
        assert tbl_batches.count(b_xg_2) == 3


@pytest.mark.unit
def test_offline_replay_single_scope_and_all_scopes_zero_transport(
    tmp_path, monkeypatch
):
    """Wave 4: offline replay reads raw blobs by SHA-256 with zero transport/proxy."""
    import gzip
    import hashlib
    import json
    from datetime import date
    from pathlib import Path

    from dags.scripts import run_whoscored_scraper as runner
    from scrapers.whoscored.catalog import WhoScoredCatalog
    from scrapers.whoscored.raw_store import WhoScoredRawStore, match_page_target
    from scrapers.whoscored.repository import (
        MATCH_MANIFEST_TABLE,
        catalog_payload_sha256,
        catalog_raw_provenance_sha256,
    )
    from scrapers.whoscored.transport import WhoScoredTransport

    def _forbid_transport(*_args, **_kwargs):
        raise AssertionError("transport forbidden in offline replay")

    monkeypatch.setattr(WhoScoredTransport, "__init__", _forbid_transport)
    repo = _make_repo(tmp_path)
    repo.ensure_schema()

    comp_row = {
        "competition_id": "ENG-Premier League",
        "region_id": 252,
        "region_name": "England",
        "tournament_id": 2,
        "tournament_name": "Premier League",
        "eligibility": "included",
        "classification_reason": "senior_men",
        "classifier_version": "senior-men-v3",
    }
    season_row = {
        "competition_id": "ENG-Premier League",
        "region_id": 252,
        "tournament_id": 2,
        "season_id": "2526",
        "source_season_id": 9155,
        "season_format": "split_year",
        "is_active": True,
        "eligibility": "included",
        "classification_reason": "inherited_from_tournament",
    }
    stage_row = {
        "competition_id": "ENG-Premier League",
        "league": "ENG-Premier League",
        "season": "2526",
        "region_id": 252,
        "tournament_id": 2,
        "source_season_id": 9155,
        "stage_id": 20001,
        "stage": "Premier League",
        "eligibility": "included",
        "classification_reason": "inherited_from_tournament",
    }
    cat = WhoScoredCatalog.from_discovery_rows(
        [comp_row], [season_row], [stage_row]
    )
    as_of = date(2026, 10, 1)
    inputs = [
        {
            "target_id": "whoscored:catalog:off",
            "url": "https://www.whoscored.com/",
            "raw_uri": "s3://raw/cat-off.html.gz",
            "sha256": "a" * 64,
            "as_of_date": as_of.isoformat(),
        }
    ]
    repo.persist_discovered_catalog(
        cat,
        discovery_batch_id="wscat-off-1",
        raw_uri="s3://raw/cat-off.html.gz",
        payload_sha256=catalog_payload_sha256(cat.to_rows()),
        raw_inputs=inputs,
        raw_provenance_sha256=catalog_raw_provenance_sha256(inputs),
        discovery_mode="full_history",
        as_of_date=as_of,
        parent_catalog_batch_id=None,
        parent_catalog_payload_sha256=None,
        parent_catalog_raw_provenance_sha256=None,
    )

    league, season, game_id = "ENG-Premier League", "2526", 1946345
    fixture = (
        Path(__file__).resolve().parents[2]
        / "fixtures"
        / "whoscored"
        / f"match-{game_id}.raw.gz"
    )
    with gzip.open(fixture, "rb") as fh:
        html_bytes = fh.read()
    raw_dir = tmp_path / "raw-store"
    raw_store = WhoScoredRawStore.from_uri(raw_dir.as_uri())
    rec = raw_store.store_bytes(
        match_page_target(game_id),
        html_bytes,
        content_type="text/html",
        charset="utf-8",
    )
    # Verify single-GET hash loader verifies integrity directly.
    text, uri, wire = raw_store.load_blob_by_hash(rec.content_hash)
    assert hashlib.sha256(text.encode("utf-8")).hexdigest() == rec.content_hash
    assert wire == rec.encoded_bytes and uri

    repo.commit_scope_bundle(
        league=league,
        season=season,
        entity_group="schedule",
        datasets={
            "whoscored_schedule": [
                {
                    "league": league,
                    "season": season,
                    "game_id": game_id,
                    "game": "Bayern Munich-Chelsea",
                    "date": datetime(2025, 9, 17, 19, 0),
                    "status": 6,
                    "is_lineup_confirmed": True,
                    "match_is_opta": True,
                    "stage_id": 20001,
                }
            ]
        },
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="b" * 64,
        raw_uris=["s3://raw/sched-off.json.gz"],
    )
    repo._write_pyiceberg_table(
        MATCH_MANIFEST_TABLE,
        pd.DataFrame(
            [
                {
                    "league": league,
                    "season": season,
                    "game_id": game_id,
                    "game": "Bayern Munich-Chelsea",
                    "batch_id": "ws2-v3-" + "1" * 64,
                    "payload_sha256": rec.content_hash,
                    "raw_uri": uri,
                    "parser_version": "whoscored-parser-v8",
                    "availability_version": "v1",
                    "state": "success",
                    "is_final": True,
                    "is_opta": True,
                    "events_count": 0,
                    "lineups_count": 0,
                    "lineups_available": True,
                    "fetched_at": datetime(2026, 10, 1, 10, 0),
                    "completed_at": datetime(2026, 10, 1, 10, 0),
                    "_ingested_at": datetime(2026, 10, 1, 10, 0),
                }
            ]
        ),
        mode="append",
    )

    monkeypatch.setattr(runner, "_new_repository", lambda: repo)
    monkeypatch.setattr(runner, "_new_offline_raw_store", lambda: raw_store)
    monkeypatch.setenv("WHOSCORED_SCHEMA_READY", "1")
    out1 = tmp_path / "offline-scope.json"
    rc1 = runner.main(
        [
            "replay",
            "--offline",
            "--scope",
            f"{league}={season}",
            "--replay-io-workers",
            "2",
            "--replay-parse-workers",
            "1",
            "--output",
            str(out1),
        ]
    )
    assert rc1 == 0
    rep1 = json.loads(out1.read_text(encoding="utf-8"))
    assert rep1["transport_policy"] == "offline"
    assert rep1["direct_only"] is False
    assert rep1["entities"]["events"]["rows_written"] > 100
    assert (
        repo.pyiceberg_writer.scan_table("bronze", "whoscored_events").num_rows
        == rep1["entities"]["events"]["rows_written"]
    )

    # Re-running --all-scopes --only-outdated-parser now skips the upgraded v9 match!
    out2 = tmp_path / "offline-all.json"
    rc2 = runner.main(
        [
            "replay",
            "--offline",
            "--all-scopes",
            "--only-outdated-parser",
            "--replay-parse-workers",
            "1",
            "--output",
            str(out2),
        ]
    )
    assert rc2 == 0
    rep2 = json.loads(out2.read_text(encoding="utf-8"))
    assert rep2["rows"] == 0


@pytest.mark.unit
def test_offline_replay_review_edge_cases_and_isolation(tmp_path, monkeypatch):
    """Wave 4 Round 1 fixes: zero-transport imports, hash errors, fallback, limit=0, not_available, Trino paths."""
    import gzip
    import subprocess
    import sys
    from datetime import datetime
    from pathlib import Path
    from types import SimpleNamespace

    from scrapers.whoscored import offline_replay
    from scrapers.whoscored.domain import SeasonFormat, WhoScoredScope
    from scrapers.whoscored.parsers import PARSER_VERSION
    from scrapers.whoscored.raw_store import (
        RawObjectCorrupt,
        RawStoreError,
        WhoScoredRawStore,
        match_page_target,
    )
    from scrapers.whoscored.repository import (
        MATCH_MANIFEST_TABLE,
        WhoScoredRepository,
        deterministic_match_not_available_batch_id,
    )

    # 1. Fresh-process check: importing offline_replay never pulls in service/transport.
    worktree_root = str(Path(__file__).resolve().parents[3])
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; sys.path.insert(0, %r); "
                "import scrapers.whoscored.offline_replay; "
                "assert 'scrapers.whoscored.service' not in sys.modules; "
                "assert 'scrapers.whoscored.transport' not in sys.modules"
            )
            % worktree_root,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert probe.returncode == 0, probe.stderr

    # 2. load_blob_by_hash validation & corruption errors + RawObjectNotFound fallback.
    raw_store = WhoScoredRawStore.from_uri((tmp_path / "raw-edge").as_uri())
    with pytest.raises(RawStoreError, match="Invalid raw content SHA-256"):
        raw_store.load_blob_by_hash("not-a-sha")

    bad_gz_sha = "c" * 64
    raw_store._write_bytes(raw_store._blob_key(bad_gz_sha), b"not-gzip")
    with pytest.raises(RawObjectCorrupt, match="Invalid gzip blob"):
        raw_store.load_blob_by_hash(bad_gz_sha)

    mismatch_sha = "d" * 64
    raw_store._write_bytes(raw_store._blob_key(mismatch_sha), gzip.compress(b"hello"))
    with pytest.raises(RawObjectCorrupt, match="Content integrity mismatch"):
        raw_store.load_blob_by_hash(mismatch_sha)

    fallback_html = b"<html><body>fallback</body></html>"
    rec_fb = raw_store.store_bytes(
        match_page_target(777),
        fallback_html,
        content_type="text/html",
        charset="utf-8",
    )
    cand_missing_sha = SimpleNamespace(game_id=777, payload_sha256="e" * 64)
    _cand, loaded_info, load_err = offline_replay._load_one_raw_page(
        raw_store, cand_missing_sha
    )
    assert load_err is None and loaded_info is not None
    assert loaded_info[0] == fallback_html.decode("utf-8")
    assert loaded_info[2] == rec_fb.content_hash

    # 3. _run_parse_batch falls back cleanly on PermissionError / NotImplementedError / OSError.
    scope = WhoScoredScope("ENG-Premier League", "2526", SeasonFormat.SPLIT_YEAR)
    loaded_items = [
        (SimpleNamespace(game_id=i, game="A-B"), ("<html></html>", "s3://u", "f" * 64, 10))
        for i in range(1, offline_replay._PARALLEL_PARSE_MIN_ITEMS + 1)
    ]
    for exc_cls in (PermissionError, NotImplementedError, OSError):
        def _boom(*_a, _exc=exc_cls, **_kw):
            raise _exc("no semlock")

        monkeypatch.setattr(offline_replay, "ProcessPoolExecutor", _boom)
        parsed = offline_replay._run_parse_batch(loaded_items, scope, parse_workers=2)
        assert len(parsed) == len(loaded_items)
        assert [row[0] for row in parsed] == [item[0].game_id for item in loaded_items]

    # 4. limit=0 returns [], and --only-outdated-parser skips both success & not_available at current PARSER_VERSION.
    repo = _make_repo(tmp_path)
    repo.ensure_schema()
    no_mc_html = (
        b"<html><head><title>Match Centre</title></head>"
        b"<body>matchId: 888001 no centre data</body></html>"
    )
    rec_na = raw_store.store_bytes(
        match_page_target(888001),
        no_mc_html,
        content_type="text/html",
        charset="utf-8",
    )
    na_uri = raw_store.object_uri(rec_na.blob_key)
    repo._write_pyiceberg_table(
        MATCH_MANIFEST_TABLE,
        pd.DataFrame(
            [
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 888001,
                    "game": "Home-Away",
                    "batch_id": "ws2-v3-" + "2" * 64,
                    "payload_sha256": rec_na.content_hash,
                    "raw_uri": na_uri,
                    "parser_version": "whoscored-parser-v8",
                    "availability_version": "v1",
                    "state": "not_available",
                    "is_final": True,
                    "is_opta": True,
                    "events_count": 0,
                    "lineups_count": 0,
                    "lineups_available": False,
                    "fetched_at": datetime(2026, 10, 1, 10, 0),
                    "completed_at": datetime(2026, 10, 1, 10, 0),
                    "_ingested_at": datetime(2026, 10, 1, 10, 0),
                },
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 888002,
                    "game": "Home-Away 2",
                    "batch_id": "ws2-v3-" + "3" * 64,
                    "payload_sha256": "9" * 64,
                    "raw_uri": "s3://raw/888002.html.gz",
                    "parser_version": PARSER_VERSION,
                    "availability_version": "v1",
                    "state": "not_available",
                    "is_final": True,
                    "is_opta": True,
                    "events_count": 0,
                    "lineups_count": 0,
                    "lineups_available": False,
                    "fetched_at": datetime(2026, 10, 1, 10, 0),
                    "completed_at": datetime(2026, 10, 1, 10, 0),
                    "_ingested_at": datetime(2026, 10, 1, 10, 0),
                },
            ]
        ),
        mode="append",
    )
    assert (
        repo.list_offline_replay_candidates("ENG-Premier League", "2526", limit=0) == []
    )
    outdated = repo.list_offline_replay_candidates(
        "ENG-Premier League", "2526", only_outdated_parser=True
    )
    assert [c.game_id for c in outdated] == [888001]

    # 5. Offline replay writes deterministic not_available manifest for valid page without matchCentreData.
    monkeypatch.setattr(
        offline_replay,
        "is_valid_match_page_without_matchcentre",
        lambda _html, *, game_id: game_id == 888001,
    )
    res_na = offline_replay.replay_scope_offline(
        scope=scope,
        repository=repo,
        raw_store=raw_store,
        only_outdated_parser=True,
        parse_workers=1,
        ensure_schema=False,
    )
    assert res_na.errors == []
    assert res_na.counts.get("not_available") == 1
    expected_fbid = deterministic_match_not_available_batch_id(
        888001,
        league="ENG-Premier League",
        season="2526",
        failure_code="source_not_available",
        http_status=200,
        payload_sha256=rec_na.content_hash,
        raw_uri=na_uri,
    )
    assert res_na.committed_batches["match_not_available"] == [expected_fbid]
    # Now both 888001 (replayed to v9 not_available) and 888002 are skipped.
    assert (
        repo.list_offline_replay_candidates(
            "ENG-Premier League", "2526", only_outdated_parser=True
        )
        == []
    )

    # 6. Trino SQL paths for scopes_with_persisted_match_manifests and list_offline_replay_candidates.
    class _FakeTrino:
        def __init__(self):
            self.queries = []

        def table_exists(self, _schema, _table):
            return True

        def execute_query(self, sql):
            self.queries.append(sql)
            if "SELECT DISTINCT league, season" in sql:
                return [("ENG-Premier League", "2526")]
            if "whoscored_schedule_current" in sql:
                return [(900, "TeamA-TeamB", datetime(2025, 9, 1, 18, 0), True, 6)]
            return [
                (900, "TeamA-TeamB", datetime(2025, 9, 1, 18, 0), True, 1, "a" * 64, "s3://r/900", "whoscored-parser-v8", "success", 200, 100, "direct"),
                (901, "TeamC-TeamD", datetime(2025, 9, 2, 18, 0), True, 1, "b" * 64, "s3://r/901", PARSER_VERSION, "not_available", 200, 50, "direct"),
            ]

    trino_repo = WhoScoredRepository(trino=_FakeTrino(), writer=object())
    assert trino_repo.scopes_with_persisted_match_manifests() == {("ENG-Premier League", "2526")}
    assert trino_repo.list_offline_replay_candidates("ENG-Premier League", "2526", limit=0) == []
    trino_cands = trino_repo.list_offline_replay_candidates(
        "ENG-Premier League", "2526", only_outdated_parser=True
    )
    assert [c.game_id for c in trino_cands] == [900]
    assert trino_cands[0].game == "TeamA-TeamB"
