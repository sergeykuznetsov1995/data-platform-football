"""Offline SqlCatalog unit tests for Zero-Trino FotMob PyIceberg writer & repository (#2729)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta
import json
from pathlib import Path

import pandas as pd
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
import pytest

from scrapers.base import trino_manager as base_trino
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.fotmob.domain import ProbeStatus, ScopeDecision
from scrapers.fotmob.repository import (
     FotMobRepository,
    LEGACY_PARSER_VERSION,
    MANIFEST_TABLE,
    ManifestStatus,
    PARSER_VERSION,
    SCOPE_OBSERVATIONS_TABLE,
    TABLE_PARTITIONS,
    TableRows,
    TargetCommit,
    utc_now,
)
from scrapers.fotmob.trino_instrumentation import (
    FOTMOB_TABLE_SCHEMAS,
    FotMobIcebergWriter,
    ensure_fotmob_pyiceberg_table,
    iceberg_arrow_to_trino_types,
)
from scrapers.fotmob.writer_lock import WriterLockBusy, WriterLockLost


pytestmark = pytest.mark.unit

_REPO_ROOT = Path(__file__).resolve().parents[3]
_BRONZE_SCHEMAS_PATH = _REPO_ROOT / "tests" / "fixtures" / "bronze_schemas.json"


def _sha(seed: str) -> str:
    import hashlib

    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


@pytest.fixture(autouse=True)
def _forbid_trino_connections(monkeypatch):
    monkeypatch.setattr(
        base_trino.TrinoTableManager,
        "_create_connection",
        lambda self: pytest.fail("Zero-Trino FotMob PyIceberg path must not connect to Trino"),
    )


@pytest.fixture
def sql_catalog(tmp_path: Path) -> SqlCatalog:
    wh = tmp_path / "warehouse"
    wh.mkdir()
    return SqlCatalog(
        "test_fotmob_sql_catalog",
        **{
            "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
            "warehouse": f"file://{wh}",
        },
    )


@pytest.fixture
def pywriter(sql_catalog: SqlCatalog) -> PyIcebergBronzeWriter:
    return PyIcebergBronzeWriter(
        catalog_factory=lambda: sql_catalog,
    )


@pytest.fixture
def fotmob_writer(pywriter: PyIcebergBronzeWriter) -> FotMobIcebergWriter:
    return FotMobIcebergWriter(run_id="fotmob-unit-2729", pyiceberg_writer=pywriter)


def test_all_fotmob_serving_schemas_match_bronze_schemas_json_100_percent(
    pywriter: PyIcebergBronzeWriter,
):
    """Guarantee 100% column & type parity for FotMob Silver v2 (#2694, 24 tables incl. heatmaps)."""
    payload = json.loads(_BRONZE_SCHEMAS_PATH.read_text(encoding="utf-8"))
    expected_fotmob_tables = {
        name.split(".", 1)[1][: -len("_current")]: spec["columns"]
        for name, spec in payload["tables"].items()
        if name.startswith("bronze.fotmob_") and name.endswith("_current")
    }
    assert len(expected_fotmob_tables) == 18

    for table_name, expected_cols in sorted(expected_fotmob_tables.items()):
        assert table_name in FOTMOB_TABLE_SCHEMAS, f"Missing canonical schema for {table_name}"
        partition_cols = TABLE_PARTITIONS.get(table_name, ())
        tbl = ensure_fotmob_pyiceberg_table(
            pywriter,
            "bronze",
            table_name,
            partition_cols=partition_cols,
        )
        actual_trino_types = {
            col: typ.lower()
            for col, typ in iceberg_arrow_to_trino_types(
                schema_to_pyarrow(tbl.schema())
            ).items()
        }
        assert actual_trino_types == expected_cols, (
            f"Schema mismatch for {table_name}: {actual_trino_types} != {expected_cols}"
        )


def test_ensure_schema_creates_and_evolves_fixed_tables_without_trino(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    import pyarrow as pa

    # Simulate an older scope observations table missing probe_attempt_count.
    legacy_scope_schema = pa.schema(
        [
            field
            for field in FOTMOB_TABLE_SCHEMAS[SCOPE_OBSERVATIONS_TABLE]
            if field.name != "probe_attempt_count"
        ]
    )
    pywriter.ensure_table(
        "bronze",
        SCOPE_OBSERVATIONS_TABLE,
        legacy_scope_schema,
        partition_columns=("competition_id",),
    )

    repo = FotMobRepository(writer=fotmob_writer, batch_size=10)
    repo.ensure_schema()

    for table_name in (
        MANIFEST_TABLE,
        SCOPE_OBSERVATIONS_TABLE,
        "fotmob_heatmap_player_identities",
    ):
        assert fotmob_writer.table_exists("bronze", table_name)

    evolved_scope = pywriter.load_table("bronze", SCOPE_OBSERVATIONS_TABLE)
    evolved_names = {f.name for f in evolved_scope.schema().fields}
    assert "probe_attempt_count" in evolved_names


def test_append_commit_flush_and_reconciliation_idempotency(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    ts1 = datetime(2026, 12, 10, 18, 0, 0)
    ts2 = datetime(2026, 12, 10, 21, 0, 0)
    repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo.ensure_schema()

    ls_commit_1 = TargetCommit(
        run_id="run-1",
        target_type="league_season",
        target_key=_sha("ls-47-2026-1"),
        status=ManifestStatus.SUCCESS,
        competition_id="47",
        source_season_key="2026/2027",
        content_hash=_sha("ls-body-1"),
        raw_uri="s3://fotmob-raw/ls1.json.gz",
        fetched_at=ts1,
        completed_at=ts1,
    )
    match_row_unfin = {
        "competition_id": 47,
        "source_season_key": "2026/2027",
        "match_id": 9001,
        "utc_time": "2026-12-10T19:00:00Z",
        "finished": False,
        "cancelled": False,
        "postponed": "false",
        "home_team_id": 8456,
        "away_team_id": 9825,
        "page_url": "/matches/a-vs-b#9001",
    }
    heatmap_commit = TargetCommit(
        run_id="run-1",
        target_type="heatmap",
        target_key=_sha("hm-9001"),
        status=ManifestStatus.SUCCESS,
        competition_id="47",
        source_season_key="2026/2027",
        entity_id="9001",
        content_hash=_sha("hm-body-1"),
        raw_uri="s3://fotmob-raw/hm9001.json.gz",
        fetched_at=ts2,
        completed_at=ts2,
    )
    repo.commit(
        ls_commit_1,
        datasets=[
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[match_row_unfin],
            )
        ],
    )
    repo.commit(
        heatmap_commit,
        datasets=[
            TableRows(
                table="fotmob_heatmap_assets",
                entity_type="heatmap_assets",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    {
                        "competition_id": 47,
                        "source_season_key": "2026/2027",
                        "match_id": 9001,
                        "asset_status": "ok",
                        "player_count": 1,
                        "point_count": 1,
                    }
                ],
            ),
            TableRows(
                table="fotmob_heatmap_points",
                entity_type="heatmap_points",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    {
                        "competition_id": 47,
                        "source_season_key": "2026/2027",
                        "match_id": 9001,
                        "player_id": 1083323,
                        "point_index": 0,
                        "x": 52.5,
                        "y": 34.0,
                    }
                ],
            ),
        ],
    )
    paths = repo.flush(respect_min_interval=False)
    assert "iceberg.bronze.fotmob_matches" in paths
    assert "iceberg.bronze.fotmob_heatmap_assets" in paths
    assert "iceberg.bronze.fotmob_heatmap_points" in paths
    assert f"iceberg.bronze.{MANIFEST_TABLE}" in paths

    # Append a newer observation where match 9001 is now finished=True (append-only history).
    ls_commit_2 = TargetCommit(
        run_id="run-2",
        target_type="league_season",
        target_key=_sha("ls-47-2026-1"),
        status=ManifestStatus.SUCCESS,
        competition_id="47",
        source_season_key="2026/2027",
        content_hash=_sha("ls-body-2"),
        raw_uri="s3://fotmob-raw/ls2.json.gz",
        fetched_at=ts2,
        completed_at=ts2,
    )
    match_row_fin = {**match_row_unfin, "finished": True}

    # Pre-write physical row WITHOUT manifest to simulate a lost writer response before manifest commit.
    pre_df = pd.DataFrame(
        [
            {
                **match_row_fin,
                "_target_batch_id": ls_commit_2.batch_id,
                "_payload_sha256": ls_commit_2.content_hash,
                "_parser_version": PARSER_VERSION,
                "_raw_uri": ls_commit_2.raw_uri,
                "_observed_at": ts2,
                "_ingested_at": ts2,
            }
        ]
    )
    fotmob_writer.write_dataframe(
        pre_df,
        "bronze",
        "fotmob_matches",
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
    )
    assert pywriter.scan_table("bronze", "fotmob_matches").num_rows == 2

    repo_retry = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo_retry.commit(
        ls_commit_2,
        datasets=[
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[match_row_fin],
            )
        ],
    )
    repo_retry.flush(respect_min_interval=False)
    # Physical rows were reconciled, NOT duplicated (still 2 rows: unfinished + finished).
    assert pywriter.scan_table("bronze", "fotmob_matches").num_rows == 2
    manifest_count_after_retry = pywriter.scan_table("bronze", MANIFEST_TABLE).num_rows
    assert manifest_count_after_retry == 3

    # Re-flushing the exact same run/commit reconciles both physical rows AND manifest fingerprint.
    repo_same_run = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo_same_run.commit(
        ls_commit_2,
        datasets=[
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[match_row_fin],
            )
        ],
    )
    repo_same_run.flush(respect_min_interval=False)
    assert pywriter.scan_table("bronze", "fotmob_matches").num_rows == 2
    assert pywriter.scan_table("bronze", MANIFEST_TABLE).num_rows == 3

    # A confirmed batch whose physical rows disagree with pending rows fails closed!
    repo_corrupt = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo_corrupt.commit(
        ls_commit_2,
        datasets=[
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    match_row_fin,
                    {**match_row_fin, "match_id": 9999},
                ],
            )
        ],
    )
    with pytest.raises(RuntimeError):
        repo_corrupt.flush(respect_min_interval=False)


def test_orphan_batch_cleanup_uses_replace_scope_including_shrinking_row_count(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    ts = datetime(2026, 12, 11, 12, 0, 0)
    repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo.ensure_schema()

    good_commit = TargetCommit(
        run_id="r-good",
        target_type="league_season",
        target_key=_sha("good-ls"),
        status=ManifestStatus.SUCCESS,
        competition_id="47",
        source_season_key="2026/2027",
        content_hash=_sha("good-body"),
        raw_uri="s3://fotmob-raw/good.json.gz",
        fetched_at=ts,
        completed_at=ts,
    )
    repo.commit(
        good_commit,
        datasets=[
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    {
                        "competition_id": 47,
                        "source_season_key": "2026/2027",
                        "match_id": 1001,
                        "utc_time": "2026-12-11T15:00:00Z",
                        "finished": True,
                        "cancelled": False,
                        "postponed": "false",
                    }
                ],
            )
        ],
    )
    repo.flush(respect_min_interval=False)

    orphan_commit = TargetCommit(
        run_id="r-orphan",
        target_type="league_season",
        target_key=_sha("orphan-ls"),
        status=ManifestStatus.SUCCESS,
        competition_id="47",
        source_season_key="2026/2027",
        content_hash=_sha("orphan-body"),
        raw_uri="s3://fotmob-raw/orphan.json.gz",
        fetched_at=ts,
        completed_at=ts,
    )
    # Seed 2 unconfirmed orphan rows in (47, 2026/2027) AND 1 stray orphan row in (47, 2025/2026).
    fotmob_writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 7771,
                    "utc_time": "2026-12-11T16:00:00Z",
                    "finished": False,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": orphan_commit.batch_id,
                    "_observed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 7772,
                    "utc_time": "2026-12-11T17:00:00Z",
                    "finished": False,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": orphan_commit.batch_id,
                    "_observed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "competition_id": 47,
                    "source_season_key": "2025/2026",
                    "match_id": 7773,
                    "utc_time": "2025-12-11T17:00:00Z",
                    "finished": False,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": orphan_commit.batch_id,
                    "_observed_at": ts,
                    "_ingested_at": ts,
                },
            ]
        ),
        "bronze",
        "fotmob_matches",
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
    )

    # Recovery writes 1 valid row (< 2 corrupt orphan rows) -> min_replace_ratio=1e-9 allows clean purge!
    recover_repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    recover_repo.commit(
        orphan_commit,
        datasets=[
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    {
                        "competition_id": 47,
                        "source_season_key": "2026/2027",
                        "match_id": 2002,
                        "utc_time": "2026-12-11T18:00:00Z",
                        "finished": True,
                        "cancelled": False,
                        "postponed": "false",
                    }
                ],
            )
        ],
    )
    recover_repo.flush(respect_min_interval=False)

    stored = pywriter.scan_table("bronze", "fotmob_matches").to_pylist()
    assert sorted(r["match_id"] for r in stored) == [1001, 2002]


def test_team_snapshot_reparse_uses_upsert_scope_and_cleans_moved_partition(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    ts = datetime(2026, 12, 12, 10, 0, 0)
    repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo.ensure_schema()

    team_commit = TargetCommit(
        run_id="r-team-1",
        target_type="team",
        target_key=_sha("team-8456"),
        status=ManifestStatus.SUCCESS,
        entity_id="8456",
        content_hash=_sha("team-payload-1"),
        raw_uri="s3://fotmob-raw/team-8456.json.gz",
        fetched_at=ts,
        completed_at=ts,
    )
    repo.commit(
        team_commit,
        datasets=[
            TableRows(
                table="fotmob_team_snapshots",
                entity_type="team_snapshots",
                partition_cols=("snapshot_date",),
                rows=[
                    {
                        "team_id": "8456",
                        "team_name": "Manchester City",
                        "snapshot_date": "2026-12-12",
                        "venue_capacity": None,
                        "observed_at": ts,
                    }
                ],
            )
        ],
    )
    repo.flush(respect_min_interval=False)

    # Re-parse same raw payload/parser with enriched venue_capacity on a new snapshot_date (#1771).
    reparse_commit = TargetCommit(
        run_id="r-team-2",
        target_type="team",
        target_key=_sha("team-8456"),
        status=ManifestStatus.SUCCESS,
        entity_id="8456",
        content_hash=_sha("team-payload-1"),
        raw_uri="s3://fotmob-raw/team-8456.json.gz",
        fetched_at=ts,
        completed_at=ts + timedelta(minutes=5),
    )
    repo2 = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo2.commit(
        reparse_commit,
        datasets=[
            TableRows(
                table="fotmob_team_snapshots",
                entity_type="team_snapshots",
                partition_cols=("snapshot_date",),
                rows=[
                    {
                        "team_id": "8456",
                        "team_name": "Manchester City",
                        "snapshot_date": "2026-12-13",
                        "venue_capacity": "53400",
                        "observed_at": ts,
                    }
                ],
            )
        ],
    )
    repo2.flush(respect_min_interval=False)

    rows = pywriter.scan_table("bronze", "fotmob_team_snapshots").to_pylist()
    assert len(rows) == 1
    assert rows[0]["snapshot_date"] == "2026-12-13"
    assert rows[0]["venue_capacity"] == "53400"


def test_repository_manifest_and_current_reads_on_sql_catalog(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    now = utc_now().replace(microsecond=0)
    recent_iso = (now - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    old_iso = (now - timedelta(days=20)).strftime("%Y-%m-%dT%H:%M:%SZ")

    repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo.ensure_schema()

    # 1. All leagues catalog discovery (2 runs, 1 tombstoned competition)
    for idx, (r_id, obs_dt, comps) in enumerate(
        [
            (
                "disc-1",
                now - timedelta(hours=4),
                [
                    {"competition_id": 47, "discovery_date": "2026-12-12", "discovery_run_id": "disc-1", "is_tombstoned": False},
                    {"competition_id": 999, "discovery_date": "2026-12-12", "discovery_run_id": "disc-1", "is_tombstoned": True},
                ],
            ),
            (
                "disc-2",
                now - timedelta(hours=2),
                [
                    {"competition_id": 47, "discovery_date": "2026-12-12", "discovery_run_id": "disc-2", "is_tombstoned": False},
                    {"competition_id": 55, "discovery_date": "2026-12-12", "discovery_run_id": "disc-2", "is_tombstoned": False},
                ],
            ),
        ]
    ):
        repo.commit(
            TargetCommit(
                run_id=r_id,
                target_type="all_leagues",
                target_key=_sha(f"all-leagues-{idx}"),
                status=ManifestStatus.SUCCESS,
                content_hash=_sha(f"al-hash-{idx}"),
                raw_uri=f"s3://fotmob-raw/al-{idx}.json.gz",
                attempts=1,
                fetched_at=obs_dt,
                completed_at=obs_dt,
            ),
            datasets=[
                TableRows(
                    table="fotmob_competitions",
                    entity_type="competitions",
                    rows=comps,
                )
            ],
        )

    # 2. Scope profile evidence
    repo.commit(
        TargetCommit(
            run_id="disc-2",
            target_type="competition_profile",
            target_key=_sha("prof-47"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            entity_id="47",
            content_hash=_sha("prof-47-body"),
            raw_uri="s3://fotmob-raw/prof-47.json.gz",
            fetched_at=now - timedelta(hours=2),
            completed_at=now - timedelta(hours=2),
        ),
        datasets=[
            TableRows(
                table=SCOPE_OBSERVATIONS_TABLE,
                entity_type="scope_observations",
                partition_cols=("competition_id",),
                rows=[
                    {
                        "competition_id": "47",
                        "catalog_name": "Premier League",
                        "profile_name": "Premier League",
                        "source_gender": "male",
                        "source_age_group": "senior",
                        "source_type": "league",
                        "probe_status": ProbeStatus.SUCCESS.value,
                        "decision": ScopeDecision.INCLUDED.value,
                        "reason": "included senior men",
                        "policy_rule": "R1",
                        "classifier_version": "v1",
                        "profile_target_key": _sha("prof-47"),
                        "profile_content_hash": _sha("prof-47-body"),
                        "catalog_fingerprint": "fp-47",
                        "authoritative_miss_count": 0,
                        "probe_attempt_count": 1,
                        "observed_at": now - timedelta(hours=2),
                        "discovery_run_id": "disc-2",
                    }
                ],
            )
        ],
    )

    # 3. Competition seasons discovery
    repo.commit(
        TargetCommit(
            run_id="disc-2",
            target_type="competition_seasons",
            target_key=_sha("cs-47"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            entity_id="47",
            content_hash=_sha("cs-47-body"),
            raw_uri="s3://fotmob-raw/cs-47.json.gz",
            fetched_at=now - timedelta(hours=1),
            completed_at=now - timedelta(hours=1),
        )
    )

    # 4. League season matches + field inventory
    ls_key = _sha("ls-47-2026")
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="league_season",
            target_key=ls_key,
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            source_season_key="2026/2027",
            content_hash=_sha("ls-47-2026-body"),
            raw_uri="s3://fotmob-raw/ls-47.json.gz",
            fetched_at=now - timedelta(minutes=50),
            completed_at=now - timedelta(minutes=50),
        ),
        datasets=[
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    {
                        "competition_id": 47,
                        "source_season_key": "2026/2027",
                        "match_id": 3001,
                        "utc_time": recent_iso,
                        "finished": True,
                        "cancelled": False,
                        "postponed": "false",
                        "home_team_id": 8456,
                        "away_team_id": 9825,
                        "page_url": "/matches/m#3001",
                    },
                    {
                        "competition_id": 47,
                        "source_season_key": "2026/2027",
                        "match_id": 3002,
                        "utc_time": old_iso,
                        "finished": True,
                        "cancelled": False,
                        "postponed": "false",
                        "home_team_id": 8456,
                        "away_team_id": 9825,
                        "page_url": "/matches/m#3002",
                    },
                ],
            ),
            TableRows(
                table="fotmob_field_inventory",
                entity_type="field_inventory",
                partition_cols=("target_type",),
                rows=[
                    {
                        "target_type": "league_season",
                        "competition_id": "47",
                        "source_season_key": "2026/2027",
                        "json_path": "$.matches.allMatches[].id",
                        "disposition": "mapped",
                    }
                ],
            ),
        ],
    )
    # An empty zero-row success manifest for league_season must NOT hide nonempty calendar 3001/3002!
    repo.commit(
        TargetCommit(
            run_id="wave-empty",
            target_type="league_season",
            target_key=_sha("ls-47-2026-empty"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            source_season_key="2026/2027",
            content_hash=_sha("empty-body"),
            raw_uri="s3://fotmob-raw/ls-empty.json.gz",
            fetched_at=now - timedelta(minutes=40),
            completed_at=now - timedelta(minutes=40),
        )
    )

    # 5. Match observation + failed attempt on another match
    match_target_key = _sha("match-3001")
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="match",
            target_key=match_target_key,
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            source_season_key="2026/2027",
            entity_id="3001",
            content_hash=_sha("match-3001-body"),
            raw_uri="s3://fotmob-raw/m-3001.json.gz",
            capabilities={"source_observed_at": (now - timedelta(minutes=30)).isoformat()},
            fetched_at=now - timedelta(minutes=30),
            completed_at=now - timedelta(minutes=30),
        ),
        datasets=[
            TableRows(
                table="fotmob_match_payloads",
                entity_type="match_payloads",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    {
                        "competition_id": "47",
                        "source_season_key": "2026/2027",
                        "match_id": 3001,
                        "utc_time": recent_iso,
                        "payload_json": "{}",
                    }
                ],
            )
        ],
    )
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="match",
            target_key=_sha("match-3002-fail"),
            status=ManifestStatus.RETRYABLE_FAILURE,
            competition_id="47",
            source_season_key="2026/2027",
            entity_id="3002",
            error_code="http_503",
            attempts=1,
            completed_at=now - timedelta(minutes=25),
        )
    )

    # 6. Squad & Player snapshots for player collector reads
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="team",
            target_key=_sha("squad-8456"),
            status=ManifestStatus.SUCCESS,
            entity_id="8456",
            content_hash=_sha("squad-8456-body"),
            raw_uri="s3://fotmob-raw/team-8456.json.gz",
            fetched_at=now - timedelta(minutes=20),
            completed_at=now - timedelta(minutes=20),
        ),
        datasets=[
            TableRows(
                table="fotmob_squad_snapshots",
                entity_type="squad_snapshots",
                partition_cols=("snapshot_date",),
                rows=[
                    {"team_id": "8456", "member_type": "player", "member_id": "101", "snapshot_date": "2026-12-12"},
                    {"team_id": "8456", "member_type": "player", "member_id": "102", "snapshot_date": "2026-12-12"},
                    {"team_id": "8456", "member_type": "player", "member_id": "103", "snapshot_date": "2026-12-12"},
                    {"team_id": "8456", "member_type": "player", "member_id": "104", "snapshot_date": "2026-12-12"},
                    {"team_id": "8456", "member_type": "coach", "member_id": "999", "snapshot_date": "2026-12-12"},
                ],
            )
        ],
    )
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="player",
            target_key=_sha("player-101"),
            status=ManifestStatus.SUCCESS,
            entity_id="101",
            content_hash=_sha("player-101-body"),
            raw_uri="s3://fotmob-raw/p-101.json.gz",
            attempts=1,
            fetched_at=now - timedelta(minutes=15),
            completed_at=now - timedelta(minutes=15),
        ),
        datasets=[
            TableRows(
                table="fotmob_player_snapshots",
                entity_type="player_snapshots",
                partition_cols=("snapshot_date",),
                rows=[{"player_id": "101", "player_name": "P101", "snapshot_date": "2026-12-12"}],
            )
        ],
    )
    # Player 104 recently not_available -> excluded by cooldown; Player 103 failed earlier -> attempted after never-attempted 102.
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="player",
            target_key=_sha("player-104-na"),
            status=ManifestStatus.NOT_AVAILABLE,
            entity_id="104",
            attempts=1,
            completed_at=now - timedelta(hours=1),
        )
    )
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="player",
            target_key=_sha("player-103-fail"),
            status=ManifestStatus.RETRYABLE_FAILURE,
            entity_id="103",
            attempts=1,
            completed_at=now - timedelta(hours=2),
        )
    )

    # 7. Scope / competition completion & source gap & scope attempts
    plan_sig = "plan-v2-sig"
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="scope_completion",
            target_key=_sha("sc-47-2026"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            source_season_key="2026/2027",
            entity_id=plan_sig,
            completed_at=now - timedelta(minutes=10),
        )
    )
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="competition_completion",
            target_key=_sha("cc-47"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            source_season_key=None,
            entity_id=plan_sig,
            completed_at=now - timedelta(minutes=9),
        )
    )
    repo.commit(
        TargetCommit(
            run_id="wave-1",
            target_type="scope_source_gap",
            target_key=_sha("sg-55-2020"),
            status=ManifestStatus.NOT_AVAILABLE,
            competition_id="55",
            source_season_key="2020/2021",
            entity_id=plan_sig,
            capabilities={
                "plan_signature": plan_sig,
                "outcome": "source_gap",
                "match_ids": [99001, 99002],
                "available_match_ids": [99001],
                "source_gap_matches": [
                    {
                        "match_id": 99002,
                        "target_key": _sha("gap-99002"),
                        "raw_uri": "s3://fotmob-raw/gap-99002.json.gz",
                        "content_hash": _sha("gap-99002-body"),
                        "run_id": "wave-0",
                        "observed_at": (now - timedelta(hours=3)).isoformat(),
                        "reason": "source_data_not_found",
                    }
                ],
            },
            completed_at=now - timedelta(minutes=8),
        )
    )
    repo.record_scope_attempt(
        run_id="wave-1",
        competition_id=47,
        source_season_key="2026/2027",
        plan_signature=plan_sig,
        outcome="success",
        reason="done",
        last_attempt_at=now - timedelta(minutes=7),
    )
    repo.flush(respect_min_interval=False)

    # Verify non-preloaded direct PyIceberg queries on a fresh repository instance!
    reader = FotMobRepository(writer=fotmob_writer, batch_size=50)
    assert reader.has_committed_matches(47, "2026/2027") is True
    assert reader.has_committed_matches(47, "1999/2000") is False

    ev = reader.latest_scope_evidence([47, 55])
    assert set(ev) == {47}
    assert ev[47].decision == ScopeDecision.INCLUDED
    assert ev[47].probe_attempt_count == 1

    assert [r["match_id"] for r in reader.stored_match_rows([3001, 3002])] == [3001, 3002]
    assert [r["match_id"] for r in reader.stored_match_rows()] == [3001]

    assert reader.latest_success(match_target_key)["target_key"] == match_target_key
    assert reader.latest_success(match_target_key, run_id="wave-1") is not None
    assert reader.latest_success(match_target_key, run_id="other-run") is None
    assert reader.latest_entity_success("match", 3001)["target_key"] == match_target_key
    assert reader.latest_entity_terminal("player", 104)["status"] == "not_available"
    assert reader.latest_entity_attempt("match", 3002)["status"] == "retryable_failure"
    assert reader.latest_entity_raw_target("match", 3001)["raw_uri"] == "s3://fotmob-raw/m-3001.json.gz"

    disc_times = reader.competition_discovery_times([47, 55])
    assert set(disc_times) == {47}
    assert len(reader.entity_attempt_rows("match", [3001, 3002])) == 2

    assert reader.completed_scope_keys(plan_sig) == {(47, "2026/2027")}
    assert reader.completed_scope_keys(plan_sig, run_id="wave-1") == {(47, "2026/2027")}
    assert reader.completed_scope_keys(plan_sig, run_id="other") == set()
    assert set(reader.source_gap_scope_records(plan_sig)) == {(55, "2020/2021")}
    states = reader.scope_attempt_states(plan_sig)
    assert states[(47, "2026/2027")].attempt_count == 1
    assert set(reader.scope_completion_times(plan_sig)) == {(47, "2026/2027")}
    assert reader.completed_competition_ids(plan_sig) == {47}
    assert set(reader.competition_completion_times(plan_sig)) == {47}

    assert reader.current_squad_player_ids_for_teams([8456]) == {101, 102, 103, 104}
    # Never-attempted 102 first, then oldest-attempted 103; limit=1 picks [102], limit=2 picks [102, 103].
    assert reader.missing_current_squad_player_ids(1) == [102]
    assert reader.missing_current_squad_player_ids(5) == [102, 103]
    assert reader.previous_catalog_snapshots(limit=2) == [{47, 55}, {47}]

    views = reader.ensure_current_views()
    assert "iceberg.bronze.fotmob_matches_current" in views
    assert "iceberg.bronze.fotmob_match_payloads_current" in views

    # Verify preloaded index + shared match_source dict (#2548) + inventory preload
    preloaded = FotMobRepository(writer=fotmob_writer, batch_size=50)
    count = preloaded.preload_manifest_index(run_id="wave-1")
    assert count > 0
    assert preloaded.manifest_index_loaded is True
    ms = preloaded.latest_match_source(match_target_key)
    assert ms is not None and ms["target_type"] == "match"
    assert preloaded.match_source_shared == 1
    assert preloaded.latest_entity_attempt("match", 3002)["run_id"] == "wave-1"

    with preloaded.discovery_inventory([(47, "2026/2027"), (55, "2026/2027")]):
        assert (
            "league_season",
            "47",
            "2026/2027",
            "$.matches.allMatches[].id",
            "mapped",
        ) in preloaded._discovery_inventory

    with preloaded.scope_inventory([(47, "2026/2027"), (55, "2026/2027")], ["league_season"]):
        assert len(preloaded._discovery_inventory) == 1

    # Verify abort() writes interrupted marker via PyIceberg
    abort_repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    abort_repo.commit(
        TargetCommit(
            run_id="wave-abort",
            target_type="match",
            target_key=_sha("match-aborted"),
            status=ManifestStatus.SUCCESS,
            entity_id="8888",
            content_hash=_sha("aborted-body"),
            raw_uri="s3://fotmob-raw/m-8888.json.gz",
        )
    )
    aborted_paths = abort_repo.abort("SIGTERM")
    assert aborted_paths == [f"iceberg.bronze.{MANIFEST_TABLE}"]
    assert reader.latest_entity_attempt("match", 8888)["status"] == "interrupted"


def test_ensure_current_views_fails_closed_on_missing_columns_or_matches_dependency(
    tmp_path: Path,
):
    import pyarrow as pa

    wh = tmp_path / "wh_bad"
    wh.mkdir()
    bad_cat = SqlCatalog(
        "bad_views_cat",
        **{"uri": f"sqlite:///{tmp_path / 'bad.db'}", "warehouse": f"file://{wh}"},
    )
    bad_pyw = PyIcebergBronzeWriter(catalog_factory=lambda: bad_cat)
    bad_writer = FotMobIcebergWriter(run_id="bad-views", pyiceberg_writer=bad_pyw)

    # Create fotmob_match_payloads without fotmob_matches -> must fail closed!
    ensure_fotmob_pyiceberg_table(
        bad_pyw,
        "bronze",
        "fotmob_match_payloads",
        partition_cols=("competition_id", "source_season_key"),
    )
    bad_repo = FotMobRepository(writer=bad_writer)
    with pytest.raises(ValueError, match="payload current requires the matches table"):
        bad_repo.ensure_current_views()

    # Create a broken fotmob_competitions missing _target_batch_id -> must fail closed!
    wh2 = tmp_path / "wh_bad2"
    wh2.mkdir()
    bad_cat2 = SqlCatalog(
        "bad_views_cat2",
        **{"uri": f"sqlite:///{tmp_path / 'bad2.db'}", "warehouse": f"file://{wh2}"},
    )
    bad_pyw2 = PyIcebergBronzeWriter(catalog_factory=lambda: bad_cat2)
    bad_pyw2.ensure_table(
        "bronze",
        "fotmob_competitions",
        pa.schema([pa.field("competition_id", pa.string())]),
    )
    bad_repo2 = FotMobRepository(
        writer=FotMobIcebergWriter(run_id="bad-views-2", pyiceberg_writer=bad_pyw2)
    )
    with pytest.raises(ValueError, match="current view commit columns are missing"):
        bad_repo2.ensure_current_views()


def test_writer_lock_authority_fencing_on_pyiceberg_writer(
    pywriter: PyIcebergBronzeWriter,
):
    writer = FotMobIcebergWriter(run_id="lock-test", pyiceberg_writer=pywriter)
    state = {"owned": True}

    class FakeLease:
        def check(self):
            if not state["owned"]:
                raise WriterLockLost("lease lost mid-flight")

    @contextmanager
    def guard():
        yield FakeLease()

    repo = FotMobRepository(writer=writer, batch_size=1, write_guard=guard)
    repo.ensure_schema()

    # Unleased planning reads work, while unleased direct mutations fail with WriterLockBusy.
    assert writer.table_exists("bronze", MANIFEST_TABLE) is True
    with pytest.raises(WriterLockBusy):
        writer.write_dataframe(
            pd.DataFrame([{"run_id": "x", "target_type": "match"}]),
            "bronze",
            MANIFEST_TABLE,
        )

    # Once lease ownership is lost during a guarded operation, writer & repo latch permanently.
    state["owned"] = False
    with pytest.raises(WriterLockLost):
        repo.ensure_schema()
    with pytest.raises(WriterLockLost):
        writer.table_exists("bronze", MANIFEST_TABLE)


def test_multi_partition_flush_coalesces_into_one_iceberg_snapshot_per_table_and_blocks_trino(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    # Direct _get_trino_manager access on FotMobIcebergWriter must fail closed (Norm N5).
    with pytest.raises(RuntimeError, match="Zero-Trino"):
        fotmob_writer._get_trino_manager()

    ts = datetime(2026, 12, 15, 12, 0, 0)
    repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo.ensure_schema()

    for cid, sk, mid in (
        (47, "2026/2027", 7001),
        (47, "2025/2026", 7002),
        (55, "2026/2027", 7003),
        (87, "2026/2027", 7004),
    ):
        repo.commit(
            TargetCommit(
                run_id="r-coalesce",
                target_type="league_season",
                target_key=_sha(f"ls-{cid}-{sk}"),
                status=ManifestStatus.SUCCESS,
                competition_id=str(cid),
                source_season_key=sk,
                content_hash=_sha(f"body-{cid}-{sk}"),
                raw_uri=f"s3://fotmob-raw/{cid}.json.gz",
                fetched_at=ts,
                completed_at=ts,
            ),
            datasets=[
                TableRows(
                    table="fotmob_matches",
                    entity_type="matches",
                    partition_cols=("competition_id", "source_season_key"),
                    rows=[
                        {
                            "competition_id": cid,
                            "source_season_key": sk,
                            "match_id": mid,
                            "utc_time": "2026-12-15T18:00:00Z",
                            "finished": True,
                            "cancelled": False,
                            "postponed": "false",
                        }
                    ],
                )
            ],
        )
    # Add two more target_types into the same manifest flush + legacy ".0" inventory key test
    repo.commit(
        TargetCommit(
            run_id="r-coalesce",
            target_type="all_leagues",
            target_key=_sha("al-coalesce"),
            status=ManifestStatus.SUCCESS,
            content_hash=_sha("al-body"),
            raw_uri="s3://fotmob-raw/al.json.gz",
            attempts=1,
            fetched_at=ts,
            completed_at=ts,
        ),
        datasets=[
            TableRows(
                table="fotmob_competitions",
                entity_type="competitions",
                rows=[
                    {
                        "competition_id": 47,
                        "discovery_date": "2026-12-15",
                        "discovery_run_id": "disc-coalesce",
                        "is_tombstoned": False,
                    }
                ],
            )
        ],
    )
    repo.commit(
        TargetCommit(
            run_id="r-coalesce",
            target_type="match",
            target_key=_sha("m-7001"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            source_season_key="2026/2027",
            entity_id="7001",
            content_hash=_sha("m-7001-body"),
            raw_uri="s3://fotmob-raw/m7001.json.gz",
            fetched_at=ts,
            completed_at=ts,
        ),
        datasets=[
            TableRows(
                table="fotmob_field_inventory",
                entity_type="field_inventory",
                partition_cols=("target_type",),
                rows=[
                    {
                        "target_type": "match",
                        "competition_id": "47.0",
                        "source_season_key": "2026/2027",
                        "json_path": "$.header.teams",
                        "disposition": "mapped",
                    }
                ],
            )
        ],
    )
    repo.flush(respect_min_interval=False)

    matches_tbl = pywriter.load_table("bronze", "fotmob_matches")
    manifest_tbl = pywriter.load_table("bronze", MANIFEST_TABLE)
    assert len(list(matches_tbl.metadata.snapshots)) == 1
    assert len(list(manifest_tbl.metadata.snapshots)) == 1

    # Seed an uncommitted orphan row in fotmob_competitions under the same discovery_run_id;
    # previous_catalog_snapshots must NOT leak competition_id=9999!
    fotmob_writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 9999,
                    "discovery_date": "2026-12-15",
                    "discovery_run_id": "disc-coalesce",
                    "is_tombstoned": False,
                    "_target_batch_id": "orphan-uncommitted-batch",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                }
            ]
        ),
        "bronze",
        "fotmob_competitions",
        partition_spec=[("discovery_date", "identity")],
    )
    fresh_repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    assert fresh_repo.previous_catalog_snapshots(limit=2) == [{47}]

    # Legacy "47.0" field_inventory row must be seeded & deduplicated on a fresh repo commit for cid=47!
    fresh_repo.commit(
        TargetCommit(
            run_id="r-coalesce-2",
            target_type="match",
            target_key=_sha("m-7002"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            source_season_key="2026/2027",
            entity_id="7002",
            content_hash=_sha("m-7002-body"),
            raw_uri="s3://fotmob-raw/m7002.json.gz",
            fetched_at=ts,
            completed_at=ts,
        ),
        datasets=[
            TableRows(
                table="fotmob_field_inventory",
                entity_type="field_inventory",
                partition_cols=("target_type",),
                rows=[
                    {
                        "target_type": "match",
                        "competition_id": "47",
                        "source_season_key": "2026/2027",
                        "json_path": "$.header.teams",
                        "disposition": "mapped",
                    }
                ],
            )
        ],
    )
    fresh_repo.flush(respect_min_interval=False)
    assert pywriter.scan_table("bronze", "fotmob_field_inventory").num_rows == 1


def test_pyiceberg_table_cache_epoch_invalidation_and_close(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
    monkeypatch,
):
    repo_a = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo_b = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo_a.ensure_schema()

    load_calls = []
    orig_load = pywriter.load_table

    def spy_load(db, tbl):
        load_calls.append((db, tbl))
        return orig_load(db, tbl)

    monkeypatch.setattr(pywriter, "load_table", spy_load)

    t1 = repo_a._pyiceberg_table_or_none(MANIFEST_TABLE)
    t2 = repo_a._pyiceberg_table_or_none(MANIFEST_TABLE)
    assert t1 is t2
    assert len(load_calls) == 1

    # Sibling repo mutating via the same FotMobIcebergWriter bumps _mutation_epoch.
    ts = datetime(2026, 12, 16, 10, 0, 0)
    repo_b.commit(
        TargetCommit(
            run_id="r-epoch",
            target_type="all_leagues",
            target_key=_sha("al-epoch"),
            status=ManifestStatus.SUCCESS,
            content_hash=_sha("al-epoch-body"),
            raw_uri="s3://fotmob-raw/al-epoch.json.gz",
            fetched_at=ts,
            completed_at=ts,
        )
    )
    repo_b.flush(respect_min_interval=False)
    after_flush = len(load_calls)

    t3 = repo_a._pyiceberg_table_or_none(MANIFEST_TABLE)
    assert len(load_calls) == after_flush + 1
    assert t1.current_snapshot() is None
    assert t3.current_snapshot() is not None
    assert t3 is not t1
    t4 = repo_a._pyiceberg_table_or_none(MANIFEST_TABLE)
    assert t4 is t3
    assert len(load_calls) == after_flush + 1

    closed = []
    monkeypatch.setattr(fotmob_writer, "close", lambda: closed.append(True), raising=False)
    repo_a.close()
    assert repo_a._pyiceberg_table_cache == {}
    assert repo_a._committed_success_batches_by_type == {}
    assert closed == [True]


def test_guarded_write_and_flush_retry_invalidate_stale_external_table_cache(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    from pyiceberg.exceptions import CommitFailedException

    repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    repo.ensure_schema()

    # Warm repo's pre-lock table cache on both MANIFEST_TABLE and fotmob_matches.
    ts = datetime(2026, 12, 16, 14, 0, 0)
    seed_commit = TargetCommit(
        run_id="r-seed",
        target_type="league_season",
        target_key=_sha("ls-seed-47"),
        status=ManifestStatus.SUCCESS,
        competition_id="47",
        source_season_key="2025/2026",
        content_hash=_sha("ls-seed-body"),
        raw_uri="s3://fotmob-raw/ls-seed.json.gz",
        fetched_at=ts,
        completed_at=ts,
    )
    seed_dataset = [
        TableRows(
            table="fotmob_matches",
            entity_type="matches",
            partition_cols=("competition_id", "source_season_key"),
            rows=[
                {
                    "competition_id": 47,
                    "source_season_key": "2025/2026",
                    "match_id": 9100,
                    "utc_time": "2026-12-16T16:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                }
            ],
        )
    ]
    repo.commit(seed_commit, datasets=seed_dataset)
    repo.flush(respect_min_interval=False)
    pre_lock_manifest = repo._pyiceberg_table_or_none(MANIFEST_TABLE)
    pre_lock_matches = repo._pyiceberg_table_or_none("fotmob_matches")
    assert pre_lock_manifest is not None and pre_lock_matches is not None

    commit = TargetCommit(
        run_id="r-ext",
        target_type="league_season",
        target_key=_sha("ls-ext-47"),
        status=ManifestStatus.SUCCESS,
        competition_id="47",
        source_season_key="2026/2027",
        content_hash=_sha("ls-ext-body"),
        raw_uri="s3://fotmob-raw/ls-ext.json.gz",
        fetched_at=ts,
        completed_at=ts,
    )
    dataset = [
        TableRows(
            table="fotmob_matches",
            entity_type="matches",
            partition_cols=("competition_id", "source_season_key"),
            rows=[
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 9101,
                    "utc_time": "2026-12-16T18:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                }
            ],
        )
    ]
    repo.commit(commit, datasets=dataset)

    # Another process commits the exact same deterministic batch through a separate
    # FotMobIcebergWriter instance, so repo.writer._mutation_epoch stays unchanged.
    ext_writer = FotMobIcebergWriter(run_id="ext-proc", pyiceberg_writer=pywriter)
    ext_repo = FotMobRepository(writer=ext_writer, batch_size=1)
    ext_repo.commit(commit, datasets=dataset)
    assert repo._pyiceberg_table_or_none("fotmob_matches") is pre_lock_matches
    assert repo._pyiceberg_table_or_none(MANIFEST_TABLE) is pre_lock_manifest

    # Flush enters _guarded_write() -> must invalidate cache before reconciliation so the
    # already-committed external batch is reconciled instead of duplicated!
    paths = repo.flush(respect_min_interval=False)
    assert paths == [
        "iceberg.bronze.fotmob_matches",
        f"iceberg.bronze.{MANIFEST_TABLE}",
    ]
    assert pywriter.scan_table("bronze", "fotmob_matches").num_rows == 2
    assert pywriter.scan_table("bronze", MANIFEST_TABLE).num_rows == 2

    # Also verify CommitFailedException retry invalidates cached handles before second attempt.
    invalidations = []
    orig_inv = repo._invalidate_pyiceberg_table_cache

    def spy_invalidate(table=None):
        if table is None:
            invalidations.append(True)
        return orig_inv(table)

    repo._invalidate_pyiceberg_table_cache = spy_invalidate
    commit2 = TargetCommit(
        run_id="r-retry",
        target_type="all_leagues",
        target_key=_sha("al-retry"),
        status=ManifestStatus.SUCCESS,
        content_hash=_sha("al-retry-body"),
        raw_uri="s3://fotmob-raw/al-retry.json.gz",
        fetched_at=ts,
        completed_at=ts,
    )
    repo.commit(commit2)
    orig_flush_once = repo._flush_once
    attempts = [0]

    def flaky_flush_once(p):
        attempts[0] += 1
        if attempts[0] == 1:
            raise CommitFailedException("simulated snapshot race")
        return orig_flush_once(p)

    repo._flush_once = flaky_flush_once
    repo.flush(respect_min_interval=False)
    assert attempts[0] == 2
    assert len(invalidations) >= 3  # _guarded_write + attempt 1 + attempt 2

    # Also verify abort() enters _guarded_write() and clears stale cache before reconciling.
    invalidations.clear()
    commit3 = TargetCommit(
        run_id="r-abort-cache",
        target_type="match",
        target_key=_sha("m-abort-cache"),
        status=ManifestStatus.SUCCESS,
        entity_id="9102",
        content_hash=_sha("m-abort-body"),
        raw_uri="s3://fotmob-raw/m9102.json.gz",
        fetched_at=ts,
        completed_at=ts,
    )
    repo.commit(commit3)
    repo.abort("SIGTERM")
    assert len(invalidations) >= 1


def test_stream_pyiceberg_tasks_parquet_filter_evolution_and_delete_fallback(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
):
    from pyiceberg.expressions import EqualTo
    from scrapers.fotmob.repository import stream_pyiceberg_tasks

    ts = datetime(2026, 12, 16, 11, 0, 0)
    fotmob_writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": idx,
                    "utc_time": "2026-12-16T18:00:00Z",
                    "finished": idx % 2 == 0,
                    "cancelled": False,
                    "_target_batch_id": f"b-{idx}",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                }
                for idx in range(1, 7)
            ]
        ),
        "bronze",
        "fotmob_matches",
        partition_spec=[("competition_id", "identity"), ("source_season_key", "identity")],
        add_metadata=False,
    )
    tbl = pywriter.load_table("bronze", "fotmob_matches")
    # Delete 1 row via Iceberg v2 positional delete file to exercise delete fallback.
    with tbl.transaction() as tx:
        tx.delete(EqualTo("match_id", 2))
    # Append another delete-free batch AFTER adding a new evolved column (postponed).
    fotmob_writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 55,
                    "source_season_key": "2026/2027",
                    "match_id": 100,
                    "utc_time": "2026-12-16T20:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-100",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                }
            ]
        ),
        "bronze",
        "fotmob_matches",
        partition_spec=[("competition_id", "identity"), ("source_season_key", "identity")],
        add_metadata=False,
    )
    tbl = pywriter.load_table("bronze", "fotmob_matches")
    flt = EqualTo("finished", True)
    tasks = list(tbl.scan(row_filter=flt, selected_fields=("match_id", "postponed")).plan_files())
    # Force ParquetFile.iter_batches on both delete-free AND positional-delete tasks (threshold=0, batch_size=2).
    rows = []
    for batch in stream_pyiceberg_tasks(
        tbl,
        tasks,
        ("match_id", "postponed"),
        row_filter=flt,
        batch_size=2,
        parquet_row_threshold=0,
    ):
        rows.extend(batch.to_pylist())
    mids = sorted(r["match_id"] for r in rows)
    assert mids == [4, 6, 100]
    by_mid = {r["match_id"]: r["postponed"] for r in rows}
    assert by_mid[4] is None
    assert by_mid[100] == "false"

    # Also verify safe ArrowScan fallback when _combine_positional_deletes is absent.
    import pyiceberg.io.pyarrow as pio

    orig_combine = getattr(pio, "_combine_positional_deletes", None)
    try:
        if orig_combine is not None:
            delattr(pio, "_combine_positional_deletes")
        fallback_rows = [
            r["match_id"]
            for b in stream_pyiceberg_tasks(
                tbl,
                tasks,
                ("match_id", "postponed"),
                row_filter=flt,
                batch_size=2,
                parquet_row_threshold=0,
            )
            for r in b.to_pylist()
        ]
        assert sorted(fallback_rows) == [4, 6, 100]
    finally:
        if orig_combine is not None:
            setattr(pio, "_combine_positional_deletes", orig_combine)


def test_scoped_preload_and_inventory_manifest_mappings_without_manifest_rescan(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
    monkeypatch,
):
    ts = datetime(2026, 12, 16, 12, 0, 0)
    writer_repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    writer_repo.ensure_schema()

    # 1) transfers inventory under manifest target_type="transfers_page"
    writer_repo.commit(
        TargetCommit(
            run_id="r-inv",
            target_type="transfers_page",
            target_key=_sha("tr-47"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            entity_id="47:1",
            content_hash=_sha("tr-body"),
            raw_uri="s3://fotmob-raw/tr47.json.gz",
            fetched_at=ts,
            completed_at=ts,
        ),
        datasets=[
            TableRows(
                table="fotmob_field_inventory",
                entity_type="field_inventory",
                partition_cols=("target_type",),
                rows=[
                    {
                        "target_type": "transfers",
                        "competition_id": "47",
                        "source_season_key": None,
                        "json_path": "$.transfers[].name",
                        "disposition": "mapped",
                    }
                ],
            )
        ],
    )
    # 2) league_season inventory under BOTH league_season and competition_seasons manifest types
    writer_repo.commit(
        TargetCommit(
            run_id="r-inv",
            target_type="competition_seasons",
            target_key=_sha("cs-47"),
            status=ManifestStatus.SUCCESS,
            competition_id="47",
            entity_id="47",
            content_hash=_sha("cs-body"),
            raw_uri="s3://fotmob-raw/cs47.json.gz",
            fetched_at=ts,
            completed_at=ts,
        ),
        datasets=[
            TableRows(
                table="fotmob_field_inventory",
                entity_type="field_inventory",
                partition_cols=("target_type",),
                rows=[
                    {
                        "target_type": "league_season",
                        "competition_id": "47",
                        "source_season_key": "2026/2027",
                        "json_path": "$.allAvailableSeasons[]",
                        "disposition": "mapped",
                    }
                ],
            )
        ],
    )
    # 3) team target for scoped-preload fallback test + 4) uncommitted orphan inventory row
    team_key = _sha("team-8456")
    writer_repo.commit(
        TargetCommit(
            run_id="r-inv",
            target_type="team",
            target_key=team_key,
            status=ManifestStatus.SUCCESS,
            entity_id="8456",
            content_hash=_sha("team-body"),
            raw_uri="s3://fotmob-raw/t8456.json.gz",
            fetched_at=ts,
            completed_at=ts,
        )
    )
    writer_repo.flush(respect_min_interval=False)
    fotmob_writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "target_type": "transfers",
                    "competition_id": "47",
                    "source_season_key": None,
                    "json_path": "$.orphan.path",
                    "disposition": "mapped",
                    "_target_batch_id": "orphan-batch",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                }
            ]
        ),
        "bronze",
        "fotmob_field_inventory",
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )

    # Scoped preload loads ONLY transfers_page & competition_seasons (without eagerly populating inventory batch cache).
    scoped_repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    cnt = scoped_repo.preload_manifest_index(target_types=("transfers_page", "competition_seasons"))
    assert cnt == 2
    assert scoped_repo._committed_success_batches_by_type == {}
    assert "team" not in scoped_repo._manifest_index

    # Out-of-scope team lookup must still succeed via storage fallback instead of returning None!
    assert scoped_repo.latest_success(team_key)["batch_id"] is not None
    assert scoped_repo.latest_entity_terminal("team", 8456)["batch_id"] is not None
    assert scoped_repo.latest_entity_attempt("team", 8456)["batch_id"] is not None
    assert scoped_repo.latest_entity_raw_target("team", 8456)["raw_uri"] == "s3://fotmob-raw/t8456.json.gz"

    # Full preload + _seed_scope_keys lazily caches per-type manifest batches on 1st scope,
    # and does ZERO additional manifest scans on subsequent scopes of the same type!
    full_repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    full_repo.preload_manifest_index()
    manifest_tbl = full_repo._pyiceberg_table_or_none(MANIFEST_TABLE)
    orig_scan = manifest_tbl.scan
    manifest_scans = []

    def spy_scan(*args, **kwargs):
        manifest_scans.append((args, kwargs))
        return orig_scan(*args, **kwargs)

    monkeypatch.setattr(manifest_tbl, "scan", spy_scan)
    inv_cols = ("target_type", "competition_id", "source_season_key", "json_path", "disposition")
    full_repo._seed_scope_keys("fotmob_field_inventory", inv_cols, ("transfers", "47", None, "x", "y"))
    full_repo._seed_scope_keys(
        "fotmob_field_inventory", inv_cols, ("league_season", "47", "2026/2027", "x", "y")
    )
    assert len(manifest_scans) == 2
    full_repo._seed_scope_keys("fotmob_field_inventory", inv_cols, ("transfers", "55", None, "x", "y"))
    full_repo._seed_scope_keys(
        "fotmob_field_inventory", inv_cols, ("league_season", "55", "2026/2027", "x", "y")
    )
    assert len(manifest_scans) == 2
    seen = full_repo._seen_keys["fotmob_field_inventory"]
    assert ("transfers", "47", None, "$.transfers[].name", "mapped") in seen
    assert ("transfers", "47", None, "$.orphan.path", "mapped") not in seen
    assert ("league_season", "47", "2026/2027", "$.allAvailableSeasons[]", "mapped") in seen

    # Non-preloaded repository also resolves transfers -> transfers_page & league_season -> competition_seasons!
    cold_repo = FotMobRepository(writer=fotmob_writer, batch_size=50)
    cold_repo._seed_scope_keys("fotmob_field_inventory", inv_cols, ("transfers", "47", None, "x", "y"))
    cold_repo._seed_scope_keys(
        "fotmob_field_inventory", inv_cols, ("league_season", "47", "2026/2027", "x", "y")
    )
    cold_seen = cold_repo._seen_keys["fotmob_field_inventory"]
    assert ("transfers", "47", None, "$.transfers[].name", "mapped") in cold_seen
    assert ("transfers", "47", None, "$.orphan.path", "mapped") not in cold_seen
    assert ("league_season", "47", "2026/2027", "$.allAvailableSeasons[]", "mapped") in cold_seen


def test_stream_pyiceberg_tasks_streams_wide_small_row_files_and_caps_small_buf_bytes(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
    monkeypatch,
):
    import hashlib
    import pyarrow.parquet as pq
    from pyiceberg.io.pyarrow import ArrowScan
    from scrapers.fotmob.repository import stream_pyiceberg_tasks

    ts = datetime(2026, 12, 25, 18, 0, 0)

    def _wide_text(seed: int) -> str:
        # Repeat unique SHA256 hex blocks so Parquet Snappy cannot collapse file size.
        return "".join(hashlib.sha256(f"{seed}-{k}".encode()).hexdigest() for k in range(16))

    # 2 wide low-row commits (>= 16 KiB each, << 50_000 rows) + 4 smaller commits.
    for batch_idx, (comp_id, n_rows) in enumerate(
        [(10, 60), (11, 60), (12, 2), (13, 2), (14, 2), (15, 2)]
    ):
        fotmob_writer.write_dataframe(
            pd.DataFrame(
                [
                    {
                        "competition_id": comp_id,
                        "source_season_key": "2026/2027",
                        "match_id": batch_idx * 1000 + row_idx,
                        "payload_json": _wide_text(batch_idx * 1000 + row_idx),
                        "_target_batch_id": f"b-{batch_idx}",
                        "_observed_at": ts,
                        "_ingested_at": ts,
                    }
                    for row_idx in range(n_rows)
                ]
            ),
            "bronze",
            "fotmob_match_payloads",
            partition_spec=[("competition_id", "identity"), ("source_season_key", "identity")],
            add_metadata=False,
        )

    tbl = pywriter.load_table("bronze", "fotmob_match_payloads")
    tasks = sorted(
        tbl.scan(selected_fields=("match_id", "payload_json")).plan_files(),
        key=lambda t: int(getattr(t.file, "file_size_in_bytes", 0)),
        reverse=True,
    )
    sizes = [int(t.file.file_size_in_bytes) for t in tasks]
    wide_threshold = (sizes[1] + sizes[2]) // 2
    assert sizes[0] >= wide_threshold and sizes[1] >= wide_threshold
    assert sizes[2] < wide_threshold
    small_buf_cap = sizes[2] + sizes[3] - 1

    arrow_calls: list[list[int]] = []
    iter_batch_sizes: list[int] = []
    orig_to_record_batches = ArrowScan.to_record_batches
    orig_iter_batches = pq.ParquetFile.iter_batches

    def spy_to_record_batches(self, scan_tasks, *args, **kwargs):
        arrow_calls.append([int(t.file.file_size_in_bytes) for t in scan_tasks])
        return orig_to_record_batches(self, scan_tasks, *args, **kwargs)

    def spy_iter_batches(self, *args, **kwargs):
        iter_batch_sizes.append(int(kwargs.get("batch_size", 0)))
        return orig_iter_batches(self, *args, **kwargs)

    monkeypatch.setattr(ArrowScan, "to_record_batches", spy_to_record_batches)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", spy_iter_batches)

    seen_ids: set[int] = set()
    for batch in stream_pyiceberg_tasks(
        tbl,
        tasks,
        ("match_id", "payload_json"),
        parquet_row_threshold=50_000,
        parquet_byte_threshold=wide_threshold,
        small_buf_max_bytes=small_buf_cap,
        target_batch_bytes=4096,
    ):
        seen_ids.update(int(r["match_id"]) for r in batch.to_pylist())

    assert len(seen_ids) == 128
    # Both wide files (< 50_000 rows) must stream via pq.ParquetFile.iter_batches with bounded batch_size.
    assert len(iter_batch_sizes) == 2
    assert all(0 < bs < 32_768 for bs in iter_batch_sizes)
    # Small files flushed through ArrowScan must stay disjoint from wide files and respect byte cap.
    assert len(arrow_calls) >= 2
    for chunk_sizes in arrow_calls:
        assert all(sz < wide_threshold for sz in chunk_sizes)
        if len(chunk_sizes) > 1:
            assert sum(chunk_sizes) <= small_buf_cap


def test_stored_batch_rows_two_phase_probe_skips_wide_columns_on_non_matching_files(
    pywriter: PyIcebergBronzeWriter,
    fotmob_writer: FotMobIcebergWriter,
    monkeypatch,
):
    import scrapers.fotmob.repository as repo_mod

    ts = datetime(2026, 12, 25, 18, 30, 0)
    # Give every file min/max _target_batch_id bounds spanning [b-000..b-999] so
    # Iceberg file-level stats cannot prune "b-555" or "b-500" at plan_files() time.
    file_batches = [
        (47, [("b-000", 9000), ("b-999", 9001)]),
        (55, [("b-001", 9010), ("b-500", 9011), ("b-998", 9012)]),
        (87, [("b-002", 9020), ("b-997", 9021)]),
    ]
    for comp_id, entries in file_batches:
        fotmob_writer.write_dataframe(
            pd.DataFrame(
                [
                    {
                        "competition_id": comp_id,
                        "source_season_key": "2026/2027",
                        "match_id": match_id,
                        "payload_json": f'{{"matchId": {match_id}, "blob": "' + ("x" * 256) + '"}',
                        "_target_batch_id": batch_id,
                        "_observed_at": ts,
                        "_ingested_at": ts,
                    }
                    for batch_id, match_id in entries
                ]
            ),
            "bronze",
            "fotmob_match_payloads",
            partition_spec=[("competition_id", "identity"), ("source_season_key", "identity")],
            add_metadata=False,
        )

    stream_calls: list[tuple[int, tuple[str, ...]]] = []
    orig_stream = repo_mod.stream_pyiceberg_tasks

    def spy_stream(target, tasks, present, *args, **kwargs):
        stream_calls.append((len(tasks), tuple(present)))
        return orig_stream(target, tasks, present, *args, **kwargs)

    monkeypatch.setattr(repo_mod, "stream_pyiceberg_tasks", spy_stream)
    repo = FotMobRepository(writer=fotmob_writer, batch_size=50)

    # Case A: fresh pending batch has 0 stored matches despite 3 planned files -> ZERO wide reads!
    stored_miss, _ = repo._stored_batch_rows(
        "fotmob_match_payloads",
        ["b-555"],
        ("match_id", "payload_json"),
    )
    assert stored_miss == {"b-555": []}
    assert stream_calls
    assert all(present == ("_target_batch_id",) for _, present in stream_calls)

    # Case B: batch exists in 1 of 3 planned files -> wide scan touches ONLY that 1 matching file!
    monkeypatch.setattr(repo_mod, "_STORED_BATCH_PROBE_BYTE_THRESHOLD", 1)
    stream_calls.clear()
    stored_hit, _ = repo._stored_batch_rows(
        "fotmob_match_payloads",
        ["b-500"],
        ("match_id", "payload_json"),
    )
    assert len(stored_hit["b-500"]) == 1
    assert stored_hit["b-500"][0]["match_id"] == 9011
    wide_calls = [(n_tasks, pres) for n_tasks, pres in stream_calls if "payload_json" in pres]
    assert wide_calls == [(1, ("_target_batch_id", "match_id", "payload_json"))]
