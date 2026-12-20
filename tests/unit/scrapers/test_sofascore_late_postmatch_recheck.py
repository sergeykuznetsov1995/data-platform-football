"""Unit tests for SofaScore delayed post-match Opta recheck (#2768)."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pyarrow as pa
import pytest

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.sofascore.capture_engine import (
    HttpPayload,
    RetryPolicy,
    SofaScoreCaptureEngine,
)
from scrapers.sofascore.iceberg_reads import read_late_postmatch_candidates
from scrapers.sofascore.late_postmatch_recheck import (
    LateRecheckManifestRow,
    LateRecheckScheduleRow,
    parse_iso_timestamp,
    select_late_postmatch_candidates,
)
from scrapers.sofascore.manifest import (
    InMemoryManifestStore,
    ManifestKey,
    ManifestStatus,
)
from scrapers.sofascore.pipeline import (
    CaptureRuntime,
    build_event_spec,
    finalize_materialized_results,
    promote_repaired_results,
)
from scrapers.sofascore.raw_store import RawPayloadStore


KICKOFF = datetime(2026, 12, 14, 13, 0, tzinfo=timezone.utc).timestamp()
HOUR = 3600.0
DAY = 86400.0


class _StaticTransport:
    def __init__(self, responses: dict[str, HttpPayload]):
        self.responses = responses
        self.calls: list[str] = []

    def request(self, url: str, *, provider_budget=None) -> HttpPayload:
        self.calls.append(url)
        return self.responses[url]


def _local_pyiceberg_writer(tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog

    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    catalog_db = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "test_late_recheck",
            **{
                "uri": f"sqlite:///{catalog_db}",
                "warehouse": f"file://{warehouse}",
            },
        )

    writer = PyIcebergBronzeWriter(catalog_factory=factory)
    cat = factory()
    cat.create_namespace_if_not_exists("bronze")
    cat.create_namespace_if_not_exists("ops")
    return writer, factory


@pytest.mark.unit
def test_select_early_404_waits_for_maturity_and_stops_after_recheck():
    # Exact reproduction of match 16717149 (SS-709 / 98718): captured at +3.5h.
    sched = [
        LateRecheckScheduleRow("SS-709", "2627", 709, 98718, "16717149", KICKOFF),
        LateRecheckScheduleRow("SS-709", "2627", 709, 98718, "16717100", KICKOFF - 7 * DAY),
    ]
    manifest = [
        LateRecheckManifestRow(709, 98718, "16717100", "statistics", "success", 200, KICKOFF - 5 * DAY),
        LateRecheckManifestRow(709, 98718, "16717100", "shotmap", "success", 200, KICKOFF - 5 * DAY),
        LateRecheckManifestRow(709, 98718, "16717149", "statistics", "not_supported", 404, KICKOFF + 3.5 * HOUR),
        LateRecheckManifestRow(709, 98718, "16717149", "shotmap", "not_supported", 404, KICKOFF + 3.5 * HOUR),
    ]

    # Before 48h maturity: not eligible yet.
    assert select_late_postmatch_candidates(
        sched, manifest, now_ts=KICKOFF + 47.9 * HOUR
    ) == []

    # Past 48h maturity: match 16717149 is selected once.
    candidates = select_late_postmatch_candidates(
        sched, manifest, now_ts=KICKOFF + 49 * HOUR
    )
    assert len(candidates) == 1
    assert candidates[0].league == "SS-709"
    assert candidates[0].source_season_id == 98718
    assert candidates[0].match_ids == ("16717149",)
    assert candidates[0].has_endpoint_success is True
    assert candidates[0].trigger_endpoints == {"shotmap": 1, "statistics": 1}

    # After recheck confirms 404 at +50h: updated_at >= start + 48h -> zero retries.
    confirmed_404 = [
        *manifest,
        LateRecheckManifestRow(709, 98718, "16717149", "statistics", "not_supported", 404, KICKOFF + 50 * HOUR),
        LateRecheckManifestRow(709, 98718, "16717149", "shotmap", "not_supported", 404, KICKOFF + 50 * HOUR),
    ]
    assert select_late_postmatch_candidates(
        sched, confirmed_404, now_ts=KICKOFF + 60 * HOUR
    ) == []

    # After recheck upgrades to 200 at +50h: also zero retries.
    upgraded_200 = [
        *manifest,
        LateRecheckManifestRow(709, 98718, "16717149", "statistics", "success", 200, KICKOFF + 50 * HOUR),
        LateRecheckManifestRow(709, 98718, "16717149", "shotmap", "success", 200, KICKOFF + 50 * HOUR),
    ]
    assert select_late_postmatch_candidates(
        sched, upgraded_200, now_ts=KICKOFF + 60 * HOUR
    ) == []


@pytest.mark.unit
def test_select_per_endpoint_low_availability_skips_non_opta_endpoints():
    # Scope 900/9001: 20 mature matches all 404 for shotmap, all 200 for statistics.
    sched = []
    manifest = []
    for idx in range(20):
        mid = str(1000 + idx)
        st = KICKOFF - (20 + idx) * DAY
        sched.append(LateRecheckScheduleRow("SS-900", "2627", 900, 9001, mid, st))
        manifest.append(LateRecheckManifestRow(900, 9001, mid, "statistics", "success", 200, st + 60 * HOUR))
        manifest.append(LateRecheckManifestRow(900, 9001, mid, "shotmap", "not_supported", 404, st + 60 * HOUR))

    # Recent match 2001: statistics=200 early, shotmap=404 early -> shotmap is low_availability -> skipped!
    sched.append(LateRecheckScheduleRow("SS-900", "2627", 900, 9001, "2001", KICKOFF))
    manifest.append(LateRecheckManifestRow(900, 9001, "2001", "statistics", "success", 200, KICKOFF + 4 * HOUR))
    manifest.append(LateRecheckManifestRow(900, 9001, "2001", "shotmap", "not_supported", 404, KICKOFF + 4 * HOUR))

    # Recent match 2002: statistics=404 early -> statistics is NOT low_availability -> selected!
    sched.append(LateRecheckScheduleRow("SS-900", "2627", 900, 9001, "2002", KICKOFF + HOUR))
    manifest.append(LateRecheckManifestRow(900, 9001, "2002", "statistics", "not_supported", 404, KICKOFF + 5 * HOUR))
    manifest.append(LateRecheckManifestRow(900, 9001, "2002", "shotmap", "not_supported", 404, KICKOFF + 5 * HOUR))

    candidates = select_late_postmatch_candidates(
        sched, manifest, now_ts=KICKOFF + 72 * HOUR, lookback_days=14
    )
    assert len(candidates) == 1
    assert candidates[0].match_ids == ("2002",)
    assert candidates[0].trigger_endpoints == {"statistics": 1}


@pytest.mark.unit
def test_select_orders_proven_opta_scopes_first_and_respects_lookback():
    sched = [
        # Unproven new scope (no success yet, < 20 mature) - newer match
        LateRecheckScheduleRow("SS-501", "2627", 501, 5010, "5001", KICKOFF),
        # Proven Opta scope - slightly older match
        LateRecheckScheduleRow("SS-709", "2627", 709, 98718, "7000", KICKOFF - 10 * DAY),
        LateRecheckScheduleRow("SS-709", "2627", 709, 98718, "7001", KICKOFF - 2 * DAY),
        # Old backlog match outside 14d lookback
        LateRecheckScheduleRow("SS-709", "2627", 709, 98718, "7002", KICKOFF - 30 * DAY),
    ]
    manifest = [
        LateRecheckManifestRow(501, 5010, "5001", "statistics", "not_supported", 404, KICKOFF + 4 * HOUR),
        LateRecheckManifestRow(709, 98718, "7000", "statistics", "success", 200, KICKOFF - 7 * DAY),
        LateRecheckManifestRow(709, 98718, "7001", "statistics", "not_supported", 404, KICKOFF - 2 * DAY + 4 * HOUR),
        LateRecheckManifestRow(709, 98718, "7002", "statistics", "not_supported", 404, KICKOFF - 30 * DAY + 4 * HOUR),
    ]

    routine = select_late_postmatch_candidates(
        sched, manifest, now_ts=KICKOFF + 72 * HOUR, lookback_days=14
    )
    assert [c.league for c in routine] == ["SS-709", "SS-501"]
    assert routine[0].match_ids == ("7001",)

    backlog = select_late_postmatch_candidates(
        sched, manifest, now_ts=KICKOFF + 72 * HOUR, lookback_days=None
    )
    assert backlog[0].match_ids == ("7001", "7002")


@pytest.mark.unit
@pytest.mark.parametrize("partitioned", [True, False])
def test_read_late_postmatch_candidates_pyiceberg_streaming(tmp_path, partitioned):
    writer, factory = _local_pyiceberg_writer(tmp_path)
    cat = factory()

    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType, TimestampType

    sched_schema = Schema(
        NestedField(1, "league", StringType(), required=False),
        NestedField(2, "season", StringType(), required=False),
        NestedField(3, "season_id", LongType(), required=False),
        NestedField(4, "game_id", StringType(), required=False),
        NestedField(5, "status_type", StringType(), required=False),
        NestedField(6, "start_timestamp", DoubleType(), required=False),
        NestedField(7, "_ingested_at", TimestampType(), required=False),
    )

    spec = (
        PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="league"),
            PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="season"),
        )
        if partitioned
        else PartitionSpec()
    )
    cat.create_table("bronze.sofascore_schedule", schema=sched_schema, partition_spec=spec)

    t_ing = datetime(2026, 12, 14, 17, 0)
    writer.commit_batch(
        [
            {
                "league": "SS-709", "season": "2627", "season_id": 98718,
                "game_id": "16717149", "status_type": "finished",
                "start_timestamp": KICKOFF, "_ingested_at": t_ing,
            },
            # Rejected season_mismatch match must be excluded.
            {
                "league": "SS-709", "season": "2627", "season_id": 98718,
                "game_id": "16717150", "status_type": "finished",
                "start_timestamp": KICKOFF, "_ingested_at": t_ing,
            },
            # Unfinished match must be excluded.
            {
                "league": "SS-709", "season": "2627", "season_id": 98718,
                "game_id": "16717151", "status_type": "notstarted",
                "start_timestamp": KICKOFF, "_ingested_at": t_ing,
            },
        ],
        WriteSpec(database="bronze", table="sofascore_schedule", mode="append", natural_key=(), scope_filter={}, source="sofascore"),
    )

    rej_schema = pa.schema([
        pa.field("league", pa.string()),
        pa.field("season", pa.string()),
        pa.field("reason_code", pa.string()),
        pa.field("natural_key", pa.string()),
    ])
    cat.create_table("bronze.sofascore_rejected_rows", schema=rej_schema)
    writer.commit_batch(
        [{"league": "SS-709", "season": "2627", "reason_code": "season_mismatch", "natural_key": "98718|16717150"}],
        WriteSpec(database="bronze", table="sofascore_rejected_rows", mode="append", natural_key=(), scope_filter={}, source="sofascore"),
    )

    man_schema = pa.schema([
        pa.field("source_tournament_id", pa.string()),
        pa.field("source_season_id", pa.string()),
        pa.field("target_type", pa.string()),
        pa.field("target_id", pa.string()),
        pa.field("endpoint", pa.string()),
        pa.field("freshness_key", pa.string()),
        pa.field("status", pa.string()),
        pa.field("http_status", pa.int64()),
        pa.field("updated_at", pa.string()),
    ])
    cat.create_table("ops.sofascore_capture_manifest", schema=man_schema)
    early_iso = datetime.fromtimestamp(KICKOFF + 3.5 * HOUR, tz=timezone.utc).isoformat()
    writer.commit_batch(
        [
            {
                "source_tournament_id": "709", "source_season_id": "98718",
                "target_type": "event", "target_id": "16717149",
                "endpoint": "statistics", "freshness_key": "final",
                "status": "not_supported", "http_status": 404, "updated_at": early_iso,
            },
            {
                "source_tournament_id": "709", "source_season_id": "98718",
                "target_type": "event", "target_id": "16717150",
                "endpoint": "statistics", "freshness_key": "final",
                "status": "not_supported", "http_status": 404, "updated_at": early_iso,
            },
        ],
        WriteSpec(database="ops", table="sofascore_capture_manifest", mode="append", natural_key=(), scope_filter={}, source="sofascore"),
    )

    found = read_late_postmatch_candidates(
        maturity_hours=48,
        lookback_days=14,
        leagues=["SS-709"],
        seasons=["2627"],
        pywriter=writer,
        now_ts=KICKOFF + 50 * HOUR,
    )
    assert len(found) == 1
    assert found[0].match_ids == ("16717149",)

    # Append mature confirmed-404 manifest row -> candidate disappears.
    mature_iso = datetime.fromtimestamp(KICKOFF + 50 * HOUR, tz=timezone.utc).isoformat()
    writer.commit_batch(
        [
            {
                "source_tournament_id": "709", "source_season_id": "98718",
                "target_type": "event", "target_id": "16717149",
                "endpoint": "statistics", "freshness_key": "final",
                "status": "not_supported", "http_status": 404, "updated_at": mature_iso,
            },
        ],
        WriteSpec(database="ops", table="sofascore_capture_manifest", mode="append", natural_key=(), scope_filter={}, source="sofascore"),
    )
    assert read_late_postmatch_candidates(
        maturity_hours=48,
        lookback_days=14,
        leagues=["SS-709"],
        seasons=["2627"],
        pywriter=writer,
        now_ts=KICKOFF + 55 * HOUR,
    ) == []


@pytest.mark.unit
def test_read_late_postmatch_excludes_all_rejected_and_mature_repair_schema_error(tmp_path):
    writer, factory = _local_pyiceberg_writer(tmp_path)
    cat = factory()

    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType, TimestampType

    # League-only partitioning must fall back safely (Defect #3 regression).
    sched_schema = Schema(
        NestedField(1, "league", StringType(), required=False),
        NestedField(2, "season", StringType(), required=False),
        NestedField(3, "season_id", LongType(), required=False),
        NestedField(4, "game_id", StringType(), required=False),
        NestedField(5, "status_type", StringType(), required=False),
        NestedField(6, "start_timestamp", DoubleType(), required=False),
        NestedField(7, "_ingested_at", TimestampType(), required=False),
    )
    league_only_spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="league"),
    )
    cat.create_table("bronze.sofascore_schedule", schema=sched_schema, partition_spec=league_only_spec)

    t_ing = datetime(2026, 12, 14, 17, 0)
    writer.commit_batch(
        [
            {"league": "SS-709", "season": "2627", "season_id": 98718, "game_id": "101", "status_type": "finished", "start_timestamp": KICKOFF, "_ingested_at": t_ing},
            {"league": "SS-709", "season": "2627", "season_id": 98718, "game_id": "102", "status_type": "finished", "start_timestamp": KICKOFF, "_ingested_at": t_ing},
            {"league": "SS-709", "season": "2627", "season_id": 98718, "game_id": "103", "status_type": "finished", "start_timestamp": KICKOFF, "_ingested_at": t_ing},
            # Match 104 shares (league, season) with a stale season_mismatch in wrong sid 98719.
            {"league": "SS-709", "season": "2627", "season_id": 98718, "game_id": "104", "status_type": "finished", "start_timestamp": KICKOFF, "_ingested_at": t_ing},
        ],
        WriteSpec(database="bronze", table="sofascore_schedule", mode="append", natural_key=(), scope_filter={}, source="sofascore"),
    )

    rej_schema = pa.schema([
        pa.field("league", pa.string()),
        pa.field("season", pa.string()),
        pa.field("phase", pa.string()),
        pa.field("reason_code", pa.string()),
        pa.field("natural_key", pa.string()),
        pa.field("row_json", pa.string()),
    ])
    cat.create_table("bronze.sofascore_rejected_rows", schema=rej_schema)
    writer.commit_batch(
        [
            # Match 101 hit a non-season_mismatch DQ rejection (#1352) -> must be excluded.
            {"league": "SS-709", "season": "2627", "phase": "matches", "reason_code": "lineup_invalid", "natural_key": "SS-709|2627|101|999", "row_json": '{"match_id":"101"}'},
            # Match 103 only had a non-blocking duplicate_natural_key -> MUST NOT be excluded.
            {"league": "SS-709", "season": "2627", "phase": "matches", "reason_code": "duplicate_natural_key", "natural_key": "SS-709|2627|103|555", "row_json": '{"match_id":"103"}'},
            # Players-phase rejection whose player_id happens to collide with 103 -> MUST NOT exclude match 103.
            {"league": "SS-709", "season": "2627", "phase": "players", "reason_code": "player_mismatch", "natural_key": "SS-709|2627|103", "row_json": '{"player_id":"103"}'},
            # season_mismatch for wrong season_id 98719 -> MUST NOT exclude match 104 in true season_id 98718.
            {"league": "SS-709", "season": "2627", "phase": "matches", "reason_code": "season_mismatch", "natural_key": "98719|104", "row_json": '{"match_id":"104"}'},
        ],
        WriteSpec(database="bronze", table="sofascore_rejected_rows", mode="append", natural_key=(), scope_filter={}, source="sofascore"),
    )

    man_schema = pa.schema([
        pa.field("source_tournament_id", pa.string()),
        pa.field("source_season_id", pa.string()),
        pa.field("target_type", pa.string()),
        pa.field("target_id", pa.string()),
        pa.field("endpoint", pa.string()),
        pa.field("freshness_key", pa.string()),
        pa.field("status", pa.string()),
        pa.field("http_status", pa.int64()),
        pa.field("updated_at", pa.string()),
    ])
    cat.create_table("ops.sofascore_capture_manifest", schema=man_schema)
    early_iso = datetime.fromtimestamp(KICKOFF + 4 * HOUR, tz=timezone.utc).isoformat()
    mature_iso = datetime.fromtimestamp(KICKOFF + 50 * HOUR, tz=timezone.utc).isoformat()
    writer.commit_batch(
        [
            {"source_tournament_id": "709", "source_season_id": "98718", "target_type": "event", "target_id": "101", "endpoint": "statistics", "freshness_key": "final", "status": "not_supported", "http_status": 404, "updated_at": early_iso},
            {"source_tournament_id": "709", "source_season_id": "98718", "target_type": "event", "target_id": "102", "endpoint": "statistics", "freshness_key": "final", "status": "not_supported", "http_status": 404, "updated_at": early_iso},
            # Match 102 hit schema_error on LINEUPS during a mature repair-* attempt -> must be excluded.
            {"source_tournament_id": "709", "source_season_id": "98718", "target_type": "event", "target_id": "102", "endpoint": "lineups", "freshness_key": "repair-run1", "status": "schema_error", "http_status": 200, "updated_at": mature_iso},
            {"source_tournament_id": "709", "source_season_id": "98718", "target_type": "event", "target_id": "103", "endpoint": "statistics", "freshness_key": "final", "status": "not_supported", "http_status": 404, "updated_at": early_iso},
            {"source_tournament_id": "709", "source_season_id": "98718", "target_type": "event", "target_id": "104", "endpoint": "statistics", "freshness_key": "final", "status": "not_supported", "http_status": 404, "updated_at": early_iso},
        ],
        WriteSpec(database="ops", table="sofascore_capture_manifest", mode="append", natural_key=(), scope_filter={}, source="sofascore"),
    )

    found = read_late_postmatch_candidates(
        maturity_hours=48,
        lookback_days=14,
        pywriter=writer,
        now_ts=KICKOFF + 55 * HOUR,
    )
    assert len(found) == 1
    assert found[0].match_ids == ("103", "104")


@pytest.mark.unit
def test_build_event_spec_allow_not_supported_404_and_repair_promotion(tmp_path):
    raw_store = RawPayloadStore.from_uri((tmp_path / "raw").as_uri())
    manifest_store = InMemoryManifestStore()

    # Default repair spec keeps 404 retryable (backwards-compatible).
    default_repair = build_event_spec(
        source_tournament_id=709,
        source_season_id=98718,
        target_id="16717149",
        endpoint="statistics",
        freshness_key="repair-run1",
        paid_proxy=False,
    )
    assert default_repair.not_supported_http_statuses == ()

    # Explicit late-recheck spec allows 404 -> terminal NOT_SUPPORTED.
    recheck_stat = build_event_spec(
        source_tournament_id=709,
        source_season_id=98718,
        target_id="16717149",
        endpoint="statistics",
        freshness_key="repair-run1",
        paid_proxy=False,
        allow_not_supported_404=True,
    )
    recheck_shot = build_event_spec(
        source_tournament_id=709,
        source_season_id=98718,
        target_id="16717149",
        endpoint="shotmap",
        freshness_key="repair-run1",
        paid_proxy=False,
        allow_not_supported_404=True,
    )
    assert recheck_stat.not_supported_http_statuses == (404,)
    assert recheck_shot.not_supported_http_statuses == (404,)

    # Simulate statistics upgrading 404 -> 200 while shotmap stays 404.
    stats_body = json.dumps({
        "statistics": [
            {
                "period": "ALL",
                "groups": [
                    {
                        "groupName": "Match overview",
                        "statisticsItems": [
                            {"name": "Expected goals", "key": "expectedGoals", "home": "3.69", "away": "0.36"}
                        ],
                    }
                ],
            }
        ]
    }).encode()
    transport = _StaticTransport({
        recheck_stat.url: HttpPayload(status_code=200, body=stats_body, provider_bytes=0),
        recheck_shot.url: HttpPayload(status_code=404, body=b'{"error":{"code":404}}', provider_bytes=0),
    })
    engine = SofaScoreCaptureEngine(
        raw_store=raw_store,
        manifest_store=manifest_store,
        transport=transport,
        run_id="run1",
        task_id="recheck",
        retry_policy=RetryPolicy(max_attempts=1),
    )
    runtime = CaptureRuntime(raw_store=raw_store, manifest_store=manifest_store, engine=engine)

    # First capture an early 404 at canonical 'final'.
    final_stat = build_event_spec(
        source_tournament_id=709, source_season_id=98718, target_id="16717149",
        endpoint="statistics", freshness_key="final", paid_proxy=False,
    )
    early_engine = SofaScoreCaptureEngine(
        raw_store=raw_store,
        manifest_store=manifest_store,
        transport=_StaticTransport({
            final_stat.url: HttpPayload(status_code=404, body=b'{"error":{"code":404}}', provider_bytes=0),
        }),
        run_id="early",
        task_id="refresh",
        retry_policy=RetryPolicy(max_attempts=1),
    )
    early_res = early_engine.capture(final_stat)
    assert early_res.manifest.status == ManifestStatus.NOT_SUPPORTED

    # Now run the post-maturity repair recheck and promote both results.
    res_stat = engine.capture(recheck_stat)
    res_shot = engine.capture(recheck_shot)
    assert res_shot.manifest.status == ManifestStatus.NOT_SUPPORTED
    assert res_shot.manifest.http_status == 404

    finalize_materialized_results(runtime, [res_stat, res_shot])
    promoted = promote_repaired_results(runtime, [res_stat, res_shot])
    assert len(promoted) == 2

    final_stat_rec = manifest_store.get(
        ManifestKey("709", "98718", "event", "16717149", "statistics", "final")
    )
    final_shot_rec = manifest_store.get(
        ManifestKey("709", "98718", "event", "16717149", "shotmap", "final")
    )
    assert final_stat_rec is not None and final_stat_rec.status == ManifestStatus.SUCCESS
    assert final_shot_rec is not None and final_shot_rec.status == ManifestStatus.NOT_SUPPORTED
    assert final_shot_rec.http_status == 404
    assert parse_iso_timestamp(final_shot_rec.updated_at) is not None
