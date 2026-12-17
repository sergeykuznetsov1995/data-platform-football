"""Offline unit tests for FotMob historical heatmap coverage reconciliation (#2368)."""

from __future__ import annotations

import pytest

from scrapers.fotmob.heatmap_coverage import (
    COVERAGE_SCHEMA_VERSION,
    CoverageOutcome,
    MatchCoverageInput,
    build_backfill_queues,
    build_coverage_report,
    classify_match_coverage,
)
from scripts.fotmob_heatmap_coverage import (
    REQUIRED_TRINO_USER,
    build_strided_chunks,
    validate_trino_user,
)


def _item(match_id: int, **overrides) -> MatchCoverageInput:
    base = {
        "competition_id": 47,
        "competition_name": "Premier League",
        "source_season_key": "2025/2026",
        "match_id": match_id,
        "utc_time": "2026-02-15T15:00:00Z",
        "has_parent_payload": True,
        "parent_manifest_status": "success",
        "has_heatmap_url": True,
    }
    base.update(overrides)
    return MatchCoverageInput(**base)


def test_classify_verified_success_and_identity_flag():
    full = _item(
        1,
        asset_outcome="success",
        asset_circle_count=1200,
        asset_content_hash="a" * 64,
        asset_raw_uri="s3://football/raw/fotmob/blobs/a.json.gz",
        points_count=1200,
        identity_rows_count=28,
    )
    decision = classify_match_coverage(full)
    assert decision.outcome == CoverageOutcome.SUCCESS
    assert decision.identity_complete is True

    missing_ident = _item(
        2,
        asset_outcome="success",
        asset_circle_count=1200,
        asset_content_hash="a" * 64,
        asset_raw_uri="s3://football/raw/fotmob/blobs/a.json.gz",
        points_count=1200,
        identity_rows_count=0,
    )
    decision2 = classify_match_coverage(missing_ident)
    assert decision2.outcome == CoverageOutcome.SUCCESS
    assert decision2.identity_complete is False


def test_classify_asset_invariant_failures_become_unknown():
    # Points mismatch must never be counted as success.
    bad_points = _item(
        10,
        asset_outcome="success",
        asset_circle_count=100,
        asset_content_hash="a" * 64,
        asset_raw_uri="s3://blob",
        points_count=99,
    )
    assert classify_match_coverage(bad_points).outcome == CoverageOutcome.UNKNOWN

    # Missing raw hash/uri must never be counted as success.
    missing_hash = _item(
        11,
        asset_outcome="success",
        asset_circle_count=100,
        asset_content_hash="",
        asset_raw_uri="s3://blob",
        points_count=100,
    )
    assert classify_match_coverage(missing_hash).outcome == CoverageOutcome.UNKNOWN


def test_classify_not_applicable_and_source_unavailable_proof():
    not_app = _item(
        20,
        asset_outcome="not_applicable",
        asset_player_count=1,
        asset_circle_count=0,
        asset_content_hash="b" * 64,
        asset_raw_uri="s3://blob",
        points_count=0,
        identity_rows_count=1,
    )
    d = classify_match_coverage(not_app)
    assert d.outcome == CoverageOutcome.NOT_APPLICABLE
    assert d.identity_complete is True

    # Legitimately empty heatmap ({"players": {}}) with player_count=0 has 0 identity rows
    # and must NOT be endlessly queued for identity repair.
    empty_players = _item(
        200,
        asset_outcome="not_applicable",
        asset_player_count=0,
        asset_circle_count=0,
        asset_content_hash="b" * 64,
        asset_raw_uri="s3://blob",
        points_count=0,
        identity_rows_count=0,
    )
    d_empty = classify_match_coverage(empty_players)
    assert d_empty.outcome == CoverageOutcome.NOT_APPLICABLE
    assert d_empty.identity_complete is True
    assert build_backfill_queues([empty_players]) == {
        "pending_backfill": [],
        "identity_repair": [],
    }

    # Partial identity coverage (identity_rows_count < asset_player_count) is detected.
    partial_ident = _item(
        201,
        asset_outcome="success",
        asset_player_count=28,
        asset_circle_count=1200,
        asset_content_hash="b" * 64,
        asset_raw_uri="s3://blob",
        points_count=1200,
        identity_rows_count=10,
    )
    assert classify_match_coverage(partial_ident).identity_complete is False

    proven_404 = _item(
        21,
        heatmap_manifest_status="not_available",
        heatmap_manifest_error_code="resource_unavailable",
        heatmap_manifest_http_status=404,
    )
    assert classify_match_coverage(proven_404).outcome == CoverageOutcome.SOURCE_UNAVAILABLE

    proven_null = _item(
        22,
        heatmap_manifest_status="not_available",
        heatmap_manifest_error_code="resource_unavailable",
        heatmap_manifest_http_status=200,
        heatmap_manifest_content_hash="c" * 64,
        heatmap_manifest_raw_uri="s3://blob-null",
    )
    assert classify_match_coverage(proven_null).outcome == CoverageOutcome.SOURCE_UNAVAILABLE

    # Unproven not_available without 204/404 or raw null proof -> UNKNOWN!
    unproven = _item(
        23,
        heatmap_manifest_status="not_available",
        heatmap_manifest_error_code="resource_unavailable",
        heatmap_manifest_http_status=None,
    )
    assert classify_match_coverage(unproven).outcome == CoverageOutcome.UNKNOWN


def test_classify_url_missing_parent_unavailable_pending_and_parse_failed():
    assert (
        classify_match_coverage(_item(30, has_heatmap_url=False)).outcome
        == CoverageOutcome.URL_MISSING
    )
    assert (
        classify_match_coverage(
            _item(31, has_parent_payload=False, parent_manifest_status="not_available", has_heatmap_url=False)
        ).outcome
        == CoverageOutcome.PARENT_UNAVAILABLE
    )
    assert (
        classify_match_coverage(
            _item(32, has_parent_payload=False, parent_manifest_status="retryable_failure", has_heatmap_url=False)
        ).outcome
        == CoverageOutcome.UNKNOWN
    )
    assert (
        classify_match_coverage(_item(33, has_heatmap_url=True)).outcome
        == CoverageOutcome.PENDING_BACKFILL
    )
    assert (
        classify_match_coverage(
            _item(
                34,
                has_heatmap_url=True,
                heatmap_manifest_status="schema_drift",
                heatmap_manifest_error_code="parse_failed",
            )
        ).outcome
        == CoverageOutcome.UNKNOWN
    )


def test_build_coverage_report_independent_denominator_and_pre_march_2026():
    items = [
        _item(
            100,
            utc_time="2025-11-10T18:00:00Z",
            source_season_key="2025/2026",
            has_heatmap_url=True,
        ),  # pending_backfill before March 2026
        _item(
            101,
            utc_time="2026-02-14T15:00:00Z",
            source_season_key="2025/2026",
            asset_outcome="success",
            asset_circle_count=500,
            asset_content_hash="d" * 64,
            asset_raw_uri="s3://blob-101",
            points_count=500,
            identity_rows_count=0,
        ),  # success, missing identity
        _item(
            102,
            utc_time="2026-02-20T15:00:00Z",
            competition_id=87,
            competition_name="LaLiga",
            source_season_key="2025/2026",
            has_parent_payload=False,
            parent_manifest_status=None,
            has_heatmap_url=False,
        ),  # unknown -> must NOT be counted as collected
        _item(
            103,
            utc_time="2026-03-01T15:00:00Z",
            competition_id=87,
            competition_name="LaLiga",
            source_season_key="2025/2026",
            has_heatmap_url=False,
        ),  # url_missing
    ]

    report = build_coverage_report(
        items,
        generated_at="2026-12-12T12:00:00+00:00",
        git_sha="abc1234",
        trino_user="src_fotmob",
        query_ids=["q1", "q2"],
    )

    assert report["schema_version"] == COVERAGE_SCHEMA_VERSION
    assert report["summary"]["denominator_matches"] == 4
    assert report["summary"]["applicable_with_url"] == 2
    assert report["summary"]["collected_matches"] == 1
    assert report["summary"]["coverage_pct_of_with_url"] == 50.0
    assert report["summary"]["unexplained_unknown"] == 1
    assert report["summary"]["identity_complete_matches"] == 0
    assert report["summary"]["identity_missing_matches"] == 1
    assert report["backfill_queue_summary"] == {
        "pending_backfill_matches": 1,
        "identity_missing_matches": 1,
        "unexplained_unknown_matches": 1,
    }
    assert [row["year_month"] for row in report["by_year_month"]] == [
        "2025-11",
        "2026-02",
        "2026-03",
    ]
    assert [(row["competition_id"], row["source_season_key"]) for row in report["by_competition_season"]] == [
        (47, "2025/2026"),
        (87, "2025/2026"),
    ]

    queues = build_backfill_queues(items)
    assert [row["match_id"] for row in queues["pending_backfill"]] == [100]
    assert [row["match_id"] for row in queues["identity_repair"]] == [101]


def test_build_coverage_report_rejects_duplicate_match_ids():
    with pytest.raises(ValueError, match="duplicate match_id"):
        build_coverage_report(
            [_item(1), _item(1)],
            generated_at="2026-12-12T12:00:00+00:00",
            git_sha="abc1234",
            trino_user="src_fotmob",
        )


def test_validate_trino_user_enforces_src_fotmob():
    assert validate_trino_user("src_fotmob") == REQUIRED_TRINO_USER
    assert validate_trino_user(" src_fotmob ") == REQUIRED_TRINO_USER
    for bad in ("airflow", "admin", "", None):
        with pytest.raises(ValueError, match="src_fotmob"):
            validate_trino_user(bad)


def test_build_strided_chunks_distributes_low_id_competitions_evenly():
    comps = [(i, f"League {i}") for i in range(1, 11)]
    chunks = build_strided_chunks(comps, 4)
    # 10 items / chunk_size 4 -> 3 chunks, first 3 biggest leagues spread 1 per chunk
    assert len(chunks) == 3
    assert [c[0][0] for c in chunks] == [1, 2, 3]
    flattened = sorted(item[0] for chunk in chunks for item in chunk)
    assert flattened == list(range(1, 11))
    assert build_strided_chunks([], 4) == []
    with pytest.raises(ValueError, match="positive"):
        build_strided_chunks(comps, 0)
