"""Unit tests for the automated Zero-Trino FotMob heatmaps collector lane."""

from __future__ import annotations

import hashlib
import json
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from dags.scripts import run_fotmob_scraper as runner
from scrapers.fotmob import heatmap_service as heatmap_service_module
from scrapers.fotmob import repository as repository_module
from scrapers.fotmob import service as service_module
from scrapers.fotmob.heatmap_collector import (
    HEATMAP_COLLECTOR_ENTITIES,
    HEATMAP_COLLECTOR_MATCH_LIMIT,
    HEATMAP_COLLECTOR_MAX_DIRECT_MIB,
    HEATMAP_COLLECTOR_MAX_REQUESTS,
    HEATMAP_COLLECTOR_MODE,
    HEATMAP_COLLECTOR_PROFILE,
    HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE,
    heatmap_collector_matches_sha256,
    heatmap_collector_plan_signature,
    normalize_heatmap_collector_matches,
)
from scrapers.fotmob.heatmap_service import classify_terminal_heatmap_manifest
from scrapers.fotmob.heatmaps import (
    HEATMAP_IDENTITY_RESOLVER_VERSION,
    build_heatmap_reference,
)
from scrapers.fotmob.planner import RunMode, TransportBudget
from scrapers.fotmob.raw_store import FotMobRawStore
from scrapers.fotmob.repository import (
    PARSER_VERSION,
    SCOPE_OBSERVATIONS_TABLE,
    FotMobRepository,
    ManifestStatus,
    MemoryFotMobRepository,
    TargetCommit,
    deterministic_target_batch_id,
)
from scrapers.fotmob.service import FotMobIngestService
from scrapers.fotmob.transport import canonicalize_target
from tests.unit.scrapers.test_fotmob_heatmaps import CIRCLE, encode, payload
from tests.unit.scrapers.test_fotmob_late_match import GOOD, T
from tests.unit.scrapers.test_fotmob_transport import FakeResponse, _transport


SOURCE_URL = "https://pub.fotmob.com/prod/db/api/heatmap/match/{mid}"


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch):
    monkeypatch.setattr(service_module, "utc_now", lambda: T)
    monkeypatch.setattr(heatmap_service_module, "utc_now", lambda: T)
    monkeypatch.setattr(repository_module, "utc_now", lambda: T)


def _parent_payload(match_id: int, *, heatmap_url: str | None, players: dict | None = None):
    content = dict(GOOD["content"])
    if heatmap_url is None:
        content.pop("heatmapUrl", None)
    else:
        content["heatmapUrl"] = heatmap_url
    if players is not None:
        content["playerStats"] = players
    return {
        **GOOD,
        "general": {**GOOD["general"], "matchId": str(match_id)},
        "content": content,
    }


def _service(tmp_path, responses, *, store=None, repository=None, max_requests=100, deadline_at=None):
    if store is None:
        store = FotMobRawStore.from_uri(tmp_path.as_uri())
    if repository is None:
        repository = MemoryFotMobRepository()
    transport, session = _transport(responses, raw_store=store, max_attempts=1)
    budget = TransportBudget(
        max_requests=max_requests,
        max_direct_bytes=50 * 1024 * 1024,
        max_proxy_bytes=0,
    )
    service = FotMobIngestService(
        transport=transport,
        repository=repository,
        budget=budget,
        mode=RunMode.DAILY,
        run_id="hm-collector-test",
        max_workers=1,
    )
    service.deadline_at = deadline_at
    return service, repository, store, transport, session


def _seed_memory_catalog(repo: MemoryFotMobRepository) -> None:
    profile = TargetCommit(
        run_id="seed",
        target_type="competition_profile",
        target_key="prof-key",
        competition_id=47,
        source_season_key=None,
        stage_id=None,
        entity_id="47",
        content_hash="prof-hash",
        raw_uri="s3://bucket/prof",
        status=ManifestStatus.SUCCESS,
        fetch_outcome="success",
        http_status=200,
        attempts=1,
        retries=0,
        cache_hit=False,
        stale=False,
        fetched_at=T,
        completed_at=T,
    )
    repo.commit(profile)
    repo.tables[SCOPE_OBSERVATIONS_TABLE] = [
        {
            "competition_id": 47,
            "decision": "included",
            "observed_at": T,
            "_ingested_at": T,
            "_target_batch_id": profile.batch_id,
        },
        {
            "competition_id": 999,
            "decision": "excluded",
            "observed_at": T,
            "_ingested_at": T,
            "_target_batch_id": profile.batch_id,
        },
    ]
    season = TargetCommit(
        run_id="seed",
        target_type="league_season",
        target_key="season-key-47",
        competition_id=47,
        source_season_key="2025/2026",
        stage_id=None,
        entity_id="47",
        content_hash="season-hash",
        raw_uri="s3://bucket/season",
        status=ManifestStatus.SUCCESS,
        fetch_outcome="success",
        http_status=200,
        attempts=1,
        retries=0,
        cache_hit=False,
        stale=False,
        fetched_at=T,
        completed_at=T,
    )
    repo.commit(season)
    repo.tables["fotmob_matches"] = [
        {
            "competition_id": 47,
            "source_season_key": "2025/2026",
            "match_id": mid,
            "utc_time": utc_time,
            "finished": finished,
            "cancelled": cancelled,
            "_target_batch_id": season.batch_id,
            "_ingested_at": T,
        }
        for mid, utc_time, finished, cancelled in [
            (101, "2026-02-01T15:00:00Z", True, False),   # oldest missing -> included
            (102, "2026-02-10T15:00:00Z", True, False),   # newest missing -> first!
            (103, "2026-02-15T15:00:00Z", False, False),  # unfinished -> skipped
            (104, "2026-02-16T15:00:00Z", True, True),    # cancelled -> skipped
            (105, "2026-02-12T15:00:00Z", True, False),   # resource_unavailable -> skipped
            (106, "2026-02-13T15:00:00Z", True, False),   # url_missing same parent -> skipped
            (107, "2026-02-14T15:00:00Z", True, False),   # url_missing stale parent -> INCLUDED
            (108, "2026-02-11T15:00:00Z", True, False),   # success + matching identity -> skipped
            (109, "2026-02-09T15:00:00Z", True, False),   # success missing identity -> INCLUDED
            (110, "2026-02-08T15:00:00Z", True, False),   # retryable within 24h cooldown -> skipped
            (111, "2026-02-07T15:00:00Z", True, False),   # retryable >24h old -> INCLUDED
            (112, "2026-02-20T15:00:00Z", True, False),   # no parent match manifest -> skipped
        ]
    ] + [
        {
            "competition_id": 999,
            "source_season_key": "2025/2026",
            "match_id": 900,
            "utc_time": "2026-02-25T15:00:00Z",
            "finished": True,
            "cancelled": False,
            "_target_batch_id": season.batch_id,
            "_ingested_at": T,
        }
    ]
    for mid in (101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 900):
        repo.commit(
            TargetCommit(
                run_id="seed",
                target_type="match",
                target_key=f"mk-{mid}",
                competition_id=47,
                source_season_key="2025/2026",
                stage_id=None,
                entity_id=str(mid),
                content_hash=f"ph-{mid}",
                raw_uri=f"s3://bucket/match/{mid}",
                status=ManifestStatus.SUCCESS,
                fetch_outcome="success",
                http_status=200,
                attempts=1,
                retries=0,
                cache_hit=False,
                stale=False,
                fetched_at=T,
                completed_at=T,
            )
        )
    # 105: resource_unavailable
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="heatmap",
            target_key="hk-105",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="105",
            content_hash=None,
            raw_uri=None,
            status=ManifestStatus.NOT_AVAILABLE,
            fetch_outcome="not_available",
            http_status=404,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T,
            completed_at=T,
            error_code="resource_unavailable",
        )
    )
    # 106: url_missing matching parent hash
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="heatmap",
            target_key="hk-106",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="106",
            content_hash="ph-106",
            raw_uri="s3://bucket/match/106",
            status=ManifestStatus.NOT_AVAILABLE,
            fetch_outcome="success",
            http_status=200,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T,
            completed_at=T,
            error_code="url_missing",
            capabilities={"parent_content_hash": "ph-106"},
        )
    )
    # 107: url_missing stale parent hash
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="heatmap",
            target_key="hk-107",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="107",
            content_hash="old-ph-107",
            raw_uri="s3://bucket/match/107",
            status=ManifestStatus.NOT_AVAILABLE,
            fetch_outcome="success",
            http_status=200,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T,
            completed_at=T,
            error_code="url_missing",
            capabilities={"parent_content_hash": "old-ph-107"},
        )
    )
    # 108: success + matching identity
    hm108 = TargetCommit(
        run_id="seed",
        target_type="heatmap",
        target_key="hk-108",
        competition_id=47,
        source_season_key="2025/2026",
        stage_id=None,
        entity_id="108",
        content_hash="hh-108",
        raw_uri="s3://bucket/hm/108",
        status=ManifestStatus.SUCCESS,
        fetch_outcome="success",
        http_status=200,
        attempts=1,
        retries=0,
        cache_hit=False,
        stale=False,
        fetched_at=T,
        completed_at=T,
        capabilities={"heatmap_outcome": "success"},
    )
    repo.commit(hm108)
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="heatmap_identity",
            target_key="ik-108",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="108",
            content_hash="hh-108",
            raw_uri="s3://bucket/hm/108",
            status=ManifestStatus.SUCCESS,
            fetch_outcome="success",
            http_status=200,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T,
            completed_at=T,
            capabilities={
                "heatmap_batch_id": hm108.batch_id,
                "parent_content_hash": "ph-108",
                "resolver_version": HEATMAP_IDENTITY_RESOLVER_VERSION,
            },
        )
    )
    # 109: success without identity -> selected for 0-HTTP repair
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="heatmap",
            target_key="hk-109",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="109",
            content_hash="hh-109",
            raw_uri="s3://bucket/hm/109",
            status=ManifestStatus.SUCCESS,
            fetch_outcome="success",
            http_status=200,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T,
            completed_at=T,
            capabilities={"heatmap_outcome": "success"},
        )
    )
    # 110: retryable failure within 24h cooldown -> skipped
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="heatmap",
            target_key="hk-110",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="110",
            content_hash=None,
            raw_uri=None,
            status=ManifestStatus.RETRYABLE_FAILURE,
            fetch_outcome="retryable_failure",
            http_status=503,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T - timedelta(hours=2),
            completed_at=T - timedelta(hours=2),
        )
    )
    # 111: retryable failure older than 24h -> retried
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="heatmap",
            target_key="hk-111",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="111",
            content_hash=None,
            raw_uri=None,
            status=ManifestStatus.RETRYABLE_FAILURE,
            fetch_outcome="retryable_failure",
            http_status=503,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T - timedelta(hours=30),
            completed_at=T - timedelta(hours=30),
        )
    )


def test_heatmap_collector_contract_normalization_and_signature():
    sample = [
        {"match_id": 200, "competition_id": 47, "source_season_key": "2025/2026"},
        {"match_id": 100, "competition_id": 87, "source_season_key": "2024/2025"},
    ]
    normalized = normalize_heatmap_collector_matches(sample)
    assert [m["match_id"] for m in normalized] == [200, 100]  # preserves priority order
    assert heatmap_collector_matches_sha256(normalized) == hashlib.sha256(
        b"200\t47\t2025/2026\n100\t87\t2024/2025\n"
    ).hexdigest()
    assert heatmap_collector_plan_signature(normalized).startswith("fmplan1-")
    assert heatmap_collector_matches_sha256([]) == hashlib.sha256(b"").hexdigest()

    for bad in [
        [{"match_id": 100, "competition_id": 47, "source_season_key": "s"}, {"match_id": 100, "competition_id": 47, "source_season_key": "s"}],
        [{"match_id": True, "competition_id": 47, "source_season_key": "s"}],
        [{"match_id": 1, "competition_id": 0, "source_season_key": "s"}],
        [{"match_id": 1, "competition_id": 47, "source_season_key": " 2025 "}],
    ]:
        with pytest.raises(ValueError):
            normalize_heatmap_collector_matches(bad)


def test_memory_repository_missing_heatmap_matches_filters_and_sorts_newest_first():
    repo = MemoryFotMobRepository()
    _seed_memory_catalog(repo)

    selected = repo.missing_heatmap_matches(10)
    assert [m["match_id"] for m in selected] == [107, 102, 109, 111, 101]
    assert [m["match_id"] for m in repo.missing_heatmap_matches(2)] == [107, 102]


def test_pyiceberg_missing_heatmap_matches_never_touches_trino_or_payloads():
    writer = MagicMock()
    writer.catalog = "iceberg"
    repo = FotMobRepository(writer=writer)
    repo._pyiceberg_writer = lambda: writer  # type: ignore[method-assign]

    scanned_tables: list[str] = []

    def fake_table_or_none(table: str):
        assert table != "fotmob_match_payloads"
        return object()

    hm_batch = deterministic_target_batch_id("hk-202", "hh-202", PARSER_VERSION)
    table_data = {
        "fotmob_competition_scope_observations": [
            {
                "competition_id": 47,
                "decision": "included",
                "observed_at": T,
                "_ingested_at": T,
                "_target_batch_id": "prof-b1",
            },
            {
                "competition_id": 999,
                "decision": "excluded",
                "observed_at": T,
                "_ingested_at": T,
                "_target_batch_id": "prof-b1",
            },
        ],
        "fotmob_matches": [
            {
                "competition_id": 47,
                "source_season_key": "2025/2026",
                "match_id": 201,
                "utc_time": "2026-03-01T15:00:00Z",
                "finished": True,
                "cancelled": False,
                "_target_batch_id": "season-b1",
                "_ingested_at": T,
            },
            {
                "competition_id": 47,
                "source_season_key": "2025/2026",
                "match_id": 202,
                "utc_time": "2026-03-05T15:00:00Z",
                "finished": True,
                "cancelled": False,
                "_target_batch_id": "season-b1",
                "_ingested_at": T,
            },
            {
                "competition_id": 47,
                "source_season_key": "2025/2026",
                "match_id": 203,
                "utc_time": "2026-03-10T15:00:00Z",
                "finished": True,
                "cancelled": False,
                "_target_batch_id": "season-b1",
                "_ingested_at": T,
            },
            {
                "competition_id": 47,
                "source_season_key": "2025/2026",
                "match_id": 204,
                "utc_time": "2026-03-12T15:00:00Z",
                "finished": True,
                "cancelled": False,
                "_target_batch_id": "season-b1",
                "_ingested_at": T,
            },
            {
                "competition_id": 47,
                "source_season_key": "2025/2026",
                "match_id": 205,
                "utc_time": "2026-03-08T15:00:00Z",
                "finished": True,
                "cancelled": False,
                "_target_batch_id": "season-b1",
                "_ingested_at": T,
            },
        ],
    }
    manifest_by_type = {
        "competition_profile": [{"batch_id": "prof-b1"}],
        "match": [
            {
                "entity_id": str(mid),
                "target_key": f"mk-{mid}",
                "batch_id": f"mb-{mid}",
                "parser_version": PARSER_VERSION,
                "status": "success",
                "content_hash": f"ph-{mid}",
                "raw_uri": f"s3://raw/m/{mid}",
                "capabilities_json": "{}",
                "fetched_at": T,
                "completed_at": T,
            }
            for mid in (201, 202, 203, 204, 205)
        ],
        "heatmap_identity": [
            {
                "entity_id": "202",
                "target_key": "ik-202",
                "batch_id": "ib-202",
                "parser_version": PARSER_VERSION,
                "status": "success",
                "capabilities_json": json.dumps(
                    {
                        "heatmap_batch_id": hm_batch,
                        "parent_content_hash": "ph-202",
                        "resolver_version": HEATMAP_IDENTITY_RESOLVER_VERSION,
                    }
                ),
                "fetched_at": T,
                "completed_at": T,
            }
        ],
        "heatmap": [
            {
                "entity_id": "202",
                "target_key": "hk-202",
                "batch_id": hm_batch,
                "parser_version": PARSER_VERSION,
                "status": "success",
                "error_code": None,
                "content_hash": "hh-202",
                "raw_uri": "s3://raw/hm/202",
                "capabilities_json": json.dumps({"heatmap_outcome": "success"}),
                "fetched_at": T,
                "completed_at": T,
                "attempts": 1,
            },
            {
                "entity_id": "203",
                "target_key": "hk-203",
                "batch_id": "hb-203",
                "parser_version": PARSER_VERSION,
                "status": "not_available",
                "error_code": "url_missing",
                "content_hash": "ph-203",
                "raw_uri": "s3://raw/m/203",
                "capabilities_json": json.dumps({"parent_content_hash": "ph-203"}),
                "fetched_at": T,
                "completed_at": T,
                "attempts": 1,
            },
            {
                "entity_id": "204",
                "target_key": "hk-204",
                "batch_id": "hb-204",
                "parser_version": PARSER_VERSION,
                "status": "not_available",
                "error_code": "url_missing",
                "content_hash": "old-ph-204",
                "raw_uri": "s3://raw/m/204",
                "capabilities_json": json.dumps({"parent_content_hash": "old-ph-204"}),
                "fetched_at": T,
                "completed_at": T,
                "attempts": 1,
            },
            {
                "entity_id": "205",
                "target_key": "hk-205",
                "batch_id": "hb-205",
                "parser_version": PARSER_VERSION,
                "status": "retryable_failure",
                "error_code": "unknown",
                "content_hash": None,
                "raw_uri": None,
                "capabilities_json": "{}",
                "fetched_at": T - timedelta(hours=2),
                "completed_at": T - timedelta(hours=2),
                "attempts": 1,
            },
        ],
        "league_season": [
            {
                "target_key": "sk-47",
                "batch_id": "season-b1",
                "parser_version": PARSER_VERSION,
                "status": "success",
                "capabilities_json": "{}",
                "fetched_at": T,
                "completed_at": T,
            }
        ],
    }

    def fake_iter(table: str, columns, *, row_filter=None):
        scanned_tables.append(table)
        assert table != "fotmob_match_payloads"
        if table == "fotmob_ingest_manifest":
            rendered = str(row_filter)
            for ttype, rows in manifest_by_type.items():
                if f"'{ttype}'" in rendered or f'"{ttype}"' in rendered or ttype in rendered:
                    if ttype == "heatmap" and "heatmap_identity" in rendered:
                        continue
                    yield from rows
                    return
            raise AssertionError(f"unexpected manifest filter: {rendered}")
        yield from table_data[table]

    repo._pyiceberg_table_or_none = fake_table_or_none  # type: ignore[method-assign]
    repo._pyiceberg_iter_filtered = fake_iter  # type: ignore[method-assign]

    result = repo.missing_heatmap_matches(10)
    assert result == [
        {"match_id": 204, "competition_id": 47, "source_season_key": "2025/2026"},
        {"match_id": 201, "competition_id": 47, "source_season_key": "2025/2026"},
    ]
    assert "fotmob_match_payloads" not in scanned_tables
    writer._get_trino_manager.assert_not_called()


def test_record_url_missing_uses_dedicated_target_key_and_preserves_parent_success(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    target = canonicalize_target("matchDetails", {"matchId": "100"})
    rec = store.store(target, encode(_parent_payload(100, heatmap_url=None)))
    repo.commit(
        TargetCommit(
            run_id="seed",
            target_type="match",
            target_key=target.target_key,
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="100",
            content_hash=rec.content_hash,
            raw_uri=rec.raw_uri,
            status=ManifestStatus.SUCCESS,
            fetch_outcome="success",
            http_status=200,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T,
            completed_at=T,
        )
    )
    service, _, _, _, session = _service(tmp_path, [], store=store, repository=repo)
    op = service.sync_heatmap_backfill(
        [{"match_id": 100, "competition_id": 47, "source_season_key": "2025/2026"}],
        record_url_missing=True,
        capture_terminal_outcomes=True,
    )
    assert session.calls == []
    assert op.not_available == 1
    assert op.metadata["terminal_outcomes"] == [{"match_id": 100, "status": "not_available"}]
    assert op.metadata["backfill_summary"]["recorded_url_missing"] == 1
    # Parent matchDetails latest_success MUST remain intact!
    parent_latest = repo.latest_success(target.target_key)
    assert parent_latest is not None
    assert parent_latest["status"] == "success"
    hm_commit = repo.latest_entity_terminal("heatmap", 100)
    assert hm_commit is not None
    assert hm_commit["target_key"] != target.target_key
    assert hm_commit["error_code"] == "url_missing"
    assert classify_terminal_heatmap_manifest(hm_commit, parent_content_hash=rec.content_hash) == "url_missing"
    assert classify_terminal_heatmap_manifest(hm_commit, parent_content_hash="different-hash") is None

    # Second run skips url_missing tombstone with 0 HTTP.
    service2, _, _, _, session2 = _service(tmp_path, [], store=store, repository=repo)
    op2 = service2.sync_heatmap_backfill(
        [{"match_id": 100, "competition_id": 47, "source_season_key": "2025/2026"}],
        record_url_missing=True,
        capture_terminal_outcomes=True,
    )
    assert session2.calls == []
    assert op2.metadata["backfill_summary"]["skipped_terminal_unavailable"] == 1
    assert op2.metadata["terminal_outcomes"] == [{"match_id": 100, "status": "not_available"}]


def test_backfill_deadline_defers_remaining_matches_cooperatively(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    for mid in (100, 101):
        target = canonicalize_target("matchDetails", {"matchId": str(mid)})
        rec = store.store(
            target, encode(_parent_payload(mid, heatmap_url=SOURCE_URL.format(mid=mid)))
        )
        repo.commit(
            TargetCommit(
                run_id="seed",
                target_type="match",
                target_key=target.target_key,
                competition_id=47,
                source_season_key="2025/2026",
                stage_id=None,
                entity_id=str(mid),
                content_hash=rec.content_hash,
                raw_uri=rec.raw_uri,
                status=ManifestStatus.SUCCESS,
                fetch_outcome="success",
                http_status=200,
                attempts=1,
                retries=0,
                cache_hit=False,
                stale=False,
                fetched_at=T,
                completed_at=T,
            )
        )
    service, _, _, _, session = _service(
        tmp_path,
        [],
        store=store,
        repository=repo,
        deadline_at=T - timedelta(seconds=1),
    )
    op = service.sync_heatmap_backfill(
        [
            {"match_id": 100, "competition_id": 47, "source_season_key": "2025/2026"},
            {"match_id": 101, "competition_id": 47, "source_season_key": "2025/2026"},
        ],
        record_url_missing=True,
        capture_terminal_outcomes=True,
    )
    assert session.calls == []
    assert op.metadata["deferred_reason"] == "deadline"
    assert op.metadata["deferred_by_deadline"] == 2
    assert op.metadata["terminal_outcomes"] == [
        {"match_id": 100, "status": "deferred"},
        {"match_id": 101, "status": "deferred"},
    ]


def test_runner_cli_accepts_heatmap_collector_and_rejects_bad_limits():
    parser = runner._argument_parser()
    args = parser.parse_args(
        [
            "--mode", HEATMAP_COLLECTOR_MODE,
            "--entities", "heatmaps",
            "--match-limit", str(HEATMAP_COLLECTOR_MATCH_LIMIT),
            "--max-requests", str(HEATMAP_COLLECTOR_MAX_REQUESTS),
            "--max-direct-mib", str(HEATMAP_COLLECTOR_MAX_DIRECT_MIB),
            "--requests-per-minute", str(HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE),
            "--max-attempts", "4",
            "--workers", "4",
            "--deadline", "2026-12-30T19:15:00+00:00",
        ]
    )
    runner._validate_args(parser, args)
    assert args.mode == HEATMAP_COLLECTOR_MODE
    assert runner._selected_native_entities(args) == frozenset({"heatmaps"})

    bad_args = parser.parse_args(
        [
            "--mode", HEATMAP_COLLECTOR_MODE,
            "--entities", "heatmaps",
            "--match-limit", "10",
            "--max-requests", str(HEATMAP_COLLECTOR_MAX_REQUESTS),
            "--max-direct-mib", str(HEATMAP_COLLECTOR_MAX_DIRECT_MIB),
            "--requests-per-minute", str(HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE),
            "--max-attempts", "4",
            "--workers", "4",
        ]
    )
    with pytest.raises(SystemExit):
        runner._validate_args(parser, bad_args)


def test_runner_executes_heatmap_collector_mode_with_deadline_partial(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    _seed_memory_catalog(repo)
    service, _, _, _, session = _service(tmp_path, [], store=store, repository=repo)
    parser = runner._argument_parser()
    args = parser.parse_args(
        [
            "--mode", HEATMAP_COLLECTOR_MODE,
            "--entities", "heatmaps",
            "--match-limit", str(HEATMAP_COLLECTOR_MATCH_LIMIT),
            "--max-requests", str(HEATMAP_COLLECTOR_MAX_REQUESTS),
            "--max-direct-mib", str(HEATMAP_COLLECTOR_MAX_DIRECT_MIB),
            "--requests-per-minute", str(HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE),
            "--max-attempts", "4",
            "--workers", "4",
            "--deadline", (T - timedelta(seconds=1)).replace(
                hour=19, minute=15, second=0, microsecond=0
            ).replace(tzinfo=timezone.utc).isoformat(),
        ]
    )
    runner._validate_args(parser, args)
    args.deadline_at = T - timedelta(seconds=1)
    rc, payload = runner._run_native(args, service=service, raw_store=store)
    assert rc == 0
    assert session.calls == []
    assert payload["mode"] == HEATMAP_COLLECTOR_MODE
    assert payload["status"] == "partial_success"
    assert payload["complete"] is False
    assert payload["selection"]["deferred_reason"] == "deadline"
    assert payload["selection"]["heatmap_collector"]["match_count"] == 5
    assert payload["selection"]["heatmap_collector"]["match_limit"] == HEATMAP_COLLECTOR_MATCH_LIMIT
    assert all(item["status"] == "deferred" for item in payload["selection"]["target_outcomes"])


def test_auto_deliver_script_syntax_and_heatmaps_lane_recognition():
    script = Path(__file__).resolve().parents[3] / "deploy" / "fotmob" / "auto_deliver.sh"
    text = script.read_text(encoding="utf-8")
    assert "refresh|backfill|daily|transfers|players|heatmaps" in text
    assert 'if [ "$mode" = heatmaps ]; then' in text
    checked = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
    assert checked.returncode == 0, checked.stderr


def test_runner_executes_heatmap_collector_budget_exhausted_partial(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    profile = TargetCommit(
        run_id="seed",
        target_type="competition_profile",
        target_key="prof-key",
        competition_id=47,
        source_season_key=None,
        stage_id=None,
        entity_id="47",
        content_hash="prof-hash",
        raw_uri="s3://bucket/prof",
        status=ManifestStatus.SUCCESS,
        fetch_outcome="success",
        http_status=200,
        attempts=1,
        retries=0,
        cache_hit=False,
        stale=False,
        fetched_at=T,
        completed_at=T,
    )
    repo.commit(profile)
    repo.tables[SCOPE_OBSERVATIONS_TABLE] = [
        {
            "competition_id": 47,
            "decision": "included",
            "observed_at": T,
            "_ingested_at": T,
            "_target_batch_id": profile.batch_id,
        }
    ]
    season = TargetCommit(
        run_id="seed",
        target_type="league_season",
        target_key="season-key-47",
        competition_id=47,
        source_season_key="2025/2026",
        stage_id=None,
        entity_id="47",
        content_hash="season-hash",
        raw_uri="s3://bucket/season",
        status=ManifestStatus.SUCCESS,
        fetch_outcome="success",
        http_status=200,
        attempts=1,
        retries=0,
        cache_hit=False,
        stale=False,
        fetched_at=T,
        completed_at=T,
    )
    repo.commit(season)
    repo.tables["fotmob_matches"] = []
    for mid, utc_time in [(301, "2026-03-02T15:00:00Z"), (302, "2026-03-01T15:00:00Z")]:
        target = canonicalize_target("matchDetails", {"matchId": str(mid)})
        rec = store.store(
            target, encode(_parent_payload(mid, heatmap_url=SOURCE_URL.format(mid=mid)))
        )
        repo.commit(
            TargetCommit(
                run_id="seed",
                target_type="match",
                target_key=target.target_key,
                competition_id=47,
                source_season_key="2025/2026",
                stage_id=None,
                entity_id=str(mid),
                content_hash=rec.content_hash,
                raw_uri=rec.raw_uri,
                status=ManifestStatus.SUCCESS,
                fetch_outcome="success",
                http_status=200,
                attempts=1,
                retries=0,
                cache_hit=False,
                stale=False,
                fetched_at=T,
                completed_at=T,
            )
        )
        repo.tables["fotmob_matches"].append(
            {
                "competition_id": 47,
                "source_season_key": "2025/2026",
                "match_id": mid,
                "utc_time": utc_time,
                "finished": True,
                "cancelled": False,
                "_target_batch_id": season.batch_id,
                "_ingested_at": T,
            }
        )
    service, _, _, _, session = _service(
        tmp_path,
        [FakeResponse(200, encode(payload({"p20": CIRCLE})))],
        store=store,
        repository=repo,
        max_requests=1,
    )
    parser = runner._argument_parser()
    args = parser.parse_args(
        [
            "--mode", HEATMAP_COLLECTOR_MODE,
            "--entities", "heatmaps",
            "--match-limit", str(HEATMAP_COLLECTOR_MATCH_LIMIT),
            "--max-requests", str(HEATMAP_COLLECTOR_MAX_REQUESTS),
            "--max-direct-mib", str(HEATMAP_COLLECTOR_MAX_DIRECT_MIB),
            "--requests-per-minute", str(HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE),
            "--max-attempts", "4",
            "--workers", "4",
        ]
    )
    runner._validate_args(parser, args)
    rc, result = runner._run_native(args, service=service, raw_store=store)
    assert rc == 0
    assert len(session.calls) == 1
    assert result["status"] == "partial_success"
    assert result["complete"] is False
    assert result["selection"]["deferred_reason"] == "budget_exhausted"
    assert result["selection"]["target_outcomes"] == [
        {"match_id": 301, "status": "success"},
        {"match_id": 302, "status": "deferred"},
    ]
