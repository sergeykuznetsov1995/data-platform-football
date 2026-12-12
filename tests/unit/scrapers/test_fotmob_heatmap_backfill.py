"""Offline unit tests for bounded FotMob heatmap backfill and terminal skips."""

from __future__ import annotations

import json
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from scrapers.fotmob import heatmap_service as heatmap_service_module
from scrapers.fotmob import service as service_module
from scrapers.fotmob.heatmap_service import (
    classify_terminal_heatmap_manifest,
    parse_manifest_capabilities,
)
from scrapers.fotmob.heatmaps import (
    HeatmapOutcome,
    build_heatmap_reference,
)
from scrapers.fotmob.planner import RunMode, TransportBudget
from scrapers.fotmob.raw_store import FotMobRawStore
from scrapers.fotmob.repository import (
    PARSER_VERSION,
    FotMobRepository,
    ManifestStatus,
    MemoryFotMobRepository,
    TargetCommit,
)
from scrapers.fotmob.service import FotMobIngestService
from scrapers.fotmob.transport import canonicalize_target
from tests.unit.scrapers.test_fotmob_heatmaps import CIRCLE, encode, payload
from tests.unit.scrapers.test_fotmob_late_match import GOOD, T
from tests.unit.scrapers.test_fotmob_transport import FakeResponse, _transport


SOURCE_100 = "https://pub.fotmob.com/prod/db/api/heatmap/match/100"
SOURCE_101 = "https://pub.fotmob.com/prod/db/api/heatmap/match/101"
WRAPPER_100 = build_heatmap_reference(100, SOURCE_100).target
WRAPPER_101 = build_heatmap_reference(101, SOURCE_101).target


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch):
    monkeypatch.setattr(service_module, "utc_now", lambda: T)
    monkeypatch.setattr(heatmap_service_module, "utc_now", lambda: T)


def _match_row(match_id: int, *, competition_id: int = 47, season: str = "2025/2026"):
    return {
        "competition_id": competition_id,
        "source_season_key": season,
        "match_id": match_id,
        "utc_time": "2026-02-15T15:00:00Z",
    }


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


def _seed_parent_raw(store: FotMobRawStore, repository: MemoryFotMobRepository, match_id: int, data: dict):
    target = canonicalize_target("matchDetails", {"matchId": str(match_id)})
    record = store.store(target, encode(data))
    repository.commit(
        TargetCommit(
            run_id="seed-parent",
            target_type="match",
            target_key=target.target_key,
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id=str(match_id),
            content_hash=record.content_hash,
            raw_uri=record.raw_uri,
            status=ManifestStatus.SUCCESS,
            fetch_outcome="success",
            http_status=200,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=T,
            completed_at=T,
            capabilities={"source_observed_at": T.isoformat()},
        )
    )
    return record


def _service(tmp_path, responses, *, store=None, repository=None, mode=RunMode.BACKFILL, max_requests=100):
    if store is None:
        store = FotMobRawStore.from_uri(tmp_path.as_uri())
    if repository is None:
        repository = MemoryFotMobRepository()
    transport, session = _transport(responses, raw_store=store, max_attempts=1)
    budget = TransportBudget(max_requests=max_requests, max_direct_bytes=50 * 1024 * 1024, max_proxy_bytes=0)
    service = FotMobIngestService(
        transport=transport,
        repository=repository,
        budget=budget,
        mode=mode,
        run_id="heatmap-backfill-test",
        max_workers=1,
    )
    return service, repository, store, transport, session


def _rows(repository: MemoryFotMobRepository, suffix: str) -> list[dict]:
    return [
        row
        for table, rows in repository.tables.items()
        if table.endswith(suffix)
        for row in rows
    ]


def test_latest_entity_terminal_distinguishes_not_available_from_success():
    repo = MemoryFotMobRepository()
    repo.commit(
        TargetCommit(
            run_id="r1",
            target_type="heatmap",
            target_key="k1",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="100",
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
    terminal = repo.latest_entity_terminal("heatmap", 100)
    assert terminal is not None
    assert terminal["status"] == ManifestStatus.NOT_AVAILABLE.value
    assert terminal["error_code"] == "resource_unavailable"
    assert repo.latest_entity_success("heatmap", 100) is None
    assert classify_terminal_heatmap_manifest(terminal) == HeatmapOutcome.RESOURCE_UNAVAILABLE.value


def test_trino_repository_latest_entity_terminal_uses_preloaded_index():
    writer = MagicMock()
    repo = FotMobRepository(writer=writer)
    repo._preloaded = True
    repo._entity_index[("heatmap", "100")] = {
        "target_key": "k1",
        "batch_id": "b1",
        "content_hash": None,
        "raw_uri": None,
        "parser_version": PARSER_VERSION,
        "status": ManifestStatus.NOT_AVAILABLE.value,
        "stale": False,
        "fetched_at": T,
        "completed_at": T,
        "actual_counts_json": "{}",
        "capabilities_json": json.dumps({"heatmap_outcome": "resource_unavailable"}),
        "error_code": "resource_unavailable",
    }
    terminal = repo.latest_entity_terminal("heatmap", 100)
    assert terminal is not None
    assert terminal["status"] == "not_available"
    assert repo.latest_entity_success("heatmap", 100) is None
    writer._get_trino_manager.assert_not_called()


def test_classify_terminal_heatmap_manifest_rules():
    assert parse_manifest_capabilities({"capabilities_json": "{bad"}) == {}
    assert (
        classify_terminal_heatmap_manifest(
            {
                "status": "success",
                "target_key": "t1",
                "content_hash": "h1",
                "raw_uri": "file:///blob",
                "capabilities_json": json.dumps({"heatmap_outcome": "not_applicable"}),
            }
        )
        == "not_applicable"
    )
    # Missing raw provenance must not be treated as terminal success.
    assert (
        classify_terminal_heatmap_manifest(
            {"status": "success", "target_key": "t1", "content_hash": "", "raw_uri": ""}
        )
        is None
    )
    # Schema drift and retryable failures are never terminal skips.
    assert (
        classify_terminal_heatmap_manifest(
            {"status": "schema_drift", "error_code": "unexpected_format"}
        )
        is None
    )
    assert (
        classify_terminal_heatmap_manifest(
            {"status": "retryable_failure", "error_code": "unknown"}
        )
        is None
    )
    # url_missing tombstone is not resource_unavailable.
    assert (
        classify_terminal_heatmap_manifest(
            {"status": "not_available", "error_code": "url_missing"}
        )
        is None
    )


def test_backfill_fetches_only_heatmap_wrapper_and_skips_on_rerun(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    parent = _parent_payload(
        100,
        heatmap_url=WRAPPER_100.canonical_url.replace("https://www.fotmob.com", ""),
        players={"200": {"id": 200, "optaId": "20", "name": "Player"}},
    )
    _seed_parent_raw(store, repo, 100, parent)

    service, _, _, _, session = _service(
        tmp_path, [FakeResponse(200, encode(payload()))], store=store, repository=repo
    )
    first = service.sync_heatmap_backfill([_match_row(100)])

    assert first.succeeded == 1
    assert first.ok
    assert [url for url, _ in session.calls] == [WRAPPER_100.canonical_url]
    assert len(_rows(repo, "heatmap_assets")) == 1
    assert len(_rows(repo, "heatmap_points")) == 1
    assert len(_rows(repo, "heatmap_player_identities")) == 1
    assert _rows(repo, "heatmap_player_identities")[0]["fotmob_player_id"] == 200

    # Second run must skip completely: 0 HTTP calls, 0 new rows or commits.
    before_commits = len(repo.commits)
    service2, _, _, _, session2 = _service(tmp_path, [], store=store, repository=repo)
    second = service2.sync_heatmap_backfill([_match_row(100)])

    assert second.ok
    assert session2.calls == []
    assert len(repo.commits) == before_commits
    assert second.metadata["backfill_summary"]["skipped_terminal_success"] == 1
    assert len(_rows(repo, "heatmap_assets")) == 1
    assert len(_rows(repo, "heatmap_points")) == 1
    assert len(_rows(repo, "heatmap_player_identities")) == 1


@pytest.mark.parametrize("status,body", [(404, b""), (200, b"null")], ids=["404", "json-null"])
def test_backfill_skips_proven_resource_unavailable_without_retrying(tmp_path, status, body):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    _seed_parent_raw(store, repo, 100, _parent_payload(100, heatmap_url=SOURCE_100))

    service, _, _, _, session = _service(
        tmp_path, [FakeResponse(status, body)], store=store, repository=repo
    )
    first = service.sync_heatmap_backfill([_match_row(100)])
    assert first.not_available == 1
    assert len(session.calls) == 1

    # Re-run must not hammer the source again.
    service2, _, _, _, session2 = _service(tmp_path, [], store=store, repository=repo)
    second = service2.sync_heatmap_backfill([_match_row(100)])
    assert session2.calls == []
    assert second.metadata["backfill_summary"]["skipped_terminal_unavailable"] == 1
    assert second.skipped == 1
    assert second.not_available == 1


def test_backfill_retries_prior_unexpected_format_and_succeeds(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    _seed_parent_raw(
        store,
        repo,
        100,
        _parent_payload(100, heatmap_url=SOURCE_100, players={"200": {"id": 200, "optaId": "20"}}),
    )
    # Simulate an old pre-PR#2322 schema_drift manifest row.
    repo.commit(
        TargetCommit(
            run_id="old-run",
            target_type="heatmap",
            target_key="old-parent-key",
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="100",
            content_hash=None,
            raw_uri=None,
            status=ManifestStatus.SCHEMA_DRIFT,
            fetch_outcome="success",
            http_status=200,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            fetched_at=datetime(2026, 11, 19, 12, 0, 0),
            completed_at=datetime(2026, 11, 19, 12, 0, 0),
            error_code="unexpected_format",
            error="invalid parent heatmap reference",
        )
    )

    service, _, _, _, session = _service(
        tmp_path, [FakeResponse(200, encode(payload()))], store=store, repository=repo
    )
    result = service.sync_heatmap_backfill([_match_row(100)])

    assert result.succeeded == 1
    assert len(session.calls) == 1
    assert len(_rows(repo, "heatmap_assets")) == 1
    assert len(_rows(repo, "heatmap_points")) == 1


def test_offline_identity_only_repair_uses_zero_http_and_no_asset_duplicates(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    parent = _parent_payload(
        100,
        heatmap_url=SOURCE_100,
        players={"200": {"id": 200, "optaId": "20", "name": "Opta Match"}},
    )
    _seed_parent_raw(store, repo, 100, parent)
    _seed_parent_raw(store, repo, 101, _parent_payload(101, heatmap_url=SOURCE_101))

    # Seed an existing heatmap asset/points commit WITHOUT heatmap_identity (like Nov 21-24).
    hm_body = encode(payload({"p20": CIRCLE}))
    hm_record = store.store(WRAPPER_100, hm_body)
    repo.commit(
        TargetCommit(
            run_id="legacy-pre-2367",
            target_type="heatmap",
            target_key=WRAPPER_100.target_key,
            competition_id=47,
            source_season_key="2025/2026",
            stage_id=None,
            entity_id="100",
            content_hash=hm_record.content_hash,
            raw_uri=hm_record.raw_uri,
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
                "heatmap_outcome": "success",
                "heatmap_url": SOURCE_100,
                "canonical_url": WRAPPER_100.canonical_url,
            },
        )
    )

    service, _, _, _, session = _service(tmp_path, [], store=store, repository=repo)
    result = service.sync_heatmap_backfill(
        [_match_row(100), _match_row(101)], identity_only=True
    )

    assert result.ok
    assert session.calls == []
    assert result.metadata["backfill_summary"]["identity_repaired"] == 1
    assert result.metadata["backfill_summary"]["identity_only_skipped"] == 1
    assert _rows(repo, "heatmap_assets") == []
    assert _rows(repo, "heatmap_points") == []
    identities = _rows(repo, "heatmap_player_identities")
    assert len(identities) == 1
    assert identities[0]["match_id"] == 100
    assert identities[0]["fotmob_player_id"] == 200
    assert identities[0]["identity_status"] == "matched"

    # Re-running identity_only is a complete no-op.
    service2, _, _, _, session2 = _service(tmp_path, [], store=store, repository=repo)
    second = service2.sync_heatmap_backfill([_match_row(100)], identity_only=True)
    assert session2.calls == []
    assert second.metadata["backfill_summary"]["skipped_terminal_success"] == 1
    assert len(_rows(repo, "heatmap_player_identities")) == 1


def test_replay_only_reconstructs_assets_points_and_identities_with_zero_http(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    parent = _parent_payload(
        100, heatmap_url=SOURCE_100, players={"200": {"id": 200, "optaId": "20"}}
    )
    _seed_parent_raw(store, repo, 100, parent)
    store.store(WRAPPER_100, encode(payload({"p20": CIRCLE})))

    service, _, _, _, session = _service(tmp_path, [], store=store, repository=repo)
    result = service.sync_heatmap_backfill([_match_row(100)], replay_only=True)

    assert result.succeeded == 1
    assert session.calls == []
    assert result.metadata["heatmap_report"]["replayed"] == 1
    assert result.metadata["heatmap_report"]["network_fetched"] == 0
    assert len(_rows(repo, "heatmap_assets")) == 1
    assert len(_rows(repo, "heatmap_points")) == 1
    assert len(_rows(repo, "heatmap_player_identities")) == 1


def test_missing_parent_raw_is_unknown_and_budget_stops_cleanly(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    repo = MemoryFotMobRepository()
    _seed_parent_raw(store, repo, 100, _parent_payload(100, heatmap_url=SOURCE_100))
    _seed_parent_raw(store, repo, 101, _parent_payload(101, heatmap_url=SOURCE_101))

    # Match 999 has no saved parent raw; matches 100 and 101 share max_requests=1 budget.
    service, _, _, _, session = _service(
        tmp_path,
        [FakeResponse(200, encode(payload()))],
        store=store,
        repository=repo,
        max_requests=1,
    )
    result = service.sync_heatmap_backfill(
        [_match_row(999), _match_row(100), _match_row(100), _match_row(101)]
    )

    assert result.attempted == 3  # duplicate 100 deduped
    assert result.metadata["backfill_summary"]["parent_raw_missing"] == 1
    assert result.metadata["heatmap_report"]["outcomes"]["unknown"] == 1
    assert result.metadata["heatmap_report"]["outcomes"]["success"] == 1
    assert result.metadata["deferred_reason"] == "budget_exhausted"
    assert [url for url, _ in session.calls] == [WRAPPER_100.canonical_url]


def test_backfill_cli_queue_loading_and_match_id_filtering(tmp_path):
    from scripts.fotmob_heatmap_backfill import load_queue_matches, parse_match_ids

    queue_path = tmp_path / "queues.json"
    queue_path.write_text(
        json.dumps(
            {
                "pending_backfill": [
                    {"competition_id": 47, "source_season_key": "2025/2026", "match_id": 100, "utc_time": "2026-02-10T15:00:00Z"},
                    {"competition_id": 47, "source_season_key": "2025/2026", "match_id": 100, "utc_time": "2026-02-10T15:00:00Z"},
                    {"competition_id": 87, "source_season_key": "2025/2026", "match_id": 101, "utc_time": "2026-02-11T15:00:00Z"},
                ],
                "identity_repair": [
                    {"competition_id": 47, "source_season_key": "2026/2027", "match_id": 200, "utc_time": "2026-11-22T15:00:00Z"},
                ],
            }
        ),
        encoding="utf-8",
    )

    all_pending = load_queue_matches(queue_path, queue_key="pending_backfill")
    assert [m["match_id"] for m in all_pending] == [100, 101]

    filtered = load_queue_matches(
        queue_path, queue_key="pending_backfill", match_ids=parse_match_ids("101")
    )
    assert [m["match_id"] for m in filtered] == [101]

    limited = load_queue_matches(queue_path, queue_key="pending_backfill", limit=1)
    assert [m["match_id"] for m in limited] == [100]

    repair = load_queue_matches(queue_path, queue_key="identity_repair")
    assert [m["match_id"] for m in repair] == [200]

    with pytest.raises(ValueError, match="positive"):
        parse_match_ids("0")

