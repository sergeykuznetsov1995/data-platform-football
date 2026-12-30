from __future__ import annotations

import gzip
import hashlib
import json
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import pytest
from pyarrow import fs

from scrapers.whoscored.catalog import (
    apply_schedule_classification,
    CatalogError,
    WhoScoredCatalog,
)
from scrapers.whoscored.parsers import (
    PARSER_VERSION,
    CalendarMonth,
    DatasetStatus,
    ParsedDataset,
    PlayerStageStatisticsPage,
)
from scrapers.whoscored.raw_store import (
    RawTarget,
    WhoScoredRawStore,
    match_page_target,
    preview_page_target,
    profile_page_target,
    schedule_month_target,
)
from scrapers.whoscored.repository import (
    MatchCandidate,
    WhoScoredRepository,
    catalog_payload_sha256,
    deterministic_match_not_available_batch_id,
    deterministic_preview_not_available_batch_id,
    deterministic_profile_not_available_batch_id,
)
from scrapers.whoscored.service import (
    ACTIVE_SCHEDULE_CACHE_TTL,
    WEEKLY_SCHEDULE_PAGE_CACHE_TTL,
    CATALOG_REQUEST_BURST_SIZE,
    DEFAULT_CATALOG_REQUESTS_PER_MINUTE,
    DEFAULT_STRUCTURED_REQUESTS_PER_MINUTE,
    SOURCE_PAGE_REQUEST_BURST_SIZE,
    STRUCTURED_REQUEST_BURST_SIZE,
    WhoScoredIngestService,
    _ParsedFetchSpec,
    _is_source_stage_statistics_unavailable,
    catalog_requests_per_minute_from_env,
    structured_requests_per_minute_from_env,
)
from scrapers.whoscored.transport import (
    CachedPayload,
    CloudflareChallenge,
    FailureKind,
    TransportBudgets,
    TransportResponse,
    TransportRoute,
    WhoScoredTransportError,
)


def _catalog():
    return WhoScoredCatalog.from_mapping(
        {
            "competitions": [
                {
                    "id": "INT-World Cup",
                    "in_scope": True,
                    "seasons": [
                        {
                            "id": 2026,
                            "season_format": "single_year",
                            "start": "2026-06-11",
                            "end": "2026-07-19",
                        }
                    ],
                    "sources": {
                        "primary": ["whoscored"],
                        "fallback": [],
                        "whoscored": {"region_id": 247, "tournament_id": 36},
                    },
                },
                {
                    "id": "ENG-Premier League",
                    "seasons": [
                        {
                            "id": 2526,
                            "season_format": "split_year",
                        }
                    ],
                    "sources": {
                        "primary": ["whoscored"],
                        "fallback": [],
                        "whoscored": {"region_id": 252, "tournament_id": 2},
                    },
                },
            ]
        }
    )


def test_catalog_rejects_duplicate_canonical_scope_before_publication():
    rows = {
        "competitions": [
            {
                "competition_id": "WS-11-605",
                "region_id": 11,
                "tournament_id": 605,
                "eligibility": "included",
            }
        ],
        "seasons": [
            {
                "competition_id": "WS-11-605",
                "region_id": 11,
                "tournament_id": 605,
                "season_id": "2021",
                "source_season_id": 8534,
                "season_format": "single_year",
                "eligibility": "included",
            },
            {
                "competition_id": "WS-11-605",
                "region_id": 11,
                "tournament_id": 605,
                "season_id": "2021",
                "source_season_id": 8426,
                "season_format": "split_year",
                "eligibility": "included",
            },
        ],
        "stages": [],
    }

    with pytest.raises(CatalogError, match="Duplicate canonical scope"):
        WhoScoredCatalog.from_rows(rows)


def test_schedule_classification_preserves_independent_season_quarantine():
    competition = {
        "competition_id": "WS-11-605",
        "region_id": 11,
        "tournament_id": 605,
        "tournament_name": "Argentina 4",
        "eligibility": "quarantined",
        "classification_reason": "source_sex_not_yet_observed",
    }
    season = {
        "competition_id": "WS-11-605",
        "region_id": 11,
        "tournament_id": 605,
        "season_id": "2021",
        "source_season_id": 8534,
        "season_format": "single_year",
        "eligibility": "quarantined",
        "classification_reason": "duplicate_canonical_season_identity",
    }
    stage = {
        "competition_id": "WS-11-605",
        "region_id": 11,
        "tournament_id": 605,
        "source_season_id": 8534,
        "stage_id": 19000,
        "eligibility": "included",
    }

    resolved = apply_schedule_classification(
        {
            "competitions": [competition],
            "seasons": [season],
            "stages": [stage],
        },
        [{"region_id": 11, "tournament_id": 605, "source_sex": 1}],
    )

    assert resolved["competitions"][0]["eligibility"] == "included"
    assert resolved["seasons"][0]["eligibility"] == "quarantined"
    assert resolved["seasons"][0]["classification_reason"] == (
        "duplicate_canonical_season_identity"
    )
    assert resolved["stages"][0]["eligibility"] == "quarantined"
    assert resolved["stages"][0]["classification_reason"].startswith("season:")


def _match_html() -> str:
    payload = {
        "expandedMaxMinute": 90,
        "playerIdNameDictionary": {"10": "Player One", "20": "Player Two"},
        "home": {
            "teamId": 1,
            "name": "Home",
            "players": [
                {
                    "playerId": 10,
                    "name": "Player One",
                    "isFirstEleven": True,
                    "shirtNo": 9,
                    "stats": {"ratings": {"90": 7.1}},
                }
            ],
        },
        "away": {
            "teamId": 2,
            "name": "Away",
            "players": [
                {
                    "playerId": 20,
                    "name": "Player Two",
                    "isFirstEleven": True,
                    "shirtNo": 1,
                    "stats": {"ratings": {"90": 6.8}},
                }
            ],
        },
        "events": [
            {
                "id": 9_000_101.0,
                "eventId": 101,
                "period": {"displayName": "FirstHalf"},
                "minute": 1,
                "second": 2,
                "type": {"displayName": "Pass"},
                "outcomeType": {"displayName": "Successful"},
                "teamId": 1,
                "playerId": 10,
                "qualifiers": [],
            }
        ],
    }
    return (
        "<script>require.config.params['args'] = {matchCentreData: "
        + json.dumps(payload)
        + "};</script>"
    )


def _preview_html() -> str:
    return """
    <div id="predicted-lineups"></div>
    <div id="missing-players"><table><tbody><tr>
      <td class="pn"><a href="/Players/10/Show/A">Player A</a></td>
      <td class="reason"><span title="Hamstring"></span></td>
      <td class="confirmed">Out</td>
    </tr></tbody></table></div>
    """


class _Transport:
    def __init__(self, html: str):
        self.html = html
        self.raw_cache = None
        self.budgets = TransportBudgets()
        self.cache_load_allowed = []

    def fetch(
        self,
        url,
        *,
        cache_key,
        validator,
        before_network=None,
        scope=None,
        entity=None,
        browser_bootstrap_url=None,
    ):
        del scope, entity, browser_bootstrap_url
        self.cache_load_allowed.append(bool(self.raw_cache.allow_load))
        if before_network is not None:
            before_network()
        content = self.html.encode()
        response = TransportResponse(
            url=url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert validator(response) is True
        self.raw_cache.store(cache_key, CachedPayload(content), response.sha256)
        return response

    def get_traffic_stats(self):
        return {"route_requests": {"direct_http": 1}}

    def close(self):
        return None


class _RawCacheAwareTransport:
    """Tiny transport double that honors the service's raw-cache hook."""

    def __init__(self, content: bytes):
        self.content = content
        self.raw_cache = None
        self.budgets = TransportBudgets()
        self.network_calls = 0

    def fetch(
        self,
        url,
        *,
        cache_key,
        validator,
        before_network=None,
        scope=None,
        entity=None,
        browser_bootstrap_url=None,
    ):
        del scope, entity, browser_bootstrap_url
        cached = self.raw_cache.load(cache_key)
        if cached is not None:
            content = cached.content
            route = TransportRoute.RAW_CACHE
            wire_bytes = 0
        else:
            if before_network is not None:
                before_network()
            self.network_calls += 1
            content = self.content
            route = TransportRoute.DIRECT_HTTP
            wire_bytes = len(content)
        digest = hashlib.sha256(content).hexdigest()
        response = TransportResponse(
            url=url,
            content=content,
            status_code=200,
            headers={},
            route=route,
            wire_bytes=wire_bytes,
            sha256=digest,
        )
        assert validator(response) is True
        if route is not TransportRoute.RAW_CACHE:
            self.raw_cache.store(cache_key, CachedPayload(content), digest)
        return response

    def get_traffic_stats(self):
        return {}

    def close(self):
        return None


class _Repository:
    def __init__(self):
        self.commits = []
        self.failures = []
        self.failure_writes = []
        self.profile_candidates = []
        self.profile_candidate_scope_requests = []
        self.profile_commits = []
        self.profile_failures = []
        self.preview_candidates = []
        self.preview_commits = []
        self.preview_commit_batches = []
        self.preview_failures = []
        self.scope_snapshots = []
        self.stage_snapshot = None
        self.stage_rows = {}
        self.stage_cleanups = []

    def ensure_schema(self):
        return None

    def list_match_candidates(self, *args, **kwargs):
        return [
            MatchCandidate(
                game_id=123,
                league="INT-World Cup",
                season="2026",
                game="Home-Away",
                kickoff=datetime(2026, 6, 12),
                status=6,
                match_is_opta=True,
            )
        ]

    def commit_matches(self, commits):
        self.commits.extend(commits)
        return tuple(commit.batch_id for commit in commits)

    def validate_match_commit(self, _commit):
        return None

    def validate_preview_commit(self, commit):
        if "not_available" in commit.dataset_statuses.values():
            raise ValueError("preview structure is incomplete")

    def record_failure(self, failure):
        row, batch_id = self.build_failure_row(failure)
        self.write_failure_rows([row])
        return batch_id

    def write_failure_rows(self, rows):
        self.failure_writes.append(list(rows))
        self.failures.extend(rows)

    def build_failure_row(self, failure):
        if failure.state != "not_available":
            return failure, None
        return failure, deterministic_match_not_available_batch_id(
            failure.game_id,
            league=failure.league,
            season=failure.season,
            failure_code=failure.failure_code,
            http_status=failure.http_status,
            payload_sha256=failure.payload_sha256,
            raw_uri=failure.raw_uri,
            parser_version=failure.parser_version,
            availability_version=failure.availability_version,
        )

    def list_profile_candidates(self, *, scopes, limit):
        self.profile_candidate_scope_requests.append(tuple(scopes))
        return self.profile_candidates[:limit]

    def commit_profiles(self, commits):
        self.profile_commits.extend(commits)
        return tuple(commit.batch_id for commit in commits)

    def list_profile_parser_replays(self, player_ids):
        return set(getattr(self, "profile_parser_replays", ())) & set(player_ids)

    def write_profile_failure_rows(self, rows):
        self.profile_failures.extend(rows)

    def build_profile_failure_row(self, **failure):
        return failure, self.record_profile_failure(**failure)

    def record_profile_failure(self, **failure):
        if failure["state"] != "not_available":
            return None
        return deterministic_profile_not_available_batch_id(
            failure["player_id"],
            failure_code=failure["failure_code"],
            http_status=failure.get("http_status"),
            payload_sha256=failure.get("payload_sha256"),
            raw_uri=failure.get("raw_uri"),
        )

    def list_preview_candidates(self, *args, **kwargs):
        return self.preview_candidates[: kwargs.get("limit")]

    def commit_previews(self, commits):
        self.preview_commit_batches.append(tuple(commits))
        self.preview_commits.extend(commits)
        return tuple(commit.batch_id for commit in commits)

    def write_preview_failure_rows(self, rows):
        self.preview_failures.extend(rows)

    def build_preview_failure_row(self, failure):
        return failure, self.record_preview_failure(failure)

    def record_preview_failure(self, failure):
        if failure.state != "not_available":
            return None
        return deterministic_preview_not_available_batch_id(
            failure.game_id,
            league=failure.league,
            season=failure.season,
            failure_code=failure.failure_code,
            http_status=failure.http_status,
            payload_sha256=failure.payload_sha256,
            raw_uri=failure.raw_uri,
            parser_version=failure.parser_version,
            availability_version=failure.availability_version,
        )

    def commit_scope_bundle(self, **snapshot):
        snapshot["datasets"] = {
            table: list(rows) for table, rows in snapshot["datasets"].items()
        }
        self.scope_snapshots.append(snapshot)
        return "wss2-" + "a" * 64

    def latest_stage_feed_snapshot(self, league, season):
        return self.stage_snapshot

    def published_stage_xg_counts(self, league, season, *, stage_ids):
        # #1899: no published rows in this fake unless a test seeds shrink data.
        return {}

    def iter_stage_xg_rows(self, league, season, *, table, stage_ids, batch_id=None):
        return iter(
            row
            for row in self.stage_rows.get(table, [])
            if row["stage_id"] in stage_ids
        )

    def cleanup_stage_feed_snapshot(self, **kwargs):
        self.stage_cleanups.append(kwargs)

    def latest_source_season_id(self, *_args, **_kwargs):
        return None


class _CatalogRepository:
    def __init__(self, previous=None, previous_generation=None):
        self.previous = previous
        self.previous_generation = previous_generation
        self.persisted = []
        self.load_options = []

    def load_catalog_generation_snapshot(
        self, *, allow_legacy_parser_for_full_history=False
    ):
        self.load_options.append(bool(allow_legacy_parser_for_full_history))
        if self.previous is None:
            raise LookupError("no catalog")
        generation = self.previous_generation or {
            "catalog_batch_id": "wsc2-parent",
            "catalog_payload_sha256": catalog_payload_sha256(self.previous.to_rows()),
            "catalog_raw_provenance_sha256": "b" * 64,
            "catalog_as_of_date": "2026-07-15",
        }
        return generation, self.previous

    def persist_discovered_catalog(self, catalog, **metadata):
        self.persisted.append((catalog, metadata))


class _CatalogTransport:
    def probe_egress(self):
        return None

    def get_traffic_stats(self):
        return {"route_requests": {"direct_http": 0}}

    def close(self):
        return None


def test_default_transports_receive_no_paid_or_proxy_endpoints(monkeypatch):
    calls = []

    class CapturingTransport(_CatalogTransport):
        def __init__(self, **kwargs):
            calls.append(kwargs)

    monkeypatch.setattr(
        "scrapers.whoscored.service.WhoScoredTransport", CapturingTransport
    )
    monkeypatch.setenv("WHOSCORED_PAID_GATEWAY_URL", "http://paid-gateway:8898")
    monkeypatch.setenv("WHOSCORED_PAID_PROXY_URL", "http://raw-proxy:8900")
    monkeypatch.setenv("WHOSCORED_PROXY_CONTROL_URL", "http://raw-control:8899")
    catalog = _catalog()

    WhoScoredIngestService(
        catalog.resolve_scope("INT-World Cup", "2026"),
        catalog=catalog,
        repository=_Repository(),
        raw_store=object(),
    )
    WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=_CatalogRepository(),
        raw_store=object(),
    )

    assert len(calls) == 2
    for kwargs in calls:
        assert set(kwargs) == {"flaresolverr_url", "context"}


def test_discover_catalog_requires_an_exact_date_before_runtime_setup():
    with pytest.raises(ValueError, match="exact date"):
        WhoScoredIngestService.discover_catalog(
            as_of_date=datetime(2026, 7, 16),
            repository=_CatalogRepository(),
            transport=_CatalogTransport(),
            raw_store=object(),
        )


def test_full_history_service_requests_the_narrow_legacy_catalog_migration_path():
    repository = _CatalogRepository(previous=None)

    # A source failure after bootstrap is sufficient here: the regression is
    # that the explicit full-history boundary requested the legacy-safe read.
    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert repository.load_options == [True]
    assert result.errors


def _discovery_competition_row(
    competition_id="INT-World Cup", *, region_id=247, tournament_id=36
):
    return {
        "competition_id": competition_id,
        "region_id": region_id,
        "region_name": "International",
        "region_code": "INT",
        "tournament_id": tournament_id,
        "tournament_name": "World Cup",
        "tournament_url": (
            f"/Regions/{region_id}/Tournaments/{tournament_id}/Show/World-Cup"
        ),
        "source_sex": None,
        "eligibility": "quarantined",
        "classification_reason": "source_sex_not_yet_observed",
        "classifier_version": "test-v1",
    }


def _discovery_season_row(
    *,
    competition_id="INT-World Cup",
    region_id=247,
    tournament_id=36,
    source_season_id=9001,
    season_id="2026",
):
    return {
        "competition_id": competition_id,
        "region_id": region_id,
        "tournament_id": tournament_id,
        "source_season_id": source_season_id,
        "season_id": season_id,
        "season_format": "single_year",
        "source_label": season_id,
        "source_url": (
            f"/Regions/{region_id}/Tournaments/{tournament_id}"
            f"/Seasons/{source_season_id}"
        ),
        "source_selected": True,
        "is_active": None,
        "eligibility": "quarantined",
        "classification_reason": "parent:source_sex_not_yet_observed",
    }


def _discovery_stage_row(
    *,
    competition_id="INT-World Cup",
    region_id=247,
    tournament_id=36,
    source_season_id=9001,
    stage_id=700,
):
    return {
        "competition_id": competition_id,
        "season": "2026",
        "season_id": "2026",
        "season_format": "single_year",
        "region_id": region_id,
        "tournament_id": tournament_id,
        "source_season_id": source_season_id,
        "stage_id": stage_id,
        "stage": "Finals",
        "stage_name": "Finals",
        "source_url": (
            f"/Regions/{region_id}/Tournaments/{tournament_id}"
            f"/Seasons/{source_season_id}/Stages/{stage_id}"
        ),
        "eligibility": "quarantined",
        "classification_reason": "parent:source_sex_not_yet_observed",
    }


def _patch_catalog_discovery(
    monkeypatch,
    *,
    competition_rows,
    season_rows=(),
    stage_rows=(),
    schedule_rows=(),
    minimum=1,
):
    """Install deterministic discovery responses without touching the network."""

    monkeypatch.setenv("WHOSCORED_CATALOG_MIN_TOURNAMENTS", str(minimum))
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_all_regions",
        lambda *_args, **_kwargs: ParsedDataset(
            "competitions", DatasetStatus.AVAILABLE, tuple(competition_rows)
        ),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_tournament_seasons",
        lambda *_args, **_kwargs: ParsedDataset(
            "seasons", DatasetStatus.AVAILABLE, tuple(season_rows)
        ),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_season_page",
        lambda *_args, **_kwargs: SimpleNamespace(
            stages=(
                ParsedDataset("stages", DatasetStatus.AVAILABLE, tuple(stage_rows))
                if stage_rows
                else ParsedDataset("stages", DatasetStatus.EMPTY)
            )
        ),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_calendar_months",
        lambda *_args, **_kwargs: (CalendarMonth(2026, 7),),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_schedule_json",
        lambda *_args, **_kwargs: (
            ParsedDataset("schedule", DatasetStatus.AVAILABLE, tuple(schedule_rows))
            if schedule_rows
            else ParsedDataset("schedule", DatasetStatus.EMPTY)
        ),
    )

    def fake_fetch(self, target, **kwargs):
        content = b"{}"
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    monkeypatch.setattr(WhoScoredIngestService, "_fetch", fake_fetch)


class _FailingTransport:
    def __init__(self, error):
        self.error = error
        self.raw_cache = None
        self.budgets = TransportBudgets()

    def fetch(self, *args, **kwargs):
        raise self.error

    def get_traffic_stats(self):
        return {}

    def close(self):
        return None


class _RawPersistingContentFailureTransport:
    """Mirror transport's raw-first behavior for a validator/parser failure."""

    def __init__(self, content: bytes):
        self.content = content
        self.raw_cache = None
        self.budgets = TransportBudgets()

    def fetch(
        self,
        url,
        *,
        cache_key,
        validator,
        before_network=None,
        scope=None,
        entity=None,
        browser_bootstrap_url=None,
    ):
        del scope, entity, browser_bootstrap_url
        if before_network is not None:
            before_network()
        digest = hashlib.sha256(self.content).hexdigest()
        response = TransportResponse(
            url=url,
            content=self.content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(self.content),
            sha256=digest,
        )
        try:
            validator(response)
        except Exception as exc:
            self.raw_cache.store(cache_key, CachedPayload(self.content), digest)
            raise WhoScoredTransportError(
                f"content validator failed: {exc}",
                kind=FailureKind.CONTENT,
                url=url,
                route=TransportRoute.DIRECT_HTTP,
                status_code=200,
            ) from exc
        raise AssertionError("fixture content unexpectedly passed validation")

    def get_traffic_stats(self):
        return {}

    def close(self):
        return None


def _service(tmp_path, *, html=None):
    catalog = _catalog()
    repository = _Repository()
    raw_store = WhoScoredRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    service = WhoScoredIngestService(
        catalog.resolve_scope("INT-World Cup", "2026"),
        catalog=catalog,
        repository=repository,
        transport=_Transport(html or _match_html()),
        raw_store=raw_store,
    )
    return service, repository, raw_store


def test_structured_rate_limit_defaults_to_hard_max_with_four_request_burst(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE", raising=False)

    service, _, _ = _service(tmp_path)

    assert DEFAULT_STRUCTURED_REQUESTS_PER_MINUTE == 60
    assert service._structured_rate_limiter.config.max_requests == 60
    assert (
        service._structured_rate_limiter.config.burst_size
        == STRUCTURED_REQUEST_BURST_SIZE
        == 4
    )
    assert service._rate_limiter.config.max_requests == 30
    assert (
        service._rate_limiter.config.burst_size
        == SOURCE_PAGE_REQUEST_BURST_SIZE
        == 3
    )


def test_catalog_rate_limit_defaults_to_hard_max_with_four_request_burst():
    assert DEFAULT_CATALOG_REQUESTS_PER_MINUTE == 60
    assert catalog_requests_per_minute_from_env({}) == 60
    assert CATALOG_REQUEST_BURST_SIZE == 4


def test_only_exact_browser_source_header_absence_marks_stage_stats_unavailable():
    unavailable = WhoScoredTransportError(
        "FlareSolverr HTTP 502: WhoScored page request header is unavailable.",
        kind=FailureKind.BROWSER,
        url="https://www.whoscored.com/statisticsfeed/1/getteamstatistics",
    )
    ordinary_502 = WhoScoredTransportError(
        "FlareSolverr HTTP 502: Bad gateway",
        kind=FailureKind.BROWSER,
        url="https://www.whoscored.com/statisticsfeed/1/getteamstatistics",
    )
    wrong_route_kind = WhoScoredTransportError(
        "WhoScored page request header is unavailable.",
        kind=FailureKind.HTTP_STATUS,
        url="https://www.whoscored.com/statisticsfeed/1/getteamstatistics",
    )

    assert _is_source_stage_statistics_unavailable(unavailable)
    assert not _is_source_stage_statistics_unavailable(ordinary_502)
    assert not _is_source_stage_statistics_unavailable(wrong_route_kind)


@pytest.mark.parametrize("value", ["", "0", "61", "1.5", "sixty", "+60", "060"])
def test_structured_rate_limit_env_is_fail_closed(value):
    with pytest.raises(ValueError, match="WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE"):
        structured_requests_per_minute_from_env(
            {"WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE": value}
        )


@pytest.mark.parametrize("value", ["1", "4", "59", "60"])
def test_structured_rate_limit_env_accepts_only_canonical_in_range_integer(value):
    assert structured_requests_per_minute_from_env(
        {"WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE": value}
    ) == int(value)


@pytest.mark.parametrize("value", ["", "0", "61", "1.5", "sixty", "+60", "060"])
def test_catalog_rate_limit_env_is_fail_closed(value):
    with pytest.raises(ValueError, match="WHOSCORED_CATALOG_REQUESTS_PER_MINUTE"):
        catalog_requests_per_minute_from_env(
            {"WHOSCORED_CATALOG_REQUESTS_PER_MINUTE": value}
        )


@pytest.mark.parametrize("value", ["1", "4", "59", "60"])
def test_catalog_rate_limit_env_accepts_only_canonical_in_range_integer(value):
    assert catalog_requests_per_minute_from_env(
        {"WHOSCORED_CATALOG_REQUESTS_PER_MINUTE": value}
    ) == int(value)


def test_service_refuses_invalid_structured_rate_limit_before_network(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE", "61")

    with pytest.raises(ValueError, match="WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE"):
        _service(tmp_path)


def test_schedule_refuses_invalid_write_chunk_before_source_resolution(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("WHOSCORED_SCOPE_WRITE_CHUNK_ROWS", "0")
    service, _, _ = _service(tmp_path)
    service._source_season_id = lambda: pytest.fail(
        "source resolution must not run for invalid memory configuration"
    )

    result = service.sync_schedule()

    assert result.succeeded == 0
    assert len(result.errors) == 1
    assert "WHOSCORED_SCOPE_WRITE_CHUNK_ROWS" in result.errors[0]


def test_schedule_rejects_source_stage_drift_before_stage_requests(tmp_path):
    service, _, _ = _service(tmp_path)
    service.catalog_season = replace(service.catalog_season, stage_ids=(700,))
    service._source_season_id = lambda: 9001
    calls = []

    def fake_fetch_parsed(target, **_kwargs):
        calls.append(target.page_kind)
        return (
            SimpleNamespace(sha256="a" * 64),
            "s3://raw/season",
            SimpleNamespace(stages=SimpleNamespace(rows=[{"stage_id": 701}])),
        )

    service._fetch_parsed = fake_fetch_parsed

    result = service.sync_schedule()

    assert result.status == "failed"
    assert calls == ["season_stages"]
    assert len(result.errors) == 1
    assert "source schedule stages differ from the frozen catalog" in result.errors[0]


def test_schedule_transport_failure_keeps_its_type_instead_of_a_string(tmp_path):
    # #2473: the runner classifies a scope by the exception, not by its text.
    service, _, _ = _service(tmp_path)
    challenge = CloudflareChallenge(
        "Cloudflare challenge response",
        url="https://www.whoscored.com/Regions/252/Tournaments/2/Seasons/1020",
        route=TransportRoute.DIRECT_FLARESOLVERR,
    )

    def unsolved_challenge():
        raise challenge

    service._source_season_id = unsolved_challenge

    with pytest.raises(CloudflareChallenge) as exc:
        service.sync_schedule()

    assert exc.value is challenge
    assert exc.value.retryable is True


def test_schedule_rejects_empty_source_stage_menu(tmp_path):
    # #1598: an empty stage menu is not "a stage went missing".
    service, _, _ = _service(tmp_path)
    service.catalog_season = replace(service.catalog_season, stage_ids=(699, 700))
    service._source_season_id = lambda: 9001
    calls = []

    def fake_fetch_parsed(target, **_kwargs):
        calls.append(target.page_kind)
        return (
            SimpleNamespace(sha256="a" * 64),
            "s3://raw/season",
            SimpleNamespace(stages=SimpleNamespace(rows=[])),
        )

    service._fetch_parsed = fake_fetch_parsed

    result = service.sync_schedule()

    assert result.status == "failed"
    assert calls == ["season_stages"]
    assert "expected=[699, 700], observed=[]" in result.errors[0]


def test_schedule_rejects_extra_source_stage_even_with_one_absent(tmp_path):
    # #1598: a stage the catalog does not know still needs discover.
    service, _, _ = _service(tmp_path)
    service.catalog_season = replace(service.catalog_season, stage_ids=(699, 700))
    service._source_season_id = lambda: 9001

    def fake_fetch_parsed(target, **_kwargs):
        return (
            SimpleNamespace(sha256="a" * 64),
            "s3://raw/season",
            SimpleNamespace(
                stages=SimpleNamespace(rows=[{"stage_id": 700}, {"stage_id": 701}])
            ),
        )

    service._fetch_parsed = fake_fetch_parsed

    result = service.sync_schedule()

    assert result.status == "failed"
    assert "source schedule stages differ from the frozen catalog" in result.errors[0]
    assert "source_stage_absent" not in result.metadata


@pytest.mark.parametrize("statistics_source", ["season", "calendar", "missing"])
def test_schedule_collects_observed_stages_when_source_drops_one(
    tmp_path, monkeypatch, caplog, statistics_source
):
    # #1598: League Cup 26/27 - the source dropped a frozen catalog stage.
    # The remaining stage is collected and committed, the absence is recorded.
    class _FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2026, 7, 11)

    monkeypatch.setattr("scrapers.whoscored.service.date", _FixedDate)
    service, repository, _ = _service(tmp_path)
    service.catalog_season = replace(
        service.catalog_season, end=None, stage_ids=(699, 700)
    )
    service._source_season_id = lambda: 9001
    stage_html = """
    <select id="stages"><option
      value="/Regions/247/Tournaments/36/Seasons/9001/Stages/700/Fixtures/world-cup-2026">
      Group Stage</option></select>
    """
    calendar_html = """
    <script>var wsCalendar = {mask:{2026:{6:{1:1}}}};</script>
    """
    statistics_url = (
        "/regions/247/tournaments/36/seasons/9001/stages/700/"
        "teamstatistics/world-cup-2026"
    )
    link = f'<a href="{statistics_url}">Team Statistics</a>'
    if statistics_source == "season":
        stage_html += link
    elif statistics_source == "calendar":
        calendar_html += link
    fetched_stage_ids = []

    def fake_fetch(target, **kwargs):
        if target.page_kind == "season_stages":
            content = stage_html.encode()
        elif target.page_kind == "stage_calendar":
            fetched_stage_ids.append(target.source_ids["stage_id"])
            content = calendar_html.encode()
        else:
            content = json.dumps(
                {
                    "tournaments": [
                        {
                            "matches": [
                                {
                                    "id": 1007,
                                    "startTimeUtc": "2026-07-11T19:00:00Z",
                                    "homeTeamName": "Home",
                                    "awayTeamName": "Away",
                                    "homeTeamId": 1,
                                    "awayTeamId": 2,
                                    "status": 6,
                                    "matchIsOpta": True,
                                    "hasPreview": True,
                                }
                            ]
                        }
                    ]
                }
            ).encode()
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    service._fetch = fake_fetch

    collected = []
    original_collect = service._collect_season_schedule

    def collect():
        result = original_collect()
        collected.append(result)
        return result

    service._collect_season_schedule = collect

    with caplog.at_level("WARNING", logger="scrapers.whoscored.service"):
        result = service.sync_schedule()

    assert result.status == "success", result.as_dict()
    assert result.metadata == {
        "source_stage_ids": [700],
        "source_stage_count": 1,
        "source_stage_absent": [699],
    }
    assert repository.scope_snapshots[-1]["checked_stage_ids"] == [700, 699]
    assert fetched_stage_ids == ["700"]
    assert result.counts["schedule"] == 1
    assert len(repository.scope_snapshots) == 1
    assert "no longer lists frozen catalog stage(s) [699]" in caplog.text
    assert collected[0].stage_statistics_urls == (
        {} if statistics_source == "missing"
        else {700: "https://www.whoscored.com" + statistics_url}
    )


def _schedule_collection(*, schedule_by_id, incident_by_key, bet_by_key=None):
    now = datetime.now(timezone.utc)
    dataset_names = ("standings", "forms", "streaks", "performance")
    return SimpleNamespace(
        today=now.date(),
        active=True,
        source_season_id=9001,
        source_stage_absent=[],
        stage_rows=[{"stage_id": 700}],
        schedule_by_id=schedule_by_id,
        incident_by_key=incident_by_key,
        bet_by_key=bet_by_key or {},
        season_dataset_rows={name: [] for name in dataset_names},
        season_dataset_statuses={name: [] for name in dataset_names},
        raw_uris=["s3://raw/season"],
        payload_hashes=["a" * 64],
        stage_statistics_urls={},
    )


def _retention_service(tmp_path, *, dropped_games, retained_rows, raise_twice=False):
    from scrapers.whoscored.repository import IncidentsCompletenessError

    service, repository, _ = _service(tmp_path)
    published_batch = "wss2-" + "b" * 64
    finished = {"status": 6, "date": datetime.now(timezone.utc) - timedelta(days=1)}
    scheduled = {"status": 1, "date": datetime.now(timezone.utc) + timedelta(days=2)}
    collected = _schedule_collection(
        schedule_by_id={
            2040137: dict(finished, stage_id=700),
            2040138: dict(scheduled, stage_id=700),
        },
        # WS-233-85: the playoff calendar emptied the incidents of the
        # finished Game-1 matches still present in the schedule.
        incident_by_key={},
    )
    service._collect_season_schedule = lambda **_kwargs: collected
    commits = []

    def commit_scope_bundle(**snapshot):
        captured = dict(snapshot)
        captured["source_empty"] = set(snapshot.get("source_empty", ()))
        captured["raw_uris"] = list(snapshot.get("raw_uris", ()))
        captured["datasets"] = {
            k: list(v) for k, v in snapshot.get("datasets", {}).items()
        }
        commits.append(captured)
        if len(commits) == 1 or raise_twice:
            raise IncidentsCompletenessError(
                new_count=0,
                old_count=2,
                published_batch_id=published_batch,
                dropped_games=dropped_games,
            )
        return "wss2-" + "c" * 64

    repository.commit_scope_bundle = commit_scope_bundle
    loads = []

    def load_published_scope_incidents(**kwargs):
        loads.append(kwargs)
        return retained_rows, ["s3://raw/previous-season", "s3://raw/previous-month"], "b" * 64

    repository.load_published_scope_incidents = load_published_scope_incidents
    return service, repository, commits, loads, published_batch


@pytest.mark.unit
def test_schedule_retains_published_incidents_of_finished_games_dropped_to_zero(
    tmp_path,
):
    service, repository, commits, loads, published_batch = _retention_service(
        tmp_path,
        dropped_games={2040137: (2, 0)},
        retained_rows=[
            {
                "entity_key": "2040137:incidents[0]",
                "league": "INT-World Cup",
                "season": "2026",
                "game_id": 2040137,
                "incident_type": "goal",
            },
            {
                "entity_key": "2040137:incidents[1]",
                "league": "INT-World Cup",
                "season": "2026",
                "game_id": 2040137,
                "incident_type": "card",
            },
        ],
    )

    result = service.sync_schedule()

    assert result.status == "success", result.errors
    assert result.errors == []
    assert result.metadata["incidents_shrink_retained"] == {
        "published_batch_id": published_batch,
        "game_ids": [2040137],
        "rows_retained": 2,
    }
    assert len(commits) == 2
    # The first attempt was a strict empty snapshot; the retry re-publishes
    # the retained rows instead of hiding them.
    assert "whoscored_match_incidents" in commits[0]["source_empty"]
    assert "whoscored_match_incidents" not in commits[1]["source_empty"]
    retained = commits[1]["datasets"]["whoscored_match_incidents"]
    assert [row["entity_key"] for row in retained] == [
        "2040137:incidents[0]",
        "2040137:incidents[1]",
    ]
    assert loads == [{
        "league": "INT-World Cup",
        "season": "2026",
        "batch_id": published_batch,
        "game_ids": [2040137],
    }]
    # The previous snapshot's raw identity joins the retry payload.
    assert "s3://raw/previous-season" in commits[1]["raw_uris"]
    assert "s3://raw/previous-month" in commits[1]["raw_uris"]
    expected_hash = hashlib.sha256(
        json.dumps(sorted({"a" * 64, "b" * 64}), separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    assert commits[1]["payload_sha256"] == expected_hash
    assert result.committed_batches["scope"] == ["wss2-" + "c" * 64]


@pytest.mark.unit
def test_schedule_incident_retention_merges_without_overwriting_present_keys(
    tmp_path,
):
    # A game whose incidents the source still reports keeps its fresh rows;
    # only absent keys of emptied games are backfilled from the snapshot.
    service, repository, commits, _loads, _published = _retention_service(
        tmp_path,
        dropped_games={2040137: (2, 0)},
        retained_rows=[
            {
                "entity_key": "2040137:incidents[0]",
                "league": "INT-World Cup",
                "season": "2026",
                "game_id": 2040137,
                "incident_type": "retained-goal",
            },
            {
                "entity_key": "2040138:incidents[0]",
                "league": "INT-World Cup",
                "season": "2026",
                "game_id": 2040138,
                "incident_type": "stale",
            },
        ],
    )
    collected = service._collect_season_schedule()
    collected.incident_by_key = {
        "2040138:incidents[0]": {
            "entity_key": "2040138:incidents[0]",
            "game_id": 2040138,
            "incident_type": "fresh-goal",
        }
    }

    result = service.sync_schedule()

    assert result.status == "success", result.errors
    retained = commits[1]["datasets"]["whoscored_match_incidents"]
    by_key = {row["entity_key"]: row for row in retained}
    assert by_key["2040138:incidents[0]"]["incident_type"] == "fresh-goal"
    assert by_key["2040137:incidents[0]"]["incident_type"] == "retained-goal"
    assert len(retained) == 2


@pytest.mark.unit
@pytest.mark.parametrize(
    "dropped_games",
    [
        # Partial loss: the source kept one of two rows of a finished game.
        {2040137: (2, 1)},
        # The emptied game is absent from this run's schedule.
        {2999999: (2, 0)},
    ],
)
def test_schedule_refuses_incident_retention_without_a_full_finished_drop(
    tmp_path, dropped_games
):
    service, repository, commits, loads, published_batch = _retention_service(
        tmp_path,
        dropped_games=dropped_games,
        retained_rows=[],
    )

    result = service.sync_schedule()

    assert result.status == "failed"
    assert len(commits) == 1
    assert loads == []
    assert len(result.errors) == 1
    assert "IncidentsCompletenessError" in result.errors[0]
    assert "published snapshot cannot shrink" in result.errors[0]


@pytest.mark.unit
def test_schedule_refuses_incident_retention_for_an_unfinished_schedule_game(
    tmp_path,
):
    # The dropped game sits in the schedule but is not finished yet: the
    # calendar is still mutable, so the snapshot may legitimately change.
    service, repository, commits, loads, _published = _retention_service(
        tmp_path,
        dropped_games={2040137: (2, 0)},
        retained_rows=[],
    )
    collected = service._collect_season_schedule()
    collected.schedule_by_id[2040137]["status"] = 1

    result = service.sync_schedule()

    assert result.status == "failed"
    assert len(commits) == 1
    assert loads == []
    assert "published snapshot cannot shrink" in result.errors[0]


@pytest.mark.unit
def test_schedule_incident_retention_retries_at_most_once(tmp_path):
    service, repository, commits, loads, published_batch = _retention_service(
        tmp_path,
        dropped_games={2040137: (2, 0)},
        retained_rows=[
            {
                "entity_key": "2040137:incidents[0]",
                "league": "INT-World Cup",
                "season": "2026",
                "game_id": 2040137,
            }
        ],
        raise_twice=True,
    )

    result = service.sync_schedule()

    assert result.status == "failed"
    assert len(commits) == 2
    assert len(loads) == 1
    assert result.metadata["incidents_shrink_retained"]["game_ids"] == [2040137]
    assert "published snapshot cannot shrink" in result.errors[0]


@pytest.mark.parametrize(
    ("attempt_no", "delay_hours"),
    [(1, 3), (2, 6), (3, 6), (7, 6)],
)
def test_current_lane_match_retry_backoff_caps_at_six_hours(
    tmp_path, attempt_no, delay_hours
):
    # A current-lane game sits inside the 24h SLA window: 12h/24h/48h backoffs
    # would skip it across the two daily runs, so its ceiling stays at 3h/6h.
    service, repository, _ = _service(tmp_path)
    candidate = replace(repository.list_match_candidates()[0], attempt_no=attempt_no)
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "origin timed out",
            kind=FailureKind.TIMEOUT,
            url="https://www.whoscored.com/Matches/123/Live",
            route=TransportRoute.DIRECT_HTTP,
            retryable=True,
        )
    )

    before = datetime.utcnow()
    result = service.sync_matches(lane="current")

    assert result.status == "retryable"
    failure = repository.failures[0]
    assert failure.attempt_no == attempt_no
    assert before + timedelta(hours=delay_hours) <= failure.retry_after
    assert failure.retry_after <= before + timedelta(hours=delay_hours, seconds=2)


@pytest.mark.parametrize(
    ("attempt_no", "delay_hours"),
    [(1, 6), (2, 12), (3, 24), (4, 48)],
)
def test_history_lane_match_retry_backoff_keeps_the_long_ceiling(
    tmp_path, attempt_no, delay_hours
):
    service, repository, _ = _service(tmp_path)
    candidate = replace(repository.list_match_candidates()[0], attempt_no=attempt_no)
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "origin timed out",
            kind=FailureKind.TIMEOUT,
            url="https://www.whoscored.com/Matches/123/Live",
            route=TransportRoute.DIRECT_HTTP,
            retryable=True,
        )
    )

    before = datetime.utcnow()
    result = service.sync_matches(lane="history")

    assert result.status == "retryable"
    failure = repository.failures[0]
    assert before + timedelta(hours=delay_hours) <= failure.retry_after
    assert failure.retry_after <= before + timedelta(hours=delay_hours, seconds=2)


def test_current_lane_truncated_retry_backoff_caps_at_six_hours(tmp_path):
    service, repository, _ = _service(tmp_path, html=_match_1995702_html())
    candidate = replace(
        repository.list_match_candidates()[0],
        game_id=1995702,
        match_is_opta=False,
        attempt_no=2,
        previous_failure_code="truncated",
    )
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]
    repository.validate_match_commit = WhoScoredRepository(
        writer=MagicMock(), trino=MagicMock()
    ).validate_match_commit

    before = datetime.utcnow()
    result = service.sync_matches(lane="current")

    assert result.status == "retryable", result.as_dict()
    failure = repository.failures[0]
    assert failure.state == "retryable"
    assert before + timedelta(hours=6) <= failure.retry_after
    assert failure.retry_after <= before + timedelta(hours=6, seconds=2)


def test_structured_rate_limit_is_wired_into_example_and_airflow_environment():
    root = Path(__file__).resolve().parents[3]
    env_example = (root / ".env.example").read_text(encoding="utf-8")
    compose = (root / "compose.yaml").read_text(encoding="utf-8")

    assert "WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE=60" in env_example
    assert "WHOSCORED_SCOPE_WRITE_CHUNK_ROWS=20000" in env_example
    assert "WHOSCORED_CATALOG_REQUESTS_PER_MINUTE=60" in env_example
    assert (
        "WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE: "
        "${WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE:-60}"
    ) in compose
    assert (
        "WHOSCORED_SCOPE_WRITE_CHUNK_ROWS: ${WHOSCORED_SCOPE_WRITE_CHUNK_ROWS:-20000}"
    ) in compose
    assert (
        "WHOSCORED_CATALOG_REQUESTS_PER_MINUTE: "
        "${WHOSCORED_CATALOG_REQUESTS_PER_MINUTE:-60}"
    ) in compose


def test_discover_catalog_rejects_implausibly_small_initial_all_regions(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository()
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        minimum=2,
    )

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "failed"
    assert any("implausibly small" in error for error in result.errors)
    assert repository.persisted == []


def test_discover_catalog_automatically_bootstraps_full_history_before_initial_publication(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository()
    competition = _discovery_competition_row()
    season = _discovery_season_row()
    stage = _discovery_stage_row()
    schedule = {
        "date": datetime.combine(date.today(), datetime.min.time()),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(competition,),
        season_rows=(season,),
        stage_rows=(stage,),
        schedule_rows=(schedule,),
        minimum=1,
    )
    raw_store = WhoScoredRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=raw_store,
    )

    assert result.status == "success"
    assert result.counts["full_history"] == 1
    assert len(repository.persisted) == 1
    metadata = repository.persisted[0][1]
    assert metadata["discovery_mode"] == "full_history"
    assert len(metadata["raw_inputs"]) == 2
    descriptor = next(
        item
        for item in metadata["raw_inputs"]
        if item["target_id"].startswith("whoscored:catalog-provenance:")
    )
    audit_descriptor = next(
        item
        for item in metadata["raw_inputs"]
        if item["target_id"].startswith("whoscored:catalog-technical-audit:")
    )
    assert descriptor["input_count"] > 1
    target = RawTarget(
        source="whoscored",
        page_kind="catalog_provenance",
        target_id=descriptor["target_id"],
        canonical_url=(
            "https://www.whoscored.com/catalog/provenance/"
            f"{metadata['discovery_batch_id']}"
        ),
        source_ids={"discovery_batch_id": metadata["discovery_batch_id"]},
    )
    payload, record = raw_store.load_bytes(target)
    assert len(json.loads(payload)) == descriptor["input_count"]
    assert record.content_hash == descriptor["payload_sha256"]
    assert metadata["raw_uri"] == raw_store.object_uri(record.blob_key)
    audit_target = RawTarget(
        source="whoscored",
        page_kind="catalog_technical_audit",
        target_id=audit_descriptor["target_id"],
        canonical_url=(
            "https://www.whoscored.com/catalog/technical-audit/"
            f"{metadata['discovery_batch_id']}"
        ),
        source_ids={"discovery_batch_id": metadata["discovery_batch_id"]},
    )
    audit_payload, audit_record = raw_store.load_bytes(audit_target)
    audit = json.loads(audit_payload)
    assert audit["source_snapshot_sha256"] == audit_descriptor["source_snapshot_sha256"]
    assert audit["candidate_count"] == 0
    assert audit["unresolved_candidate_count"] == 0
    assert audit_record.content_hash == audit_descriptor["payload_sha256"]
    assert (
        result.metadata["technical_exclusion_audit_uri"] == audit_descriptor["raw_uri"]
    )


def test_explicit_full_history_rebuilds_from_pre_lineage_v8_without_a_parent(
    tmp_path, monkeypatch
):
    competition = _discovery_competition_row()
    competition.update(
        {
            "source_sex": 1,
            "eligibility": "included",
            "classification_reason": "source_sex_male_no_youth_marker",
        }
    )
    season = _discovery_season_row()
    season.update(
        {
            "is_active": True,
            "eligibility": "included",
            "classification_reason": "parent:source_sex_male_no_youth_marker",
        }
    )
    stage = _discovery_stage_row()
    stage.update(
        {
            "eligibility": "included",
            "classification_reason": "parent:source_sex_male_no_youth_marker",
        }
    )
    previous = WhoScoredCatalog.from_rows(
        {
            "competitions": (competition,),
            "seasons": (season,),
            "stages": (stage,),
        }
    )
    pre_lineage_generation = {
        "catalog_batch_id": "wsc2-pre-lineage-v8",
        "catalog_payload_sha256": catalog_payload_sha256(previous.to_rows()),
        "catalog_raw_provenance_sha256": "",
        "catalog_as_of_date": None,
    }
    schedule = {
        "date": datetime(2026, 7, 11, 19),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(competition,),
        season_rows=(season,),
        stage_rows=(stage,),
        schedule_rows=(schedule,),
        minimum=1,
    )

    full_repository = _CatalogRepository(
        previous=previous, previous_generation=pre_lineage_generation
    )
    full = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=full_repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert full.status == "success", full.as_dict()
    full_metadata = full_repository.persisted[0][1]
    assert full_metadata["discovery_mode"] == "full_history"
    assert full_metadata["parent_catalog_batch_id"] is None
    assert full_metadata["parent_catalog_payload_sha256"] is None
    assert full_metadata["parent_catalog_raw_provenance_sha256"] is None

    incremental_repository = _CatalogRepository(
        previous=previous, previous_generation=pre_lineage_generation
    )
    incremental = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=incremental_repository,
        transport=_CatalogTransport(),
        raw_store=object(),
    )
    assert incremental.status == "failed"
    assert any(
        "parent generation is incomplete" in error for error in incremental.errors
    )
    assert incremental_repository.persisted == []


def test_discovery_persists_unresolved_technical_audit_and_blocks_publication(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository()
    competition = _discovery_competition_row()
    season = _discovery_season_row()
    stage = _discovery_stage_row()
    schedule = {
        "date": datetime.combine(date.today(), datetime.min.time()),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(competition,),
        season_rows=(season,),
        stage_rows=(stage,),
        schedule_rows=(schedule,),
        minimum=1,
    )

    def unresolved_audit(_rows, *, source_snapshot_sha256):
        return {
            "schema_version": 1,
            "audit_type": "whoscored_technical_exclusion_audit",
            "source_snapshot_sha256": source_snapshot_sha256,
            "classifier_version": "senior-men-v3",
            "technical_override_registry": [],
            "candidate_count": 1,
            "unresolved_candidate_count": 1,
            "candidates": [
                {
                    "candidate_type": "normalized_name_within_region",
                    "candidate_key": "247:world cup",
                    "source_tournament_ids": [36, 999],
                    "competition_ids": ["INT-World Cup", "WS-247-999"],
                    "technical_override_ids": [],
                    "canonical_tournament_ids": [36, 999],
                    "review_disposition": "requires_versioned_source_id_review",
                }
            ],
        }

    monkeypatch.setattr(
        "scrapers.whoscored.service.build_technical_exclusion_audit",
        unresolved_audit,
    )
    raw_store = WhoScoredRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=raw_store,
        full_history=True,
    )

    assert result.status == "failed"
    assert repository.persisted == []
    assert result.counts["unresolved_technical_duplicate_candidates"] == 1
    assert any(
        "unreviewed technical duplicate candidates" in error for error in result.errors
    )
    batch_id = result.metadata["catalog_batch_id"]
    target = RawTarget(
        source="whoscored",
        page_kind="catalog_technical_audit",
        target_id=f"whoscored:catalog-technical-audit:{batch_id}",
        canonical_url=(f"https://www.whoscored.com/catalog/technical-audit/{batch_id}"),
        source_ids={"discovery_batch_id": batch_id},
    )
    payload, record = raw_store.load_bytes(target)
    assert json.loads(payload)["unresolved_candidate_count"] == 1
    assert record.content_hash == result.metadata["technical_exclusion_audit_sha256"]
    assert (
        raw_store.object_uri(record.blob_key)
        == result.metadata["technical_exclusion_audit_uri"]
    )


def test_discovery_batch_identity_includes_normalized_raw_provenance(
    tmp_path, monkeypatch
):
    competition = _discovery_competition_row()
    season = _discovery_season_row()
    stage = _discovery_stage_row()
    schedule = {
        "date": datetime(2026, 7, 11, 19),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(competition,),
        season_rows=(season,),
        stage_rows=(stage,),
        schedule_rows=(schedule,),
    )
    source_revision = [b"source-revision-one"]

    def fake_fetch(self, target, **kwargs):
        content = source_revision[0]
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    monkeypatch.setattr(WhoScoredIngestService, "_fetch", fake_fetch)
    first_repository = _CatalogRepository()
    first = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=first_repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )
    stable_repository = _CatalogRepository()
    stable = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=stable_repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )
    next_day_repository = _CatalogRepository()
    next_day = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 17),
        repository=next_day_repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )
    source_revision[0] = b"source-revision-two"
    second_repository = _CatalogRepository()
    second = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=second_repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert (
        first.status == stable.status == next_day.status == second.status == "success"
    )
    first_metadata = first_repository.persisted[0][1]
    stable_metadata = stable_repository.persisted[0][1]
    next_day_metadata = next_day_repository.persisted[0][1]
    second_metadata = second_repository.persisted[0][1]
    assert first_metadata["discovery_batch_id"] == stable_metadata["discovery_batch_id"]
    assert (
        first_metadata["discovery_batch_id"] != next_day_metadata["discovery_batch_id"]
    )
    assert first_metadata["payload_sha256"] == next_day_metadata["payload_sha256"]
    assert (
        first_metadata["raw_provenance_sha256"]
        != next_day_metadata["raw_provenance_sha256"]
    )
    assert next_day.metadata["catalog_as_of_date"] == "2026-07-17"
    assert all(
        item["as_of_date"] == "2026-07-17" for item in next_day_metadata["raw_inputs"]
    )
    assert first_metadata["payload_sha256"] == second_metadata["payload_sha256"]
    assert first_metadata["discovery_batch_id"] != second_metadata["discovery_batch_id"]
    assert first_metadata["raw_inputs"] == sorted(
        first_metadata["raw_inputs"],
        key=lambda item: json.dumps(
            item,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ),
    )


def test_discover_catalog_rejects_loss_of_previously_published_tournament(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository(previous=_catalog())
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
    )

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "failed"
    assert any(
        "lost previously published tournaments" in error and "252/2" in error
        for error in result.errors
    )
    assert repository.persisted == []


def _menu_absent_previous_catalog(
    old_eligibility="included",
    old_reason="parent:source_sex_male_no_youth_marker",
):
    competition = _discovery_competition_row()
    competition.update(
        {
            "source_sex": 1,
            "eligibility": "included",
            "classification_reason": "source_sex_male_no_youth_marker",
        }
    )
    old_season = _discovery_season_row(source_season_id=8000, season_id="2022")
    old_season.update(
        {
            "source_selected": False,
            "start": "2022-11-20",
            "end": "2022-12-18",
            "eligibility": old_eligibility,
            "classification_reason": old_reason,
            "is_active": False,
        }
    )
    current_season = _discovery_season_row()
    current_season.update(
        {
            "eligibility": "included",
            "classification_reason": "parent:source_sex_male_no_youth_marker",
            "is_active": True,
        }
    )
    old_stage = _discovery_stage_row(source_season_id=8000, stage_id=600)
    old_stage.update({"season": "2022", "season_id": "2022"})
    stages = (old_stage, _discovery_stage_row())
    for stage in stages:
        stage.update(
            {
                "eligibility": "included",
                "classification_reason": "parent:source_sex_male_no_youth_marker",
            }
        )
    return WhoScoredCatalog.from_rows(
        {
            "competitions": (competition,),
            "seasons": (old_season, current_season),
            "stages": stages,
        }
    )


def _discover_with_menu_absent_season(
    monkeypatch, *, full_history=False, old_eligibility=None, old_reason=None
):
    previous = (
        _menu_absent_previous_catalog()
        if old_eligibility is None
        else _menu_absent_previous_catalog(old_eligibility, old_reason)
    )
    repository = _CatalogRepository(previous=previous)
    schedule = {
        "date": datetime(2026, 7, 11, 19),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        season_rows=(_discovery_season_row(),),
        stage_rows=(_discovery_stage_row(),),
        schedule_rows=(schedule,),
    )
    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=full_history,
    )
    return previous, repository, result


@pytest.mark.parametrize("full_history", [False, True])
@pytest.mark.parametrize(
    ("old_eligibility", "old_reason"),
    [
        ("included", "parent:source_sex_male_no_youth_marker"),
        # Explicit source_unavailable evidence must survive menu absence.
        ("source_unavailable", "season_has_no_accessible_fixture_date_evidence"),
        # Parent inheritance would rewrite this to the parent's ``included``.
        ("excluded_technical", "season_technical_exclusion"),
    ],
)
def test_discover_catalog_retains_season_absent_from_source_menu(
    monkeypatch, caplog, full_history, old_eligibility, old_reason
):
    previous, repository, result = _discover_with_menu_absent_season(
        monkeypatch,
        full_history=full_history,
        old_eligibility=old_eligibility,
        old_reason=old_reason,
    )

    assert result.status == "success", result.errors
    assert len(repository.persisted) == 1
    seasons = {
        int(row["source_season_id"]): row
        for row in repository.persisted[0][0].to_rows()["seasons"]
    }
    previous_row = next(
        row
        for row in previous.to_rows()["seasons"]
        if int(row["source_season_id"]) == 8000
    )
    retained = seasons[8000]
    assert retained["is_active"] is False
    assert retained["classification_reason"] == "source_menu_absent"
    assert previous_row["eligibility"] == old_eligibility
    assert retained["eligibility"] == old_eligibility
    assert str(retained["start"])[:10] == "2022-11-20"
    assert str(retained["end"])[:10] == "2022-12-18"
    assert (8000, 600) in {
        (int(row["source_season_id"]), int(row["stage_id"]))
        for row in repository.persisted[0][0].to_rows()["stages"]
    }
    assert any(
        record.levelname == "WARNING"
        and "source_menu_absent" in record.getMessage()
        and "INT-World Cup/8000" in record.getMessage()
        for record in caplog.records
    )


def test_discover_catalog_menu_absence_leaves_current_season_untouched(
    monkeypatch, caplog
):
    _, repository, result = _discover_with_menu_absent_season(monkeypatch)

    assert result.status == "success", result.errors
    seasons = {
        int(row["source_season_id"]): row
        for row in repository.persisted[0][0].to_rows()["seasons"]
    }
    current = seasons[9001]
    assert current["is_active"] is True
    assert current["classification_reason"] != "source_menu_absent"
    assert current["classification_reason"].startswith("parent:")
    assert not any(
        "INT-World Cup/9001" in record.getMessage() for record in caplog.records
    )


def test_full_history_discovery_rejects_loss_of_previously_published_stage(
    tmp_path, monkeypatch
):
    competition = _discovery_competition_row()
    competition.update(
        {
            "source_sex": 1,
            "eligibility": "included",
            "classification_reason": "source_sex_male_no_youth_marker",
        }
    )
    season = _discovery_season_row()
    season.update(
        {
            "eligibility": "included",
            "classification_reason": "parent:source_sex_male_no_youth_marker",
            "is_active": True,
        }
    )
    stages = (
        _discovery_stage_row(stage_id=700),
        _discovery_stage_row(stage_id=701),
    )
    previous = WhoScoredCatalog.from_rows(
        {
            "competitions": (competition,),
            "seasons": (season,),
            "stages": stages,
        }
    )
    repository = _CatalogRepository(previous=previous)
    schedule = {
        "date": datetime(2026, 7, 11, 19),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        season_rows=(_discovery_season_row(),),
        stage_rows=(stages[0],),
        schedule_rows=(schedule,),
    )

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "failed"
    assert any(
        "lost previously published stages" in error and "/701" in error
        for error in result.errors
    )
    assert repository.persisted == []


def test_discover_catalog_quarantines_active_candidate_without_fixture_date(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository()
    schedule_without_date = {
        "date": None,
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        season_rows=(_discovery_season_row(),),
        stage_rows=(_discovery_stage_row(),),
        schedule_rows=(schedule_without_date,),
    )
    captured = {}
    real_from_rows = WhoScoredCatalog.from_rows

    def capture_rows(cls, rows):
        captured.update(
            {name: tuple(dict(row) for row in values) for name, values in rows.items()}
        )
        return real_from_rows(rows)

    monkeypatch.setattr(WhoScoredCatalog, "from_rows", classmethod(capture_rows))

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "failed"
    assert any("catalog completeness" in error for error in result.errors)
    assert result.counts["quarantined_competitions"] == 0
    assert result.counts["quarantined_seasons"] == 1
    assert result.counts["quarantined_stages"] == 1
    assert result.counts["quarantined_unique_competitions"] == 1
    assert any(
        "active_candidate_has_no_fixture_date_evidence=1" in error
        and "season:active_candidate_has_no_fixture_date_evidence=1" in error
        and "INT-World Cup" in error
        for error in result.errors
    )
    assert repository.persisted == []
    assert captured["seasons"][0]["is_active"] is None
    assert captured["seasons"][0]["eligibility"] == "quarantined"
    assert (
        captured["seasons"][0]["classification_reason"]
        == "active_candidate_has_no_fixture_date_evidence"
    )
    assert captured["stages"][0]["eligibility"] == "quarantined"
    assert captured["stages"][0]["classification_reason"].startswith("season:")


def test_discover_catalog_marks_structurally_empty_calendars_source_unavailable(
    tmp_path, monkeypatch
):
    competition = _discovery_competition_row()
    competition.update(
        {
            "source_sex": None,
            "eligibility": "included",
            "classification_reason": (
                "explicit_override:audited senior men: empty source calendar"
            ),
            "override_version": "review-1",
        }
    )
    season = _discovery_season_row()
    season.update(
        {
            "eligibility": "included",
            "classification_reason": "parent:explicit_override",
        }
    )
    stage = _discovery_stage_row()
    stage.update(
        {
            "eligibility": "included",
            "classification_reason": "parent:explicit_override",
        }
    )
    repository = _CatalogRepository()
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(competition,),
        season_rows=(season,),
        stage_rows=(stage,),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_calendar_months",
        lambda *_args, **_kwargs: (),
    )

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "success", result.as_dict()
    persisted = repository.persisted[0][0]
    rows = persisted.to_rows()
    assert rows["seasons"][0]["eligibility"] == "source_unavailable"
    assert rows["seasons"][0]["classification_reason"] == "season_stage_calendars_empty"
    assert rows["stages"][0]["eligibility"] == "source_unavailable"
    assert rows["stages"][0]["classification_reason"].startswith("season:")
    assert persisted.quarantined == ()
    assert persisted.enabled_scopes() == ()


def test_discover_catalog_falls_back_from_unavailable_future_season(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository()
    older = _discovery_season_row(source_season_id=9001, season_id="2026")
    older["source_selected"] = False
    future = _discovery_season_row(source_season_id=9002, season_id="2027")
    ancient = _discovery_season_row(source_season_id=100, season_id="9900")
    ancient.update(
        {
            "season_format": "split_year",
            "source_label": "1999/2000",
            "source_selected": False,
        }
    )
    schedule = {
        "date": datetime(2026, 7, 11, 19),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        # The source dropdown is newest-first. Lexical canonical-season sorting
        # would incorrectly put 9900 between the unavailable future and 2026.
        season_rows=(future, older, ancient),
        schedule_rows=(schedule,),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_season_page",
        lambda *_args, source_season_id, **_kwargs: SimpleNamespace(
            stages=ParsedDataset(
                "stages",
                DatasetStatus.AVAILABLE,
                (
                    _discovery_stage_row(
                        source_season_id=source_season_id,
                        stage_id=700,
                    ),
                ),
            )
        ),
    )

    visited_source_seasons = []

    def fake_fetch(self, target, **kwargs):
        if target.page_kind == "season_stages":
            visited_source_seasons.append(int(target.source_ids["source_season_id"]))
        if (
            target.page_kind == "season_stages"
            and target.source_ids.get("source_season_id") == "9002"
        ):
            raise WhoScoredTransportError(
                "HTTP 403",
                kind=FailureKind.HTTP_STATUS,
                url=target.canonical_url,
                route=TransportRoute.DIRECT_HTTP,
                status_code=403,
            )
        content = b"{}"
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    monkeypatch.setattr(WhoScoredIngestService, "_fetch", fake_fetch)

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "success", result.as_dict()
    persisted = repository.persisted[0][0]
    by_source = {
        int(row["source_season_id"]): row for row in persisted.to_rows()["seasons"]
    }
    assert by_source[9002]["eligibility"] == "source_unavailable"
    assert by_source[9002]["is_active"] is False
    assert by_source[9001]["eligibility"] == "included"
    assert by_source[9001]["is_active"] is True
    assert by_source[100]["is_active"] is False
    assert visited_source_seasons[:2] == [9002, 9001]


@pytest.mark.parametrize("blocked_page_kind", ["season_stages", "stage_calendar"])
def test_discover_catalog_never_treats_cloudflare_403_as_source_unavailable(
    blocked_page_kind, monkeypatch
):
    repository = _CatalogRepository()
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        season_rows=(_discovery_season_row(),),
        stage_rows=(_discovery_stage_row(),),
        schedule_rows=(
            {
                "date": datetime(2026, 7, 11, 19),
                "region_id": 247,
                "tournament_id": 36,
                "source_sex": 1,
            },
        ),
    )

    def fake_fetch(self, target, **kwargs):
        if target.page_kind == blocked_page_kind:
            raise CloudflareChallenge(
                "Cloudflare challenge HTTP 403",
                url=target.canonical_url,
                route=TransportRoute.DIRECT_HTTP,
                status_code=403,
                source_wide=True,
            )
        content = b"{}"
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    monkeypatch.setattr(WhoScoredIngestService, "_fetch", fake_fetch)

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "failed"
    assert any("CloudflareChallenge" in error for error in result.errors)
    assert repository.persisted == []


def test_discover_catalog_uses_fixture_interval_for_long_qualification(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository()
    season = _discovery_season_row(source_season_id=9100, season_id="2527")
    season.update(
        {
            "season_format": "multi_year",
            "source_label": "2025/2027",
        }
    )
    stage = _discovery_stage_row(source_season_id=9100, stage_id=710)
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        season_rows=(season,),
        stage_rows=(stage,),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_calendar_months",
        lambda *_args, **_kwargs: (
            CalendarMonth(2025, 9),
            CalendarMonth(2027, 3),
        ),
    )

    def parse_schedule(payload, **_kwargs):
        url = payload.decode("utf-8")
        kickoff = datetime(2025, 9, 1) if "d=202509" in url else datetime(2027, 3, 1)
        return ParsedDataset(
            "schedule",
            DatasetStatus.AVAILABLE,
            (
                {
                    "date": kickoff,
                    "region_id": 247,
                    "tournament_id": 36,
                    "source_sex": 1,
                },
            ),
        )

    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_schedule_json", parse_schedule
    )
    schedule_fetches = []

    def fake_fetch(self, target, **kwargs):
        if target.page_kind == "schedule_month":
            schedule_fetches.append(target.canonical_url)
        content = target.canonical_url.encode("utf-8")
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    monkeypatch.setattr(WhoScoredIngestService, "_fetch", fake_fetch)

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "success", result.as_dict()
    persisted = repository.persisted[0][0]
    discovered = persisted.resolve_scope("INT-World Cup", "2527")
    assert discovered.is_active is True
    assert discovered.start == date(2025, 9, 1)
    assert discovered.end == date(2027, 3, 1)
    assert len(schedule_fetches) == 2


def test_discover_catalog_skips_distant_future_fixtures_for_current_edition(
    tmp_path, monkeypatch
):
    repository = _CatalogRepository()
    future = _discovery_season_row(source_season_id=9002, season_id="2027")
    current = _discovery_season_row(source_season_id=9001, season_id="2026")
    current["source_selected"] = False
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        season_rows=(future, current),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_season_page",
        lambda *_args, source_season_id, **_kwargs: SimpleNamespace(
            stages=ParsedDataset(
                "stages",
                DatasetStatus.AVAILABLE,
                (
                    _discovery_stage_row(
                        source_season_id=source_season_id,
                        stage_id=701 if source_season_id == 9002 else 700,
                    ),
                ),
            )
        ),
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_calendar_months",
        lambda html: (
            (CalendarMonth(2027, 12),)
            if "/Stages/701" in html
            else (CalendarMonth(2026, 7),)
        ),
    )

    def parse_schedule(payload, **_kwargs):
        url = payload.decode("utf-8")
        kickoff = datetime(2027, 12, 1) if "d=202712" in url else datetime(2026, 7, 11)
        return ParsedDataset(
            "schedule",
            DatasetStatus.AVAILABLE,
            (
                {
                    "date": kickoff,
                    "region_id": 247,
                    "tournament_id": 36,
                    "source_sex": 1,
                },
            ),
        )

    monkeypatch.setattr(
        "scrapers.whoscored.service.parse_schedule_json", parse_schedule
    )

    def fake_fetch(self, target, **kwargs):
        content = target.canonical_url.encode("utf-8")
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    monkeypatch.setattr(WhoScoredIngestService, "_fetch", fake_fetch)

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
        full_history=True,
    )

    assert result.status == "success", result.as_dict()
    persisted = repository.persisted[0][0]
    assert persisted.resolve_scope("INT-World Cup", "2027").is_active is False
    assert persisted.resolve_scope("INT-World Cup", "2026").is_active is True


def test_daily_discovery_preserves_unvisited_source_unavailable_season(
    tmp_path, monkeypatch
):
    competition = _discovery_competition_row()
    competition.update(
        {
            "source_sex": 1,
            "eligibility": "included",
            "classification_reason": "source_sex_male_no_youth_marker",
        }
    )
    current = _discovery_season_row(source_season_id=9001, season_id="2026")
    current.update(
        {
            "eligibility": "included",
            "classification_reason": "parent:source_sex_male_no_youth_marker",
            "is_active": True,
        }
    )
    historical = _discovery_season_row(source_season_id=8000, season_id="2022")
    historical.update(
        {
            "source_selected": False,
            "start": "2022-11-20",
            "end": "2022-12-18",
            "is_active": False,
            "eligibility": "source_unavailable",
            "classification_reason": "season_stage_page_http_404",
        }
    )
    stage = _discovery_stage_row(source_season_id=9001, stage_id=700)
    stage.update(
        {
            "eligibility": "included",
            "classification_reason": "parent:source_sex_male_no_youth_marker",
        }
    )
    historical_stage = _discovery_stage_row(source_season_id=8000, stage_id=600)
    historical_stage.update(
        {
            "season": "2022",
            "season_id": "2022",
            "eligibility": "source_unavailable",
            "classification_reason": "season:season_stage_page_http_404",
        }
    )
    previous = WhoScoredCatalog.from_rows(
        {
            "competitions": (competition,),
            "seasons": (current, historical),
            "stages": (stage, historical_stage),
        }
    )
    parent_generation = {
        "catalog_batch_id": "wsc2-exact-parent",
        "catalog_payload_sha256": catalog_payload_sha256(previous.to_rows()),
        "catalog_raw_provenance_sha256": "b" * 64,
        "catalog_as_of_date": "2026-07-15",
    }
    repository = _CatalogRepository(
        previous=previous, previous_generation=parent_generation
    )
    schedule = {
        "date": datetime(2026, 7, 11, 19),
        "region_id": 247,
        "tournament_id": 36,
        "source_sex": 1,
    }
    fresh_current = dict(current)
    fresh_current["is_active"] = None
    fresh_historical = dict(historical)
    fresh_historical.update(
        {
            "start": None,
            "end": None,
            "is_active": None,
            "eligibility": "quarantined",
            "classification_reason": "parent:source_sex_not_yet_observed",
        }
    )
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        season_rows=(fresh_current, fresh_historical),
        stage_rows=(stage,),
        schedule_rows=(schedule,),
    )

    result = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=repository,
        transport=_CatalogTransport(),
        raw_store=object(),
    )

    assert result.status == "success", result.as_dict()
    persisted = repository.persisted[0][0]
    retained = persisted.resolve_scope("INT-World Cup", "2022")
    assert retained.eligibility.value == "source_unavailable"
    assert retained.start == date(2022, 11, 20)
    assert retained.end == date(2022, 12, 18)
    carried = next(
        row for row in persisted.to_rows()["stages"] if row.get("stage_id") == 600
    )
    assert carried["source_season_id"] == 8000
    metadata = repository.persisted[0][1]
    assert metadata["parent_catalog_batch_id"] == "wsc2-exact-parent"
    assert (
        metadata["parent_catalog_payload_sha256"]
        == parent_generation["catalog_payload_sha256"]
    )
    assert (
        metadata["parent_catalog_raw_provenance_sha256"]
        == parent_generation["catalog_raw_provenance_sha256"]
    )

    alternate_parent = dict(parent_generation)
    alternate_parent["catalog_batch_id"] = "wsc2-alternate-parent"
    alternate_repository = _CatalogRepository(
        previous=previous, previous_generation=alternate_parent
    )
    alternate = WhoScoredIngestService.discover_catalog(
        as_of_date=date(2026, 7, 16),
        repository=alternate_repository,
        transport=_CatalogTransport(),
        raw_store=object(),
    )
    assert alternate.status == "success", alternate.as_dict()
    assert (
        metadata["discovery_batch_id"]
        != alternate_repository.persisted[0][1]["discovery_batch_id"]
    )


def test_ttl_cache_replays_same_day_then_refreshes_once_after_expiry(tmp_path):
    service, _, raw_store = _service(tmp_path)
    transport = _RawCacheAwareTransport(b'{"schedule":"fresh"}')
    service.transport = transport
    rate_limit_calls = []
    service._rate_limiter = SimpleNamespace(
        acquire=lambda: rate_limit_calls.append("acquired")
    )
    target = schedule_month_target(700, 2026, 7)

    first, _ = service._fetch(
        target,
        validator=lambda _response: True,
        content_type="application/json",
        cache_ttl=ACTIVE_SCHEDULE_CACHE_TTL,
    )
    second, _ = service._fetch(
        target,
        validator=lambda _response: True,
        content_type="application/json",
        cache_ttl=ACTIVE_SCHEDULE_CACHE_TTL,
    )

    assert first.route is TransportRoute.DIRECT_HTTP
    assert second.route is TransportRoute.RAW_CACHE
    assert transport.network_calls == 1
    assert rate_limit_calls == ["acquired"]

    # Append-only raw history intentionally refuses to let an older delayed
    # writer replace the current receipt. Explicitly invalidate the current
    # test fixture before installing an expired version.
    _, current_record = raw_store.load_bytes(target)
    raw_store.quarantine(
        target,
        reason="expire TTL cache test fixture",
        record=current_record,
    )
    raw_store.store_bytes(
        target,
        transport.content,
        content_type="application/json",
        fetched_at=(datetime.now(timezone.utc) - timedelta(hours=7)).isoformat(),
    )
    expired, _ = service._fetch(
        target,
        validator=lambda _response: True,
        content_type="application/json",
        cache_ttl=ACTIVE_SCHEDULE_CACHE_TTL,
    )

    assert expired.route is TransportRoute.DIRECT_HTTP
    assert transport.network_calls == 2
    assert rate_limit_calls == ["acquired", "acquired"]


def test_parsed_batch_keeps_independent_raw_objects_validators_and_warm_replay(
    tmp_path,
):
    class LockAwareRawStore:
        def __init__(self, backend, expected_locks):
            self.backend = backend
            self.expected_locks = expected_locks
            self.active_locks = 0
            self.freshness_checks = 0

        @contextmanager
        def target_lock(self, target):
            with self.backend.target_lock(target):
                self.active_locks += 1
                try:
                    yield
                finally:
                    self.active_locks -= 1

        def is_fresh(self, target, *, max_age):
            assert self.active_locks == self.expected_locks
            self.freshness_checks += 1
            return self.backend.is_fresh(target, max_age=max_age)

        def __getattr__(self, name):
            return getattr(self.backend, name)

    class BatchTransport:
        def __init__(self, bodies):
            self.raw_cache = None
            self.bodies = bodies
            self.network_urls = []

        def fetch_many(self, requests):
            responses = []
            for request in requests:
                cached = self.raw_cache.load(request.cache_key)
                if cached is None:
                    request.before_network()
                    self.network_urls.append(request.url)
                    content = self.bodies[request.url]
                    route = TransportRoute.DIRECT_FLARESOLVERR
                    wire_bytes = len(content)
                else:
                    content = cached.content
                    route = TransportRoute.RAW_CACHE
                    wire_bytes = 0
                digest = hashlib.sha256(content).hexdigest()
                response = TransportResponse(
                    url=request.url,
                    content=content,
                    status_code=200,
                    headers={"content-type": "application/json"},
                    route=route,
                    wire_bytes=wire_bytes,
                    sha256=digest,
                )
                assert request.validator(response) is True
                if cached is None:
                    self.raw_cache.store(
                        request.cache_key, CachedPayload(content), digest
                    )
                responses.append(response)
            return responses

    service, _, raw_store = _service(tmp_path)
    lock_aware_store = LockAwareRawStore(raw_store, expected_locks=2)
    service.raw_store = lock_aware_store
    bootstrap = (
        "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/9001/"
        "Stages/700/TeamStatistics"
    )
    targets = [
        RawTarget(
            source="whoscored",
            page_kind="team_stage_statistics",
            target_id=f"whoscored:batch:{index}",
            canonical_url=(
                "https://www.whoscored.com/statisticsfeed/1/getteamstatistics"
                f"?stageId=700&category={index}"
            ),
            source_ids={"stage_id": "700", "category": str(index)},
        )
        for index in range(2)
    ]
    bodies = {
        targets[0].canonical_url: b'{"value":1}',
        targets[1].canonical_url: b'{"value":2}',
    }
    specs = [
        _ParsedFetchSpec(
            target=target,
            parser=lambda response: json.loads(response.content)["value"],
            content_type="application/json",
            cache_ttl=timedelta(hours=1),
            browser_bootstrap_url=bootstrap,
        )
        for target in targets
    ]
    cold_transport = BatchTransport(bodies)
    service.transport = cold_transport
    service._rate_limiter = SimpleNamespace(acquire=lambda: True)

    cold = service._fetch_parsed_many(specs)

    assert [parsed for _, _, parsed in cold] == [1, 2]
    assert cold_transport.network_urls == [target.canonical_url for target in targets]
    assert len({uri for _, uri, _ in cold}) == 2
    assert lock_aware_store.freshness_checks == 2
    for target, expected in zip(targets, (b'{"value":1}', b'{"value":2}')):
        content, _ = raw_store.load_bytes(target)
        assert content == expected

    warm_transport = BatchTransport(bodies)
    service.transport = warm_transport
    warm = service._fetch_parsed_many(specs)

    assert [response.route for response, _, _ in warm] == [
        TransportRoute.RAW_CACHE,
        TransportRoute.RAW_CACHE,
    ]
    assert warm_transport.network_urls == []
    assert lock_aware_store.freshness_checks == 4


def test_schedule_cache_policy_ttls_only_mutable_active_targets(tmp_path, monkeypatch):
    class _FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2026, 7, 11)

    monkeypatch.setattr("scrapers.whoscored.service.date", _FixedDate)
    service, repository, _ = _service(tmp_path)
    service.catalog_season = replace(
        service.catalog_season,
        end=None,
        stage_ids=(700,),
    )
    service._source_season_id = lambda: 9001
    calls = []
    calendar_urls = []
    team_statistics_urls = []
    player_statistics_urls = []
    team_stage_feed_urls = []
    stage_html = """
    <select id="stages"><option
      value="/Regions/247/Tournaments/36/Seasons/9001/Stages/700/Fixtures/world-cup-2026">
      Group Stage</option></select>
    """
    calendar_html = """
    <script>var wsCalendar = {mask:{2026:{0:{1:1},6:{1:1},8:{1:1}}}};</script>
    """

    def fake_fetch(target, **kwargs):
        calls.append((target.page_kind, dict(target.source_ids), kwargs))
        if target.page_kind == "stage_calendar":
            calendar_urls.append(target.canonical_url)
        elif target.page_kind == "team_stage_statistics":
            team_statistics_urls.append(target.canonical_url)
        elif target.page_kind == "player_stage_statistics":
            player_statistics_urls.append(target.canonical_url)
        elif target.page_kind == "team_stage_feed":
            team_stage_feed_urls.append(target.canonical_url)
        if target.page_kind == "season_stages":
            content = stage_html.encode()
        elif target.page_kind == "stage_calendar":
            content = calendar_html.encode()
        elif target.page_kind == "team_stage_statistics":
            content = b'{"teamTableStats": []}'
        elif target.page_kind == "player_stage_statistics":
            content = b'{"playerTableStats": []}'
        elif target.page_kind == "team_stage_feed":
            content = b"[[]]"
        elif target.page_kind == "referee_stage_statistics":
            content = b"<html><body><h1>Referee Statistics</h1></body></html>"
        else:
            token = target.source_ids["month"]
            month = int(token[-2:])
            payload = {
                "tournaments": [
                    {
                        "matches": [
                            {
                                "id": 1000 + month,
                                "startTimeUtc": f"2026-{month:02d}-11T19:00:00Z",
                                "homeTeamName": "Home",
                                "awayTeamName": "Away",
                                "homeTeamId": 1,
                                "awayTeamId": 2,
                                "status": 6,
                                "matchIsOpta": True,
                                "hasPreview": True,
                                "bets": {
                                    "home": {
                                        "betName": "Home",
                                        "betId": f"bet-{month}",
                                        "offers": [
                                            {
                                                "providerId": 23,
                                                "bettingProvider": "B3",
                                                "oddsDecimal": "2.25",
                                                "oddsFractional": "5/4",
                                                "oddsUS": "+125",
                                                "clickOutUrl": "https://book.test/bet",
                                            }
                                        ],
                                    }
                                },
                            }
                        ]
                    }
                ]
            }
            content = json.dumps(payload).encode()
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, f"s3://raw/{target.target_id}"

    service._fetch = fake_fetch
    structured_batch_sizes = []

    def fetch_parsed_many(specs):
        specs = tuple(specs)
        structured_batch_sizes.append(len(specs))
        return [
            service._fetch_parsed(
                spec.target,
                parser=spec.parser,
                content_type=spec.content_type,
                allow_cache=spec.allow_cache,
                cache_ttl=spec.cache_ttl,
                browser_bootstrap_url=spec.browser_bootstrap_url,
            )
            for spec in specs
        ]

    service._fetch_parsed_many = fetch_parsed_many

    result = service.sync_schedule()

    assert result.status == "success", result.as_dict()
    assert result.committed_batches == {"scope": ["wss2-" + "a" * 64]}
    assert result.as_dict()["committed_batches"] == result.committed_batches
    assert result.metadata == {
        "source_stage_ids": [700],
        "source_stage_count": 1,
    }
    # #1474: the daily schedule no longer touches the stage-statistics feeds.
    assert structured_batch_sizes == []
    assert not team_statistics_urls
    assert not player_statistics_urls
    assert not team_stage_feed_urls
    assert result.counts == {
        "schedule": 3,
        "match_incidents": 0,
        "match_bets": 3,
        "stage_standings": 0,
        "stage_forms": 0,
        "stage_streaks": 0,
        "stage_performance": 0,
    }
    policy = {
        (kind, ids.get("month")): kwargs.get("cache_ttl") for kind, ids, kwargs in calls
    }
    # #1474: season page and calendars are re-read once a week.
    assert policy[("season_stages", None)] == WEEKLY_SCHEDULE_PAGE_CACHE_TTL
    assert policy[("stage_calendar", None)] == WEEKLY_SCHEDULE_PAGE_CACHE_TTL
    assert calendar_urls == [
        "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/9001/"
        "Stages/700/Fixtures/world-cup-2026"
    ]
    assert policy[("schedule_month", "202607")] == ACTIVE_SCHEDULE_CACHE_TTL
    assert policy[("schedule_month", "202601")] is None
    # #1474: an open month two months ahead is not re-read daily.
    assert policy[("schedule_month", "202609")] is None
    # A closed month without a postponed or moved game is read exactly once,
    # from the permanent cache (#1475 refreshes only unsettled months).
    assert [
        kwargs.get("cache_ttl")
        for kind, ids, kwargs in calls
        if kind == "schedule_month" and ids.get("month") == "202601"
    ] == [None]
    assert all(kwargs["allow_cache"] is True for _, _, kwargs in calls)

    assert len(repository.scope_snapshots) == 1
    snapshot = repository.scope_snapshots[0]
    assert set(snapshot["datasets"]) == {
        "whoscored_schedule",
        "whoscored_match_incidents",
        "whoscored_match_bets",
        "whoscored_stage_standings",
        "whoscored_stage_forms",
        "whoscored_stage_streaks",
        "whoscored_stage_performance",
    }
    assert snapshot["entity_group"] == "season"
    assert len(snapshot["datasets"]["whoscored_match_bets"]) == 3
    assert not snapshot.get("feed_states")

    calls.clear()
    # Bootstrap HTML uses its own transport/raw-cache path; isolate it here,
    # while asserting the actual xG structured request specs below.
    observed_at = "2026-07-11T12:00:00+00:00"

    def prepare_stage(**kwargs):
        return TransportResponse(
            url=kwargs["url"],
            content=b"statistics HTML",
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=15,
            sha256="b" * 64,
            observed_at=observed_at,
        ), "s3://raw/statistics"

    service._prepare_stage_statistics = prepare_stage
    original_many = service._fetch_parsed_many

    def observed_many(specs):
        return [
            (replace(response, observed_at=observed_at), uri, parsed)
            for response, uri, parsed in original_many(specs)
        ]

    service._fetch_parsed_many = observed_many
    stages = service.sync_stage_feeds()

    assert stages.status == "success", stages.as_dict()
    assert stages.committed_batches == {"scope": ["wss2-" + "a" * 64]}
    assert stages.metadata["feed_policy"] == "xg-only-v1"
    assert sum(structured_batch_sizes) == 2
    assert stages.counts == {"team_stage_stats": 0, "player_stage_stats": 0}
    assert not team_stage_feed_urls
    team_params = [
        parse_qs(urlparse(url).query, keep_blank_values=True)
        for url in team_statistics_urls
    ]
    player_params = [
        parse_qs(urlparse(url).query, keep_blank_values=True)
        for url in player_statistics_urls
    ]
    assert [p["category"] for p in team_params] == [["xg-teamstats"]]
    assert [p["category"] for p in player_params] == [["xg-stats"]]
    assert team_params[0]["sortAscending"] == ["false"]
    assert team_params[0]["incPens"] == ["true"]
    assert team_params[0]["against"] == ["false"]
    assert player_params[0]["incPens"] == ["true"]
    snapshot = repository.scope_snapshots[-1]
    assert set(snapshot["datasets"]) == {
        "whoscored_team_stage_stats",
        "whoscored_player_stage_stats",
    }
    assert snapshot["entity_group"] == "stages"
    assert snapshot["feed_policy"] == "xg-only-v1"
    assert set(snapshot["feed_states"].values()) == {"empty"}
    assert len(snapshot["feed_states"]) == 2
    assert snapshot["feed_checks"]["700"] == {
        "checked_at": observed_at,
        "final": False,
    }

    calls.clear()
    service.catalog_season = replace(service.catalog_season, end=date(2020, 1, 1))
    historical = service.sync_schedule()
    assert historical.status == "success", historical.as_dict()
    historical_stages = service.sync_stage_feeds()
    assert historical_stages.status == "success", historical_stages.as_dict()
    stage_calls = [
        kwargs
        for kind, _, kwargs in calls
        if kind in {"team_stage_statistics", "player_stage_statistics"}
    ]
    assert stage_calls and all(kwargs["allow_cache"] is False for kwargs in stage_calls)
    assert repository.scope_snapshots[-1]["feed_checks"]["700"]["final"] is True


def test_player_stage_statistics_fetches_every_declared_page(tmp_path, monkeypatch):
    monkeypatch.setenv("WHOSCORED_PLAYER_PAGINATION_TARGET_LIMIT", "1")
    service, _, _ = _service(tmp_path)
    spec = service._player_stage_statistics_spec(
        stage_id=700,
        source_season_id=9001,
        active=True,
        category="summary",
        subcategory="all",
        cache_ttl=timedelta(hours=1),
        browser_bootstrap_url=(
            "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/9001/"
            "Stages/700/TeamStatistics"
        ),
    )

    def response_for(current_page, player_id, url):
        content = json.dumps(
            {
                "playerTableStats": [
                    {"playerId": player_id, "teamId": 26, "apps": current_page}
                ],
                "paging": {
                    "currentPage": current_page,
                    "pageIndex": current_page - 1,
                    "totalPages": 2,
                    "totalResults": 2,
                    "resultsPerPage": 1,
                    "firstRecordIndex": current_page - 1,
                    "lastRecordIndex": current_page - 1,
                },
            }
        ).encode()
        return TransportResponse(
            url=url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )

    first_response = response_for(1, 11, spec.target.canonical_url)
    first_result = (first_response, "s3://raw/page-1", spec.parser(first_response))
    requested = []

    def fetch_next(specs):
        requested.extend(specs)
        next_spec = specs[0]
        next_response = response_for(2, 12, next_spec.target.canonical_url)
        return [(next_response, "s3://raw/page-2", next_spec.parser(next_response))]

    service._fetch_parsed_many = fetch_next
    completed, additional_raw = service._complete_player_statistics_pages(
        [spec], [first_result]
    )

    assert len(requested) == 1
    params = parse_qs(urlparse(requested[0].target.canonical_url).query)
    assert params["page"] == ["2"]
    assert requested[0].target.target_id.endswith(":page:2")
    parsed = completed[0][2]
    assert isinstance(parsed, ParsedDataset)
    assert {row["player_id"] for row in parsed.rows} == {11, 12}
    assert len(additional_raw) == 1
    assert additional_raw[0][1] == "s3://raw/page-2"


def test_exact_zero_profile_candidates_perform_no_source_fetch(tmp_path):
    service, _, _ = _service(tmp_path)

    def unexpected_fetch(*_args, **_kwargs):
        raise AssertionError("zero exact profile candidates must not fetch a source")

    service._fetch = unexpected_fetch
    result = service.sync_profiles(
        limit=0,
        candidate_scopes=["INT-World Cup=2026"],
        player_ids=[],
    )

    assert result.attempted == 0
    assert result.succeeded == 0
    assert result.committed_batches == {
        "profile": [],
        "profile_not_available": [],
    }


def test_player_stage_pagination_fetches_in_bounded_batches(tmp_path):
    service, _, _ = _service(tmp_path)
    spec = service._player_stage_statistics_spec(
        stage_id=700,
        source_season_id=9001,
        active=True,
        category="summary",
        subcategory="all",
        cache_ttl=None,
        browser_bootstrap_url=(
            "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/9001/"
            "Stages/700/TeamStatistics"
        ),
    )

    def page(number):
        return PlayerStageStatisticsPage(
            page_number=number,
            page_index=None,
            total_pages=10,
            total_results=10,
            results_per_page=1,
            first_record_index=number - 1,
            last_record_index=number - 1,
            index_base=0,
            records=({"playerId": number, "teamId": 26, "apps": 1},),
        )

    first_response = TransportResponse(
        url=spec.target.canonical_url,
        content=b"page-1",
        status_code=200,
        headers={},
        route=TransportRoute.DIRECT_HTTP,
        wire_bytes=6,
        sha256=hashlib.sha256(b"page-1").hexdigest(),
    )
    batch_sizes = []

    def fetch_next(specs):
        batch_sizes.append(len(specs))
        results = []
        for next_spec in specs:
            number = int(next_spec.target.source_ids["page"])
            content = f"page-{number}".encode()
            response = TransportResponse(
                url=next_spec.target.canonical_url,
                content=content,
                status_code=200,
                headers={},
                route=TransportRoute.DIRECT_HTTP,
                wire_bytes=len(content),
                sha256=hashlib.sha256(content).hexdigest(),
            )
            results.append((response, f"s3://raw/page-{number}", page(number)))
        return results

    service._fetch_parsed_many = fetch_next
    completed, additional_raw = service._complete_player_statistics_pages(
        [spec], [(first_response, "s3://raw/page-1", page(1))]
    )

    assert batch_sizes == [8, 1]
    assert len(additional_raw) == 9
    assert {row["player_id"] for row in completed[0][2].rows} == set(range(1, 11))


def test_source_season_discovery_uses_ttl_only_for_active_scope(tmp_path, monkeypatch):
    class _FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2026, 7, 11)

    monkeypatch.setattr("scrapers.whoscored.service.date", _FixedDate)
    service, _, _ = _service(tmp_path)
    calls = []
    html = """
    <select id="seasons"><option
      value="/Regions/247/Tournaments/36/Seasons/9001">2026</option></select>
    """

    def fake_fetch(target, **kwargs):
        calls.append(kwargs)
        content = html.encode()
        response = TransportResponse(
            url=target.canonical_url,
            content=content,
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        assert kwargs["validator"](response) is True
        return response, "s3://raw/tournament"

    service._fetch = fake_fetch
    assert service._source_season_id() == 9001
    assert calls[-1]["cache_ttl"] == ACTIVE_SCHEDULE_CACHE_TTL

    service.catalog_season = replace(service.catalog_season, end=date(2020, 1, 1))
    assert service._source_season_id() == 9001
    assert calls[-1]["cache_ttl"] is None


def test_match_sync_commits_source_id_and_raw_before_manifest(tmp_path):
    service, repository, raw_store = _service(tmp_path)

    result = service.sync_matches()

    assert result.status == "success", result.as_dict()
    assert result.committed_batches == {
        "match": [repository.commits[0].batch_id],
        "match_not_available": [],
    }
    assert result.counts == {
        "matches": 1,
        "events": 1,
        "lineups": 2,
        "substitutions": 0,
        "formations": 0,
        "team_match_stats": 0,
        "player_match_stats": 2,
    }
    assert not result.errors
    commit = repository.commits[0]
    assert commit.events[0]["source_event_id"] == 9_000_101
    assert commit.events[0]["team_event_id"] == 101
    assert commit.lineups_available is True
    assert commit.paid_bytes == 0
    assert raw_store.has(match_page_target(123))


def test_historical_match_replay_uses_stale_raw_without_network(tmp_path, monkeypatch):
    service, repository, raw_store = _service(tmp_path)
    raw_store.store_bytes(
        match_page_target(123),
        _match_html().encode(),
        content_type="text/html",
    )
    monkeypatch.setattr(raw_store, "is_fresh", lambda *_args, **_kwargs: False)
    transport = _RawCacheAwareTransport(b"must not reach the network")
    service.transport = transport

    result = service.sync_matches(force_replay=True, historical_replay=True)

    assert result.status == "success", result.as_dict()
    assert transport.network_calls == 0
    assert repository.commits[0].transport_mode == "raw_cache"


def test_parser_drift_is_fatal_and_manifested_without_commit(tmp_path):
    service, repository, raw_store = _service(tmp_path)
    service.transport = _RawPersistingContentFailureTransport(
        b"<html><body>layout changed</body></html>"
    )

    result = service.sync_matches()

    assert result.status == "failed"
    assert repository.commits == []
    assert result.terminal == []
    assert result.errors
    failure = repository.failures[0]
    assert failure.state == "parse_failed"
    assert (
        failure.payload_sha256
        == hashlib.sha256(b"<html><body>layout changed</body></html>").hexdigest()
    )
    assert failure.raw_uri
    assert raw_store.has(match_page_target(123))


def test_non_opta_match_without_matchcentre_is_explicitly_unavailable(tmp_path):
    service, repository, raw_store = _service(tmp_path)
    repository.list_match_candidates = lambda *_args, **_kwargs: [
        MatchCandidate(
            game_id=123,
            league="INT-World Cup",
            season="2026",
            game="Home-Away",
            kickoff=datetime(2026, 6, 12),
            status=6,
            match_is_opta=False,
        )
    ]
    service.transport = _RawPersistingContentFailureTransport(
        b"""
        <html><head><title>Home 1-0 Away - League 2026 Live</title></head>
        <body>
        <script>require.config.params['matchheader'] = {
          input: [1, 2, 'Home', 'Away'], matchId: 123
        };</script>
        <script>require.config.params[\"args\"] = {
          matchId: 123, initialMatchDataForScrappers: [[[1, 2]]]
        };</script>
        </body></html>
        """
    )

    result = service.sync_matches()

    assert result.status == "success", result.as_dict()
    assert repository.commits == []
    assert result.errors == []
    assert result.retryable == []
    assert result.terminal == []
    assert result.succeeded == 1
    assert len(result.committed_batches["match_not_available"]) == 1
    assert result.attempted_snapshots["match"]["count"] == 1
    assert len(repository.failures) == 1
    assert repository.failures[0].state == "not_available"
    assert repository.failures[0].failure_code == "source_not_available"
    assert raw_store.has(match_page_target(123))


def test_sync_matches_reports_the_unfetched_daily_backlog(tmp_path):
    service, repository, raw_store = _service(tmp_path)
    # One returned candidate out of an exact backlog of 5 -> 4 left un-fetched.
    repository.list_match_candidates = lambda *_args, **_kwargs: [
        MatchCandidate(
            game_id=123,
            league="INT-World Cup",
            season="2026",
            game="Home-Away",
            kickoff=datetime(2026, 6, 12),
            status=6,
            match_is_opta=False,
            exact_candidate_count=5,
        )
    ]
    service.transport = _RawPersistingContentFailureTransport(
        b"""
        <html><head><title>Home 1-0 Away - League 2026 Live</title></head>
        <body>
        <script>require.config.params['matchheader'] = {
          input: [1, 2, 'Home', 'Away'], matchId: 123
        };</script>
        <script>require.config.params[\"args\"] = {
          matchId: 123, initialMatchDataForScrappers: [[[1, 2]]]
        };</script>
        </body></html>
        """
    )

    result = service.sync_matches()

    assert result.attempted_snapshots["match"]["count"] == 1
    assert result.metadata["match_candidates"] == {
        "schema_version": 1,
        "count": 5,
        "attempted": 1,
        "remaining": 4,
    }


def test_sync_matches_reports_zero_backlog_when_no_matches_are_due(tmp_path):
    service, repository, _ = _service(tmp_path)
    # The common steady-state case: a scope with no due matches.
    repository.list_match_candidates = lambda *_args, **_kwargs: []

    result = service.sync_matches()

    assert result.status == "success"
    assert result.attempted == 0
    assert result.metadata["match_candidates"] == {
        "schema_version": 1,
        "count": 0,
        "attempted": 0,
        "remaining": 0,
    }


def test_match_not_available_rejects_a_foreign_valid_outcome_id(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.list_match_candidates = lambda *_args, **_kwargs: [
        MatchCandidate(
            game_id=123,
            league="INT-World Cup",
            season="2026",
            game="Home-Away",
            kickoff=datetime(2026, 6, 12),
            status=6,
            match_is_opta=False,
        )
    ]
    service.transport = _RawPersistingContentFailureTransport(
        b"""
        <title>Home 1-0 Away - League 2026 Live</title>
        <script>require.config.params['matchheader'] = {
          input: [1, 2, 'Home', 'Away'], matchId: 123
        };</script>
        <script>require.config.params["args"] = {
          matchId: 123, initialMatchDataForScrappers: [[[1, 2]]]
        };</script>
        """
    )
    original = repository.build_failure_row

    def foreign(failure):
        row, _batch_id = original(failure)
        return row, "wsna2-v3-" + "f" * 64

    repository.build_failure_row = foreign

    result = service.sync_matches()

    assert result.status == "failed"
    assert result.succeeded == 0
    assert result.committed_batches["match_not_available"] == []


def test_present_but_unsupported_matchcentre_is_parse_failed(tmp_path):
    service, repository, raw_store = _service(tmp_path)
    repository.list_match_candidates = lambda *_args, **_kwargs: [
        MatchCandidate(
            game_id=123,
            league="INT-World Cup",
            season="2026",
            game="Home-Away",
            kickoff=datetime(2026, 6, 12),
            status=6,
            match_is_opta=False,
        )
    ]
    service.transport = _RawPersistingContentFailureTransport(
        b"""
        <script>require.config.params['matchheader'] = {
          input: [1, 2, 'Home', 'Away'], matchId: 123
        };</script>
        <script>require.config.params["args"] = {
          matchId: 123,
          matchCentreData: JSON.parse('{"events":[]}'),
          initialMatchDataForScrappers: [[[1, 2]]]
        };</script>
        """
    )

    result = service.sync_matches()

    assert result.status == "failed"
    assert repository.commits == []
    assert len(repository.failures) == 1
    assert repository.failures[0].state == "parse_failed"
    assert repository.failures[0].failure_code == "content"
    assert raw_store.has(match_page_target(123))


def _match_1995702_html() -> str:
    fixture = (
        Path(__file__).resolve().parents[2]
        / "fixtures"
        / "whoscored"
        / "match-1995702.raw.gz"
    )
    with gzip.open(fixture, "rt", encoding="utf-8") as handle:
        return handle.read()


@pytest.mark.parametrize(
    ("previous_failure_code", "attempt_no", "state", "has_retry_after"),
    [
        (None, 1, "retryable", True),
        ("truncated", 2, "retryable", True),
        ("truncated", 3, "terminal", False),
        # After retryable/browser attempt 5 the streak continues (attempt 6),
        # but only consecutive truncations count toward the cap of 3.
        ("browser", 6, "retryable", True),
        # Alternating browser/truncated failures still stop at the daily
        # retry ceiling: the 8th attempt is terminal.
        ("browser", 7, "retryable", True),
        ("browser", 8, "terminal", False),
    ],
)
def test_truncated_final_match_is_retried_then_terminal(
    tmp_path, previous_failure_code, attempt_no, state, has_retry_after
):
    # #1484: the real truncated page of game 1995702 (events end at 49' of a
    # declared 95') with the schedule's is_opta=False goes through the real
    # repository gate instead of being committed as a success.
    service, repository, raw_store = _service(tmp_path, html=_match_1995702_html())
    candidate = replace(
        repository.list_match_candidates()[0],
        game_id=1995702,
        match_is_opta=False,
        attempt_no=attempt_no,
        previous_failure_code=previous_failure_code,
    )
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]
    repository.validate_match_commit = WhoScoredRepository(
        writer=MagicMock(), trino=MagicMock()
    ).validate_match_commit

    result = service.sync_matches()

    # Published bronze rows stay untouched: only the journal gets a row.
    assert repository.commits == []
    assert len(repository.failures) == 1
    failure = repository.failures[0]
    assert failure.state == state
    assert failure.failure_code == "truncated"
    assert failure.attempt_no == attempt_no
    assert (failure.retry_after is not None) is has_retry_after
    assert "incomplete final Opta events" in failure.error
    assert failure.raw_uri
    assert raw_store.has(match_page_target(1995702))
    assert not result.errors
    if state == "retryable":
        assert result.status == "retryable"
        assert result.retryable == ["1995702"]
    else:
        assert result.terminal == ["1995702"]


@pytest.mark.parametrize("historical_replay", [False, True])
@pytest.mark.parametrize(
    ("previous_failure_code", "network_calls"), [("truncated", 1), (None, 0)]
)
def test_only_a_truncated_retry_bypasses_the_fresh_raw_cache(
    tmp_path, historical_replay, previous_failure_code, network_calls
):
    service, repository, raw_store = _service(tmp_path)
    raw_store.store_bytes(
        match_page_target(123),
        _match_html().encode(),
        content_type="text/html",
    )
    candidate = replace(
        repository.list_match_candidates()[0],
        previous_failure_code=previous_failure_code,
    )
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]
    transport = _RawCacheAwareTransport(_match_html().encode())
    service.transport = transport

    result = service.sync_matches(historical_replay=historical_replay)

    assert result.status == "success", result.as_dict()
    assert transport.network_calls == network_calls
    assert repository.commits[0].transport_mode == (
        "direct_http" if network_calls else "raw_cache"
    )


def test_match_task_budget_is_backed_off_not_permanently_blacklisted(tmp_path):
    service, repository, _ = _service(tmp_path)
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "response byte limit reached",
            kind=FailureKind.BUDGET,
            url="https://www.whoscored.com/Matches/123/Live",
            route=TransportRoute.DIRECT_HTTP,
            retryable=False,
        )
    )

    result = service.sync_matches()

    assert result.status == "retryable"
    assert result.retryable == ["123"]
    assert result.terminal == []
    assert repository.failures[0].state == "retryable"
    assert repository.failures[0].failure_code == "budget"


@pytest.mark.parametrize(
    ("attempt_no", "delay_hours"),
    [(1, 6), (2, 12), (3, 24), (4, 48), (7, 48)],
)
def test_match_retry_backoff_increases_and_caps(tmp_path, attempt_no, delay_hours):
    service, repository, _ = _service(tmp_path)
    candidate = replace(repository.list_match_candidates()[0], attempt_no=attempt_no)
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "origin timed out",
            kind=FailureKind.TIMEOUT,
            url="https://www.whoscored.com/Matches/123/Live",
            route=TransportRoute.DIRECT_HTTP,
            retryable=True,
        )
    )

    before = datetime.utcnow()
    result = service.sync_matches()

    assert result.status == "retryable"
    failure = repository.failures[0]
    assert failure.attempt_no == attempt_no
    assert before + timedelta(hours=delay_hours) <= failure.retry_after
    assert failure.retry_after <= before + timedelta(hours=delay_hours, seconds=2)


def test_match_success_after_retry_carries_attempt_into_manifest_commit(tmp_path):
    service, repository, _ = _service(tmp_path)
    candidate = replace(repository.list_match_candidates()[0], attempt_no=3)
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]

    result = service.sync_matches()

    assert result.status == "success", result.as_dict()
    assert repository.commits[0].attempt_no == 3


def test_match_terminal_failure_keeps_attempt_and_has_no_retry_deadline(tmp_path):
    service, repository, _ = _service(tmp_path)
    candidate = replace(repository.list_match_candidates()[0], attempt_no=4)
    repository.list_match_candidates = lambda *_args, **_kwargs: [candidate]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "origin rejected request",
            kind=FailureKind.HTTP_STATUS,
            url="https://www.whoscored.com/Matches/123/Live",
            route=TransportRoute.DIRECT_HTTP,
            status_code=403,
            retryable=False,
        )
    )

    result = service.sync_matches()

    assert result.status == "success"
    assert result.terminal == ["123"]
    failure = repository.failures[0]
    assert failure.state == "terminal"
    assert failure.attempt_no == 4
    assert failure.retry_after is None


class _PartlyFailingTransport:
    """Serve the match page for game 123; fail every other game."""

    def __init__(self, delegate):
        self.delegate = delegate

    def __getattr__(self, name):
        return getattr(self.delegate, name)

    @property
    def raw_cache(self):
        return self.delegate.raw_cache

    @raw_cache.setter
    def raw_cache(self, value):
        self.delegate.raw_cache = value

    def fetch(self, url, **kwargs):
        if "/Matches/123/" in url:
            return self.delegate.fetch(url, **kwargs)
        raise WhoScoredTransportError(
            "origin rejected request",
            kind=FailureKind.HTTP_STATUS,
            url=url,
            route=TransportRoute.DIRECT_HTTP,
            status_code=403,
            retryable=False,
        )


def _candidates(repository, game_ids):
    template = repository.list_match_candidates()[0]
    return [replace(template, game_id=game_id) for game_id in game_ids]


def test_match_failures_are_written_in_one_append_after_commit(tmp_path):
    service, repository, _ = _service(tmp_path)
    candidates = _candidates(repository, (201, 202, 203))
    repository.list_match_candidates = lambda *_args, **_kwargs: candidates
    service.transport = _PartlyFailingTransport(service.transport)

    result = service.sync_matches()

    assert len(repository.failure_writes) == 1
    assert [failure.game_id for failure in repository.failure_writes[0]] == [
        201,
        202,
        203,
    ]
    assert result.terminal == ["201", "202", "203"]


def test_match_failures_are_written_even_when_match_commit_fails(tmp_path):
    service, repository, _ = _service(tmp_path)
    candidates = _candidates(repository, (123, 201, 202))
    repository.list_match_candidates = lambda *_args, **_kwargs: candidates
    service.transport = _PartlyFailingTransport(service.transport)
    order = []

    def failing_commit(commits):
        order.append(("commit", [commit.game_id for commit in commits]))
        raise RuntimeError("iceberg unavailable")

    original_write = repository.write_failure_rows

    def write_failure_rows(rows):
        order.append(("failures", [row.game_id for row in rows]))
        original_write(rows)

    repository.commit_matches = failing_commit
    repository.write_failure_rows = write_failure_rows

    result = service.sync_matches()

    assert order == [("commit", [123]), ("failures", [201, 202])], result.errors
    assert result.terminal == ["201", "202"]
    assert result.committed_batches["match"] == []
    assert any("iceberg unavailable" in error for error in result.errors)


def test_match_failure_manifest_error_is_visible_without_aborting_result(tmp_path):
    service, repository, _ = _service(tmp_path)
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "cache unavailable",
            kind=FailureKind.CACHE,
            url="https://www.whoscored.com/Matches/123/Live",
            route=TransportRoute.RAW_CACHE,
            retryable=False,
        )
    )

    def fail_manifest(_rows):
        raise RuntimeError("manifest sink unavailable")

    repository.write_failure_rows = fail_manifest

    result = service.sync_matches()

    assert result.status == "failed"
    assert result.retryable == []
    assert any("failure manifest" in error for error in result.errors)
    assert any("manifest sink unavailable" in error for error in result.errors)


def test_preview_sync_commits_raw_first_batch(tmp_path):
    service, repository, raw_store = _service(tmp_path, html=_preview_html())
    repository.preview_candidates = [
        {
            "game_id": 456,
            "game": "Home-Away",
            "date": datetime(2026, 7, 11, 12),
            "home_team": "Home",
            "away_team": "Away",
            "attempt_no": 1,
            "force_refresh": False,
        }
    ]

    result = service.sync_previews(limit=10)

    assert result.status == "success", result.as_dict()
    assert result.committed_batches == {
        "preview": [repository.preview_commits[0].batch_id],
        "preview_not_available": [],
    }
    assert result.counts == {
        "missing_players": 1,
        "preview_lineups": 0,
        "preview_sections": 2,
    }
    assert service.transport.cache_load_allowed == [True]
    commit = repository.preview_commits[0]
    assert commit.missing_players[0]["player_id"] == 10
    assert commit.attempt_no == 1
    assert commit.paid_bytes == 0
    assert raw_store.has(preview_page_target(456))


def test_preview_sync_publishes_candidates_as_one_repository_chunk(tmp_path):
    service, repository, _ = _service(tmp_path, html=_preview_html())
    repository.preview_candidates = [
        {
            "game_id": game_id,
            "game": "Home-Away",
            "date": datetime(2026, 7, 11, 12),
            "home_team": "Home",
            "away_team": "Away",
            "attempt_no": 1,
            "force_refresh": False,
        }
        for game_id in (456, 457)
    ]

    result = service.sync_previews(limit=10)

    assert result.status == "success", result.as_dict()
    assert result.succeeded == 2
    assert len(repository.preview_commit_batches) == 1
    assert [commit.game_id for commit in repository.preview_commit_batches[0]] == [
        456,
        457,
    ]


def test_preview_without_source_structures_fails_without_publishing(tmp_path):
    service, repository, _ = _service(
        tmp_path, html="<html><body><h1>Preview</h1></body></html>"
    )
    repository.preview_candidates = [
        {
            "game_id": 457,
            "game": "Home-Away",
            "date": datetime(2026, 7, 11, 12),
            "home_team": "Home",
            "away_team": "Away",
            "attempt_no": 1,
            "force_refresh": True,
        }
    ]

    result = service.sync_previews()

    assert result.status == "failed"
    assert result.succeeded == 0
    assert repository.preview_commits == []
    assert repository.preview_failures[0].state == "parse_failed"
    assert service.transport.cache_load_allowed == [False]


def test_preview_transport_failure_is_backed_off_and_manifested(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.preview_candidates = [
        {
            "game_id": 458,
            "game": "Home-Away",
            "date": datetime(2026, 7, 11, 12),
            "home_team": "Home",
            "away_team": "Away",
            "attempt_no": 2,
            "force_refresh": False,
        }
    ]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "origin timed out",
            kind=FailureKind.TIMEOUT,
            url="https://www.whoscored.com/Matches/458/Preview",
            route=TransportRoute.DIRECT_HTTP,
            retryable=True,
        )
    )

    before = datetime.utcnow()
    result = service.sync_previews()

    assert result.status == "retryable"
    assert result.retryable == ["458"]
    failure = repository.preview_failures[0]
    assert failure.state == "retryable"
    assert failure.attempt_no == 2
    assert before + timedelta(hours=11, minutes=59) < failure.retry_after
    assert failure.retry_after <= before + timedelta(hours=12, seconds=2)


def test_preview_404_is_proven_not_available(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.preview_candidates = [
        {
            "game_id": 404,
            "game": "Home-Away",
            "date": datetime(2026, 7, 11, 12),
            "home_team": "Home",
            "away_team": "Away",
            "attempt_no": 1,
            "force_refresh": False,
        }
    ]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "HTTP 404",
            kind=FailureKind.HTTP_STATUS,
            url="https://www.whoscored.com/Matches/404/Preview",
            route=TransportRoute.DIRECT_HTTP,
            status_code=404,
            retryable=False,
        )
    )

    result = service.sync_previews()

    assert result.status == "success"
    assert result.succeeded == 1
    assert result.counts["not_available"] == 1
    assert result.retryable == []
    assert result.terminal == []
    assert repository.preview_failures[0].state == "not_available"
    assert len(result.committed_batches["preview_not_available"]) == 1
    assert result.attempted_snapshots["preview"]["count"] == 1


def test_preview_not_available_rejects_a_foreign_valid_outcome_id(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.preview_candidates = [
        {
            "game_id": 404,
            "game": "Home-Away",
            "date": datetime(2026, 7, 11, 12),
            "home_team": "Home",
            "away_team": "Away",
            "attempt_no": 1,
            "force_refresh": False,
        }
    ]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "HTTP 404",
            kind=FailureKind.HTTP_STATUS,
            url="https://www.whoscored.com/Matches/404/Preview",
            route=TransportRoute.DIRECT_HTTP,
            status_code=404,
            retryable=False,
        )
    )
    original = repository.record_preview_failure

    def foreign(failure):
        original(failure)
        return "wspna2-v3-" + "f" * 64

    repository.record_preview_failure = foreign

    result = service.sync_previews()

    assert result.status == "failed"
    assert result.succeeded == 0
    assert result.committed_batches["preview_not_available"] == []


def test_preview_retry_replays_persisted_raw_without_a_second_network_call(
    tmp_path,
):
    service, repository, raw_store = _service(tmp_path)
    content = _preview_html().encode()
    raw_store.store_bytes(preview_page_target(459), content, content_type="text/html")
    transport = _RawCacheAwareTransport(b"must not reach the network")
    service.transport = transport
    repository.preview_candidates = [
        {
            "game_id": 459,
            "game": "Home-Away",
            "date": datetime(2026, 7, 11, 12),
            "home_team": "Home",
            "away_team": "Away",
            "attempt_no": 3,
            "force_refresh": False,
        }
    ]

    result = service.sync_previews()

    assert result.status == "success", result.as_dict()
    assert transport.network_calls == 0
    commit = repository.preview_commits[0]
    assert commit.transport_mode == "raw_cache"
    assert commit.direct_bytes == 0
    assert commit.attempt_no == 3


def test_profile_retryable_transport_failure_is_manifested_with_backoff(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [42]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "origin timed out",
            kind=FailureKind.TIMEOUT,
            url="https://www.whoscored.com/Players/42/Show",
            route=TransportRoute.DIRECT_HTTP,
            retryable=True,
        )
    )

    before = datetime.utcnow()
    result = service.sync_profiles(limit=1)

    assert result.status == "retryable"
    assert result.retryable == ["42"]
    assert result.terminal == []
    assert result.errors == []
    assert result.committed_batches["profile_not_available"] == []
    assert result.attempted_snapshots["profile"]["count"] == 1
    assert repository.profile_commits == []
    failure = repository.profile_failures[0]
    assert failure["state"] == "retryable"
    assert failure["failure_code"] == "timeout"
    assert failure["transport_mode"] == "direct_http"
    assert failure["proxy_mode"] == "none"
    assert before < failure["retry_after"] <= before + timedelta(hours=24, seconds=2)


def test_profile_parser_drift_is_visible_and_raw_backed_for_next_parser(tmp_path):
    service, repository, raw_store = _service(tmp_path)
    repository.profile_candidates = [42]
    content = b"<html><body>profile layout changed</body></html>"
    service.transport = _RawPersistingContentFailureTransport(content)

    result = service.sync_profiles(limit=1)

    assert result.status == "failed"
    assert result.errors
    assert result.retryable == []
    assert result.terminal == []
    assert repository.profile_commits == []
    failure = repository.profile_failures[0]
    assert failure["state"] == "parse_failed"
    assert failure["payload_sha256"] == hashlib.sha256(content).hexdigest()
    assert failure["raw_uri"]
    assert raw_store.has(profile_page_target(42))


def test_profile_missing_participation_structure_cannot_publish_partial_success(
    tmp_path,
):
    service, repository, raw_store = _service(tmp_path)
    repository.profile_candidates = [42]
    content = b"""
        <html><body>
          <div><span class="info-label">Name:</span> Player Forty Two</div>
          <div><span class="info-label">Age:</span> 25 (01-01-2001)</div>
          <div><span class="info-label">Nationality:</span> Exampleland</div>
        </body></html>
    """
    service.transport = _RawPersistingContentFailureTransport(content)

    result = service.sync_profiles(limit=1)

    assert result.status == "failed"
    assert repository.profile_commits == []
    failure = repository.profile_failures[0]
    assert failure["state"] == "parse_failed"
    assert "participation/playerStatistics structure is absent" in failure["error"]
    assert raw_store.has(profile_page_target(42))


def test_sparse_but_identifiable_profile_is_published(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [621946]
    service.transport = _Transport(
        """
        <div><span class="info-label">Name: </span>Luiz Felipe</div>
        <div><span class="info-label">Current Team: </span>
          <a href="/Teams/1219/Show/Brazil-Internacional">Internacional</a>
        </div>
        <div><span class="info-label">Shirt Number: </span>53</div>
        <div><span class="info-label">Positions: </span>Defender</div>
        <script>var currentParticipations = [{
          tournamentId:1,seasonId:2,stageId:3,teamId:1219,
          teamName:'Internacional',position:{displayName:'DC'}
        }];</script>
        """
    )

    result = service.sync_profiles(limit=1)

    assert result.status == "success"
    assert result.committed_batches == {
        "profile": [repository.profile_commits[0].batch_id],
        "profile_not_available": [],
    }
    assert result.succeeded == 1
    assert repository.profile_failures == []
    assert repository.profile_commits[0].profile["player_id"] == 621946


def test_profile_candidates_use_one_deduplicated_union_scope_query(tmp_path):
    service, repository, _ = _service(tmp_path)

    result = service.sync_profiles(
        limit=200,
        candidate_scopes=[
            "INT-World Cup=2026",
            "ENG-Premier League=2526",
            "INT-World Cup=2026",
        ],
    )

    assert result.status == "success"
    assert result.attempted == 0
    assert result.scope == ("INT-World Cup=2026,ENG-Premier League=2526")
    requested = repository.profile_candidate_scope_requests[-1]
    assert [scope.spec for scope in requested] == [
        "INT-World Cup=2026",
        "ENG-Premier League=2526",
    ]


@pytest.mark.parametrize("player_ids, limit, error", [
    ([0, 7], 25, "sorted unique IDs"),
    ([-1, 7], 25, "sorted unique IDs"),
    ([True, 7], 25, "sorted unique IDs"),
    (["7"], 25, "sorted unique IDs"),
    ([11, 7], 25, "sorted unique IDs"),
    ([7, 7], 25, "sorted unique IDs"),
    ([7, 11], 1, "exceed the task limit"),
])
def test_explicit_profile_ids_reject_invalid_selection(tmp_path, player_ids, limit, error):
    service, repository, _ = _service(tmp_path)

    with pytest.raises(ValueError, match=error):
        service.sync_profiles(limit=limit, player_ids=player_ids)

    assert repository.profile_commits == []


def test_explicit_profile_ids_bypass_mutable_candidate_selection(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [999999]
    service.transport = _Transport(
        """
        <div><span class="info-label">Name: </span>Frozen Player</div>
        <div><span class="info-label">Current Team: </span>
          <a href="/Teams/1219/Show/Test">Test</a>
        </div>
        <div><span class="info-label">Positions: </span>Defender</div>
        <script>var currentParticipations = [{
          tournamentId:1,seasonId:2,stageId:3,teamId:1219,
          teamName:'Test',position:{displayName:'DC'}
        }];</script>
        """
    )
    candidate_queries = len(repository.profile_candidate_scope_requests)

    result = service.sync_profiles(limit=200, player_ids=[621946])

    assert result.status == "success"
    assert result.attempted == result.succeeded == 1
    assert repository.profile_commits[0].player_id == 621946
    assert len(repository.profile_candidate_scope_requests) == candidate_queries


def test_profile_404_is_proven_not_available_and_not_retried(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [404]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "HTTP 404",
            kind=FailureKind.HTTP_STATUS,
            url="https://www.whoscored.com/Players/404/Show",
            route=TransportRoute.DIRECT_HTTP,
            status_code=404,
            retryable=False,
        )
    )

    result = service.sync_profiles(limit=1)

    assert result.status == "success"
    assert result.retryable == []
    assert result.terminal == []
    assert result.succeeded == 1
    assert result.counts["not_available"] == 1
    assert result.errors == []
    assert len(result.committed_batches["profile_not_available"]) == 1
    assert result.attempted_snapshots["profile"]["count"] == 1
    failure = repository.profile_failures[0]
    assert failure["state"] == "not_available"
    assert failure["retry_after"] is None
    assert failure["http_status"] == 404
    assert failure["failure_code"] == "http_status"


def test_profile_not_available_rejects_a_foreign_valid_outcome_id(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [404]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "HTTP 404",
            kind=FailureKind.HTTP_STATUS,
            url="https://www.whoscored.com/Players/404/Show",
            route=TransportRoute.DIRECT_HTTP,
            status_code=404,
            retryable=False,
        )
    )
    original = repository.record_profile_failure

    def foreign(**failure):
        original(**failure)
        return "wsprna2-" + "f" * 64

    repository.record_profile_failure = foreign

    result = service.sync_profiles(limit=1)

    assert result.status == "failed"
    assert result.succeeded == 0
    assert result.committed_batches["profile_not_available"] == []


def test_profile_task_budget_is_backed_off_not_permanently_blacklisted(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [43]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "response byte limit reached",
            kind=FailureKind.BUDGET,
            url="https://www.whoscored.com/Players/43/Show",
            route=TransportRoute.DIRECT_HTTP,
            retryable=False,
        )
    )

    result = service.sync_profiles(limit=1)

    assert result.status == "retryable"
    assert result.retryable == ["43"]
    assert result.terminal == []
    assert repository.profile_failures[0]["state"] == "retryable"
    assert repository.profile_failures[0]["failure_code"] == "budget"


# --- #1476: dead residential pool -------------------------------------------


def test_proxy_unavailable_stops_matches_without_failure_rows(tmp_path):
    from scrapers.whoscored.transport import ProxyUnavailable

    service, repository, _ = _service(tmp_path)
    first = repository.list_match_candidates()[0]
    second = replace(first, game_id=124, attempt_no=3)
    third = replace(first, game_id=125)
    repository.list_match_candidates = lambda *_a, **_k: [first, second, third]
    healthy = service.transport
    calls = []

    class _DyingTransport:
        raw_cache = None
        budgets = TransportBudgets()

        def fetch(self, url, **kwargs):
            calls.append(url)
            if len(calls) == 1:
                healthy.raw_cache = self.raw_cache
                return healthy.fetch(url, **kwargs)
            raise ProxyUnavailable("pool failed twice: curl (56)")

        def get_traffic_stats(self):
            return {}

        def close(self):
            return None

    service.transport = _DyingTransport()

    with pytest.raises(ProxyUnavailable):
        service.sync_matches()

    # The match fetched before the pool died is still committed ...
    assert [commit.game_id for commit in repository.commits] == [123]
    # ... the dead-pool match gets no retryable row (attempt_no stays 3) and
    # the later candidate is never touched.
    assert repository.failures == []
    assert len(calls) == 2


def test_proxy_unavailable_escapes_discover_catalog(monkeypatch):
    from scrapers.whoscored.transport import ProxyUnavailable

    class _DeadPool(_CatalogTransport):
        def probe_egress(self):
            raise ProxyUnavailable("egress probe failed twice: HTTP 407")

    repository = _CatalogRepository()
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(_discovery_competition_row(),),
        minimum=1,
    )

    with pytest.raises(ProxyUnavailable):
        WhoScoredIngestService.discover_catalog(
            as_of_date=date(2026, 7, 16),
            repository=repository,
            transport=_DeadPool(),
            raw_store=object(),
            full_history=True,
        )
    assert repository.persisted == []


def _xg_service(tmp_path, *, final=False, stages=(700,)):
    from scrapers.whoscored.parsers import PARSER_VERSION

    service, repository, _ = _service(tmp_path)

    def published_stage_xg_counts(league, season, *, stage_ids):
        requested = set(stage_ids)
        counts = {}
        for table, category in (
            ("whoscored_team_stage_stats", "xg-teamstats"),
            ("whoscored_player_stage_stats", "xg-stats"),
        ):
            for row in getattr(repository, "stage_rows", {}).get(table, []):
                if (
                    row["stage_id"] in requested
                    and row["source_category"] == category
                ):
                    key = (row["stage_id"], category)
                    counts[key] = counts.get(key, 0) + 1
        return counts

    repository.published_stage_xg_counts = published_stage_xg_counts
    now = datetime.now(timezone.utc)
    kickoffs = (-10,) if final else (-1, 10)
    service._collect_season_schedule = lambda: SimpleNamespace(
        today=now.date(),
        active=True,
        source_season_id=9001,
        source_stage_absent=[],
        stage_rows=[{"stage_id": stage} for stage in stages],
        schedule_by_id={
            stage * 10 + i: {"stage_id": stage, "date": now + timedelta(days=offset)}
            for stage in stages
            for i, offset in enumerate(kickoffs)
        },
        raw_uris=["s3://raw/season"],
        payload_hashes=["a" * 64],
    )
    prepared, fetched = [], []

    def response(stage, observed=None):
        return TransportResponse(
            url=f"https://www.whoscored.com/Stages/{stage}/TeamStatistics",
            content=b"data",
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            wire_bytes=4,
            sha256="b" * 64,
            observed_at=(observed or now).isoformat(),
        )

    def prepare(**kwargs):
        prepared.append(kwargs)
        return response(kwargs["stage_id"]), f"s3://raw/html-{kwargs['stage_id']}"

    def many(specs):
        fetched.extend(specs)
        result = []
        for spec in specs:
            stage = int(spec.target.source_ids["stage_id"])
            category = spec.target.source_ids["category"]
            row = {
                "stage_id": stage,
                "source_category": category,
                "statistic": "xG",
                "value": 1.0,
            }
            result.append(
                (
                    response(stage),
                    f"s3://raw/{stage}-{category}",
                    ParsedDataset("stage", DatasetStatus.AVAILABLE, (row,)),
                )
            )
        return result

    service._prepare_stage_statistics = prepare
    service._fetch_parsed_many = many
    return service, repository, now, prepared, fetched, response, PARSER_VERSION


def _xg_previous(
    repository,
    now,
    parser_version,
    *,
    stages=(700,),
    final=False,
    negative=False,
    days_ago=1,
):
    repository.stage_snapshot = {
        "batch_id": "wss2-" + "c" * 64,
        "raw_uris": ["s3://raw/previous"],
        "payload_sha256": "c" * 64,
        "parser_version": parser_version,
        "feed_policy": "xg-only-v1",
        "feed_states": {
            f"{stage}:{key}": "not_available" if negative else "available"
            for stage in stages
            for key in ("team:xg-teamstats:summary", "player:xg-stats:summary")
        },
        "feed_checks": {
            str(stage): {
                "checked_at": (now - timedelta(days=days_ago)).isoformat(),
                "final": final,
            }
            for stage in stages
        },
    }
    repository.stage_rows = {
        table: [
            {
                "stage_id": stage,
                "source_category": category,
                "entity_key": hashlib.sha256(
                    f"{stage}:{category}".encode()
                ).hexdigest(),
                "statistic": "xG",
                "value": 0.5,
            }
            for stage in stages
        ]
        for table, category in (
            ("whoscored_team_stage_stats", "xg-teamstats"),
            ("whoscored_player_stage_stats", "xg-stats"),
        )
    }


@pytest.mark.parametrize("shrinking_category", ["xg-teamstats", "xg-stats"])
def test_xg_shrink_retains_only_shrinking_stage(tmp_path, shrinking_category):
    service, repo, now, _, _, _, version = _xg_service(
        tmp_path, stages=(700, 701)
    )
    _xg_previous(repo, now, version, days_ago=8)
    for table, published_rows in repo.stage_rows.items():
        if published_rows[0]["source_category"] == shrinking_category:
            published_rows.append({
                **published_rows[0],
                "entity_key": hashlib.sha256(
                    f"700:{shrinking_category}:extra".encode()
                ).hexdigest(),
                "statistic": "xGA",
                "value": 0.25,
            })
    previous_rows = {
        table: [dict(row) for row in values]
        for table, values in repo.stage_rows.items()
    }
    previous_check = dict(repo.stage_snapshot["feed_checks"]["700"])
    prechecks = []
    published_counts = repo.published_stage_xg_counts

    def precheck(league, season, *, stage_ids):
        prechecks.append((league, season, set(stage_ids)))
        return published_counts(league, season, stage_ids=stage_ids)

    repo.published_stage_xg_counts = precheck
    committed = []
    commit = repo.commit_scope_bundle

    def capture_commit(**kwargs):
        committed.append({
            **kwargs,
            "datasets": {
                table: list(values) for table, values in kwargs["datasets"].items()
            },
        })
        return commit(**kwargs)

    repo.commit_scope_bundle = capture_commit

    result = service.sync_stage_feeds()

    assert result.status == "success", result.errors
    assert result.errors == []
    assert prechecks == [
        (service.scope.competition_id, service.scope.season_id, {700, 701})
    ]
    assert result.metadata["stage_xg_shrink_retained"] == [{
        "stage_id": 700,
        "counts": {
            category: {"old": 2 if category == shrinking_category else 1, "new": 1}
            for category in ("xg-teamstats", "xg-stats")
        },
    }]
    assert result.metadata["stage_xg_checked"] == [701]
    assert len(committed) == 1
    assert committed[0]["feed_checks"]["700"] == previous_check
    for table, values in committed[0]["datasets"].items():
        retained = [row for row in values if row["stage_id"] == 700]
        assert sorted(retained, key=lambda row: row["entity_key"]) == sorted(
            previous_rows[table], key=lambda row: row["entity_key"]
        )
        fresh = [row for row in values if row["stage_id"] == 701]
        assert len(fresh) == 1
        assert fresh[0]["value"] == 1.0


def test_xg_only_two_feeds_and_persistent_check_metadata(tmp_path):
    service, repository, now, prepared, fetched, _, _ = _xg_service(tmp_path)
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert len(prepared) == 1 and len(fetched) == 2
    assert {s.target.source_ids["category"] for s in fetched} == {
        "xg-teamstats",
        "xg-stats",
    }
    assert all(s.cache_ttl == timedelta(days=7) for s in fetched)
    snapshot = repository.scope_snapshots[-1]
    assert snapshot["feed_checks"] == {
        "700": {"checked_at": now.isoformat(), "final": False}
    }
    assert snapshot["feed_policy"] == "xg-only-v1"
    assert set(snapshot["datasets"]) == {
        "whoscored_team_stage_stats",
        "whoscored_player_stage_stats",
    }


def test_xg_uses_source_statistics_link_for_bootstrap_and_all_pages(tmp_path):
    service, _, _, prepared, fetched, _, _ = _xg_service(tmp_path)
    collected = service._collect_season_schedule()
    bootstrap = (
        "https://www.whoscored.com/regions/247/tournaments/36/seasons/9001/"
        "stages/700/teamstatistics/world-cup-2026"
    )
    collected.stage_statistics_urls = {700: bootstrap}
    service._collect_season_schedule = lambda: collected
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert prepared[0]["url"] == bootstrap
    assert all(spec.browser_bootstrap_url == bootstrap for spec in fetched)
    assert fetched[1].page_factory(2).browser_bootstrap_url == bootstrap


@pytest.mark.parametrize("negative", [False, True])
def test_xg_fresh_manifest_skips_requests_and_republication(tmp_path, negative):
    service, repo, now, prepared, fetched, _, version = _xg_service(tmp_path)
    _xg_previous(repo, now, version, negative=negative)
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert result.skipped == 1
    assert result.metadata["stage_xg_retained"] == [700]
    assert not prepared and not fetched and not repo.scope_snapshots


def test_xg_final_v8_snapshot_stays_current_under_the_v9_parser(tmp_path):
    """#1483: the parser bump does not re-download unchanged stage feeds."""

    service, repo, now, prepared, fetched, _, _version = _xg_service(
        tmp_path, final=True
    )
    _xg_previous(repo, now, "whoscored-parser-v8", final=True, days_ago=40)
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert result.metadata["stage_xg_retained"] == [700]
    assert not prepared and not fetched


def test_xg_expired_negative_reprobe_preserves_previous_positive_rows(tmp_path):
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    service, repo, now, _, fetched, response, version = _xg_service(tmp_path)
    _xg_previous(repo, now, version, negative=True, days_ago=7)

    def absent(**kwargs):
        exc = StageStatisticsUnavailable(response(kwargs["stage_id"]))
        exc.raw_uri = "s3://raw/absent"
        exc.payload_sha256 = "d" * 64
        raise exc

    service._prepare_stage_statistics = absent
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert not fetched
    snapshot = repo.scope_snapshots[-1]
    assert set(snapshot["feed_states"].values()) == {"not_available"}
    assert snapshot["feed_checks"]["700"]["checked_at"] == now.isoformat()
    assert all(len(rows) == 1 for rows in snapshot["datasets"].values())
    assert "s3://raw/absent" in snapshot["raw_uris"]
    assert "s3://raw/previous" in snapshot["raw_uris"]


def test_xg_negative_requires_raw_evidence(tmp_path):
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    service, repo, _, _, _, response, _ = _xg_service(tmp_path)

    def absent(**kwargs):
        raise StageStatisticsUnavailable(response(kwargs["stage_id"]))

    service._prepare_stage_statistics = absent
    result = service.sync_stage_feeds()
    assert result.status == "failed"
    assert "persisted HTML evidence" in result.errors[0]
    assert not repo.scope_snapshots


def test_xg_final_collection_ignores_intermediate_cache_including_page_two(tmp_path):
    service, repo, now, prepared, fetched, _, version = _xg_service(
        tmp_path, final=True
    )
    _xg_previous(repo, now, version, final=False)
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert prepared[0]["final"] is True
    assert all(spec.allow_cache is False for spec in fetched)
    assert fetched[1].page_factory(2).allow_cache is False
    assert repo.scope_snapshots[-1]["feed_checks"]["700"]["final"] is True


def test_xg_final_snapshot_is_not_downloaded_again(tmp_path):
    service, repo, now, prepared, fetched, _, version = _xg_service(
        tmp_path, final=True
    )
    _xg_previous(repo, now, version, final=True, days_ago=40)
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert result.skipped == 1
    assert not prepared and not fetched and not repo.scope_snapshots
    assert repo.stage_cleanups == [
        {
            "league": "INT-World Cup",
            "season": "2026",
            "batch_id": repo.stage_snapshot["batch_id"],
        }
    ]


def test_xg_all_retained_scope_does_not_read_published_counts(tmp_path):
    """A finished scope with every stage retained skips without the heavy
    published-count scan (weekly OOM on the World Cup partition)."""
    service, repo, now, prepared, fetched, _, version = _xg_service(
        tmp_path, final=True
    )
    _xg_previous(repo, now, version, final=True, days_ago=40)

    def heavy_scan(*_args, **_kwargs):
        raise MemoryError("published partition scan must not run")

    repo.published_stage_xg_counts = heavy_scan
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert result.skipped == 1
    assert result.metadata["stage_xg_retained"] == [700]
    assert not prepared and not fetched and not repo.scope_snapshots


def test_xg_mixed_refresh_keeps_skipped_stage_rows_and_original_timestamp(tmp_path):
    service, repo, now, prepared, fetched, _, version = _xg_service(
        tmp_path, stages=(700, 701)
    )
    _xg_previous(repo, now, version, stages=(700,))
    original_check = dict(repo.stage_snapshot["feed_checks"]["700"])
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert [r["stage_id"] for r in prepared] == [701]
    assert len(fetched) == 2
    snapshot = repo.scope_snapshots[-1]
    assert snapshot["feed_checks"]["700"] == original_check
    for rows in snapshot["datasets"].values():
        assert {r["stage_id"] for r in rows} == {700, 701}
        assert next(r for r in rows if r["stage_id"] == 700)["value"] == 0.5


def test_xg_open_circuit_defers_without_publishing_or_changing_checks(tmp_path):
    from scrapers.whoscored.transport import CloudflareChallenge
    from scrapers.whoscored.source_circuit import SourceCircuitOpen

    service, repo, now, _, fetched, _, version = _xg_service(tmp_path)
    _xg_previous(repo, now, version, days_ago=8)
    original = json.dumps(repo.stage_snapshot, sort_keys=True)

    def cooldown(**kwargs):
        try:
            raise SourceCircuitOpen(state="open", retry_at=now.timestamp() + 900)
        except SourceCircuitOpen as cause:
            raise CloudflareChallenge(
                "cooldown",
                url=kwargs["url"],
                route=TransportRoute.DIRECT_FLARESOLVERR,
                source_wide=True,
            ) from cause

    service._prepare_stage_statistics = cooldown
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert result.skipped == 1 and result.metadata["stage_xg_deferred"] == [700]
    assert not fetched and not repo.scope_snapshots
    assert json.dumps(repo.stage_snapshot, sort_keys=True) == original


def test_xg_future_stage_deferred_without_freezing_final_verdict(tmp_path):
    service, repo, now, prepared, fetched, _, _ = _xg_service(tmp_path)
    collected = service._collect_season_schedule()
    collected.schedule_by_id = {1: {"stage_id": 700, "date": now + timedelta(days=15)}}
    service._collect_season_schedule = lambda: collected
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert result.metadata["stage_xg_deferred"] == [700]
    assert not prepared and not fetched and not repo.scope_snapshots


def test_xg_json_drift_is_failure_without_partial_publication(tmp_path):
    service, repo, _, _, _, _, _ = _xg_service(tmp_path)
    original = service._fetch_parsed_many

    def drift(specs):
        responses = original(specs)
        response, uri, _ = responses[1]
        responses[1] = (
            response,
            uri,
            ParsedDataset("players", DatasetStatus.NOT_AVAILABLE, ()),
        )
        return responses

    service._fetch_parsed_many = drift
    result = service.sync_stage_feeds()
    assert result.status == "failed"
    assert "xG structure is unavailable" in result.errors[0]
    assert not repo.scope_snapshots


def test_xg_skipped_final_snapshot_retries_cleanup_failure_without_source(tmp_path):
    service, repo, now, prepared, fetched, _, version = _xg_service(
        tmp_path, final=True
    )
    _xg_previous(repo, now, version, final=True)
    attempts = []

    def cleanup(**kwargs):
        attempts.append(kwargs)
        if len(attempts) == 1:
            raise RuntimeError("temporary cleanup failure")

    repo.cleanup_stage_feed_snapshot = cleanup
    first = service.sync_stage_feeds()
    second = service.sync_stage_feeds()
    assert first.status == "failed" and "cleanup failure" in first.errors[0]
    assert second.status == "success" and second.skipped == 1
    assert len(attempts) == 2
    assert not prepared and not fetched and not repo.scope_snapshots


def test_xg_html_bootstrap_uses_page_limiter_not_json_limiter(tmp_path):
    service, _, _, _, _, response, _ = _xg_service(tmp_path)
    # Restore the real raw-cache/lock integration replaced by _xg_service.
    prepare = WhoScoredIngestService._prepare_stage_statistics.__get__(service)
    acquired = []
    service._rate_limiter.acquire = lambda: acquired.append("html30")
    service._structured_rate_limiter.acquire = lambda: acquired.append("json60")
    url = "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/9001/Stages/700/TeamStatistics"

    def transport_prepare(bootstrap_url, *, cache_key, before_network, **kwargs):
        before_network()
        source = replace(
            response(700), url=bootstrap_url, sha256=hashlib.sha256(b"data").hexdigest()
        )
        service.transport.raw_cache.store(
            cache_key,
            CachedPayload(content=source.content, observed_at=source.observed_at),
            source.sha256,
        )
        return source

    service.transport.prepare_stage_statistics = transport_prepare
    fetched, raw_uri = prepare(stage_id=700, url=url, final=False)
    assert acquired == ["html30"]
    assert fetched.url == url
    assert raw_uri


def test_xg_check_timestamp_uses_oldest_cached_json_not_new_bootstrap(tmp_path):
    service, repo, now, _, _, _, _ = _xg_service(tmp_path)
    original = service._fetch_parsed_many
    oldest = now - timedelta(days=6, hours=23)

    def cached_json(specs):
        results = original(specs)
        response, uri, parsed = results[0]
        results[0] = (
            replace(
                response, route=TransportRoute.RAW_CACHE, observed_at=oldest.isoformat()
            ),
            uri,
            parsed,
        )
        return results

    service._fetch_parsed_many = cached_json
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    assert (
        repo.scope_snapshots[-1]["feed_checks"]["700"]["checked_at"]
        == oldest.isoformat()
    )


def test_xg_absent_catalog_stage_has_final_evidence_and_is_not_repeated(tmp_path):
    from dataclasses import replace
    from scrapers.whoscored.history import final_feeds

    service, repo, now, prepared, fetched, _, version = _xg_service(tmp_path, final=True)
    collected = service._collect_season_schedule()
    collected.source_stage_absent = [699]
    collected.active = False
    service._collect_season_schedule = lambda: collected
    _xg_previous(repo, now, version, final=True)
    result = service.sync_stage_feeds()
    assert result.status == "success", result.errors
    snapshot = repo.scope_snapshots[-1]
    assert snapshot["feed_checks"]["699"]["final"] is True
    assert datetime.fromisoformat(snapshot["feed_checks"]["699"]["checked_at"]) >= now
    assert snapshot["feed_states"]["699:team:xg-teamstats:summary"] == "not_available"
    repo.stage_snapshot.update({k: snapshot[k] for k in ("feed_checks", "feed_states")})
    assert final_feeds(repo, replace(service.catalog_season, stage_ids=(699, 700)),
                       moment=datetime.now(timezone.utc))
    repo.scope_snapshots.clear()
    assert service.sync_stage_feeds().skipped == 1
    assert not prepared and not fetched and not repo.scope_snapshots


@pytest.mark.parametrize("final", [False, True])
@pytest.mark.parametrize("status_code", [301, 302, 303, 307, 308])
def test_xg_bootstrap_redirect_retains_only_redirected_stage(tmp_path, caplog, final, status_code):
    from scrapers.whoscored.history import final_feeds
    from scrapers.whoscored.transport import WhoScoredTransport

    service, repo, now, _, fetched, _, version = _xg_service(
        tmp_path, final=final, stages=(700, 701, 702)
    )
    _xg_previous(repo, now, version, stages=(700, 701, 702), days_ago=8)
    original = json.dumps(repo.stage_snapshot, sort_keys=True)
    original_rows = json.dumps(repo.stage_rows, sort_keys=True)
    prepare = service._prepare_stage_statistics
    calls = []

    def get(url, **kwargs):
        calls.append((url, kwargs))
        return SimpleNamespace(
            status_code=status_code,
            content=b"redirect with a token that must never be used",
            headers={
                "Location": "https://user:password@www.whoscored.com/canonical;jsessionid=pathsecret/next;token=othersecret?token=secret#private"
            },
        )

    transport = WhoScoredTransport(
        direct_http_session=SimpleNamespace(get=get),
        direct_fs_client=SimpleNamespace(),
        transport_policy="direct_only",
        direct_http_attempts=1,
    )
    service.transport = transport

    def prepare_second(**kwargs):
        if kwargs["stage_id"] != 701:
            return prepare(**kwargs)
        return WhoScoredIngestService._prepare_stage_statistics(service, **kwargs)

    service._prepare_stage_statistics = prepare_second
    result = service.sync_stage_feeds()

    assert result.status == "success", result.errors
    assert result.succeeded == 1 and result.skipped == 0
    assert result.metadata["stage_xg_deferred"] == []
    assert result.metadata["stage_xg_redirected"] == [{
        "stage_id": 701, "status_code": status_code,
        "url": calls[0][0],
        "location": "https://www.whoscored.com/canonical/next",
    }]
    assert result.metadata["stage_xg_checked"] == [700, 702]
    assert len(fetched) == 4
    snapshot = repo.scope_snapshots[-1]
    assert snapshot["feed_checks"]["701"] == repo.stage_snapshot["feed_checks"]["701"]
    assert snapshot["feed_states"] == repo.stage_snapshot["feed_states"]
    for stage in (700, 702):
        assert snapshot["feed_checks"][str(stage)]["checked_at"] == now.isoformat()
    for rows in snapshot["datasets"].values():
        assert {r["stage_id"]: r["value"] for r in rows} == {700: 1.0, 701: 0.5, 702: 1.0}
    assert json.dumps(repo.stage_snapshot, sort_keys=True) == original
    assert json.dumps(repo.stage_rows, sort_keys=True) == original_rows
    assert not final_feeds(
        repo, SimpleNamespace(scope=service.scope, stage_ids=(700, 701)), moment=now,
    )
    assert len(calls) == 1 and calls[0][1]["allow_redirects"] is False
    assert transport._stage_http_context is None
    assert calls[0][0] in caplog.text
    assert "https://www.whoscored.com/canonical/next" in caplog.text
    assert all(secret not in caplog.text for secret in ("password", "secret", "private"))


@pytest.mark.parametrize("status_code", [301, 302])
def test_xg_structured_http_redirect_remains_a_failure(tmp_path, status_code):
    service, repo, _, _, _, _, _ = _xg_service(tmp_path)

    def fail(specs):
        raise WhoScoredTransportError(
            f"HTTP {status_code}", kind=FailureKind.HTTP_STATUS,
            url=specs[0].target.url, status_code=status_code,
        )

    service._fetch_parsed_many = fail
    result = service.sync_stage_feeds()
    assert result.status == "failed"
    assert result.metadata["stage_xg_deferred"] == []
    assert not repo.scope_snapshots


@pytest.mark.parametrize("failure", ["commit", "later_stage", "cooldown"])
def test_xg_checked_excludes_unpublished_stages(tmp_path, failure):
    from scrapers.whoscored.transport import CloudflareChallenge
    from scrapers.whoscored.source_circuit import SourceCircuitOpen

    service, repo, now, _, _, _, _ = _xg_service(tmp_path, stages=(700, 701))
    prepare = service._prepare_stage_statistics

    def fail(**kwargs):
        if kwargs["stage_id"] == 700:
            return prepare(**kwargs)
        if failure == "cooldown":
            try:
                raise SourceCircuitOpen(state="open", retry_at=now.timestamp() + 900)
            except SourceCircuitOpen as cause:
                raise CloudflareChallenge("cooldown", url=kwargs["url"],
                                          route=TransportRoute.DIRECT_FLARESOLVERR) from cause
        raise ValueError("later stage failed")

    if failure == "commit":
        def reject(**kwargs):
            raise ValueError("published snapshot cannot shrink")
        repo.commit_scope_bundle = reject
    else:
        service._prepare_stage_statistics = fail
    result = service.sync_stage_feeds()
    assert result.metadata["stage_xg_checked"] == []
    assert not repo.scope_snapshots


class _ParserReplayRepository(_Repository):
    def __init__(self):
        super().__init__()
        self.lanes = []
        self.dictionaries = []

    def list_match_candidates(self, *args, **kwargs):
        self.lanes.append(kwargs.get("lane"))
        return [replace(super().list_match_candidates()[0], parser_replay=True)]

    def record_event_type_dictionary(self, event_types, *, game_id, parser_version):
        self.dictionaries.append((dict(event_types), game_id, parser_version))
        return True


@pytest.mark.parametrize("lane", ["history", "current"])
def test_parser_version_replay_reads_stale_raw_without_network(
    tmp_path, monkeypatch, lane
):
    """#1483: a v8 success is reparsed from raw bytes of any age in both lanes."""

    service, _, raw_store = _service(tmp_path)
    repository = _ParserReplayRepository()
    service.repository = repository
    raw_store.store_bytes(
        match_page_target(123), _match_html().encode(), content_type="text/html"
    )
    monkeypatch.setattr(raw_store, "is_fresh", lambda *_args, **_kwargs: False)
    transport = _RawCacheAwareTransport(b"must not reach the network")
    service.transport = transport

    result = service.sync_matches(lane=lane)

    assert result.status == "success", result.as_dict()
    assert repository.lanes == [lane]
    assert transport.network_calls == 0
    assert repository.commits[0].transport_mode == "raw_cache"


def test_match_page_dictionary_is_recorded_after_the_match_commit(tmp_path):
    html = _match_html().replace(
        "};</script>",
        ', matchCentreEventTypeJson: {"shotSixYardBox":0,"pos":218}};</script>',
    )
    service, _, _ = _service(tmp_path, html=html)
    repository = _ParserReplayRepository()
    service.repository = repository

    result = service.sync_matches()

    assert result.status == "success", result.as_dict()
    assert repository.dictionaries == [
        ({"shotSixYardBox": 0, "pos": 218}, 123, PARSER_VERSION)
    ]
    assert result.counts["event_type_dictionary"] == 2


def test_match_page_without_dictionary_still_commits(tmp_path):
    service, _, _ = _service(tmp_path)
    repository = _ParserReplayRepository()
    service.repository = repository

    result = service.sync_matches()

    assert result.status == "success", result.as_dict()
    assert len(repository.commits) == 1
    assert repository.dictionaries == []


def test_profile_commit_carries_character_card_rows(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [370912]
    fixture = (
        Path(__file__).parents[2]
        / "fixtures"
        / "whoscored"
        / "profile-370912-characteristics.html"
    ).read_text(encoding="utf-8")
    service.transport = _Transport(
        fixture.replace(
            "</body>",
            "<script>var currentParticipations = [{tournamentId:1,seasonId:2,"
            "stageId:3,teamId:37,teamName:'Bayern Munich'}];</script></body>",
        )
    )

    result = service.sync_profiles(limit=1)

    assert result.status == "success", result.as_dict()
    names = [row["name"] for row in repository.profile_commits[0].characteristics]
    assert names == [
        "Passing",
        "Aerial Duels",
        "Ball interception",
        "Likes to play short passes",
    ]
    assert result.counts["player_characteristics"] == 4


def test_profile_parser_version_replay_reads_stale_raw_without_network(
    tmp_path, monkeypatch
):
    """#1483 round 2: a v8 profile older than 90 days is reparsed from raw."""

    service, repository, raw_store = _service(tmp_path)
    repository.profile_candidates = [370912]
    repository.profile_parser_replays = {370912}
    fixture = (
        Path(__file__).parents[2]
        / "fixtures"
        / "whoscored"
        / "profile-370912-characteristics.html"
    ).read_text(encoding="utf-8")
    page = fixture.replace(
        "</body>",
        "<script>var currentParticipations = [{tournamentId:1,seasonId:2,"
        "stageId:3,teamId:37,teamName:'Bayern Munich'}];</script></body>",
    )
    raw_store.store_bytes(
        profile_page_target(370912), page.encode(), content_type="text/html"
    )
    monkeypatch.setattr(raw_store, "is_fresh", lambda *_args, **_kwargs: False)
    transport = _RawCacheAwareTransport(b"must not reach the network")
    service.transport = transport

    result = service.sync_profiles(limit=1)

    assert result.status == "success", result.as_dict()
    assert transport.network_calls == 0
    assert repository.profile_commits[0].transport_mode == "raw_cache"


def test_truncated_retry_skips_the_cache_even_on_a_parser_replay(tmp_path):
    """#1483 x #1484: a truncated page is refetched, never replayed."""

    service, _, raw_store = _service(tmp_path)
    repository = _ParserReplayRepository()
    repository.list_match_candidates = lambda *args, **kwargs: [
        replace(
            _Repository().list_match_candidates()[0],
            parser_replay=True,
            previous_failure_code="truncated",
        )
    ]
    service.repository = repository
    raw_store.store_bytes(
        match_page_target(123), b"<html>truncated copy</html>", content_type="text/html"
    )
    transport = _RawCacheAwareTransport(_match_html().encode())
    service.transport = transport

    result = service.sync_matches()

    assert result.status == "success", result.as_dict()
    assert transport.network_calls == 1


@pytest.mark.parametrize("entity", ["preview", "profile"])
@pytest.mark.parametrize("acknowledged", [True, False])
def test_not_available_is_batched_and_reported_only_after_publication(
    tmp_path, entity, acknowledged
):
    service, repository, _ = _service(tmp_path)
    player_ids = [404, 410]
    repository.profile_candidates = player_ids
    repository.preview_candidates = [
        dict(
            game_id=value,
            game="A-B",
            date=datetime(2026, 1, 2),
            home_team="A",
            away_team="B",
            attempt_no=1,
            force_refresh=False,
        )
        for value in player_ids
    ]
    service.transport = _FailingTransport(
        WhoScoredTransportError(
            "missing",
            kind=FailureKind.HTTP_STATUS,
            url="https://example.test/fixture",
            route=TransportRoute.DIRECT_HTTP,
            status_code=404,
            retryable=False,
        )
    )
    batches = []

    def publish(rows):
        batches.append(list(rows))
        if not acknowledged:
            raise RuntimeError("fixture publication failed")

    setattr(repository, f"write_{entity}_failure_rows", publish)
    result = service.sync_previews() if entity == "preview" else service.sync_profiles()
    assert [len(rows) for rows in batches] == [2]
    assert result.attempted == 2
    assert result.succeeded == (2 if acknowledged else 0)
    assert (
        len(set(result.committed_batches[f"{entity}_not_available"]))
        == result.succeeded
    )
    assert result.status == ("success" if acknowledged else "failed")


@pytest.mark.parametrize("entity", ["preview", "profile"])
def test_task_interruption_publishes_accumulated_failures_once(entity, tmp_path):
    service, repository, _ = _service(tmp_path)
    if entity == "preview":
        repository.preview_candidates = [
            {
                "game_id": game,
                "game": "Home-Away",
                "date": datetime(2026, 1, 1),
                "attempt_no": 1,
                "force_refresh": False,
            }
            for game in (101, 102)
        ]
        sync = service.sync_previews
    else:
        repository.profile_candidates = [101, 102]
        sync = service.sync_profiles
    service._fetch = MagicMock(
        side_effect=[
            WhoScoredTransportError(
                "first event",
                kind=FailureKind.TIMEOUT,
                url="https://example.test/fixture",
                retryable=True,
            ),
            KeyboardInterrupt("task stopped during the next event"),
        ]
    )
    write = MagicMock(wraps=getattr(repository, f"write_{entity}_failure_rows"))
    setattr(repository, f"write_{entity}_failure_rows", write)
    with pytest.raises(KeyboardInterrupt, match="task stopped"):
        sync()
    write.assert_called_once()
    rows = getattr(repository, f"{entity}_failures")
    assert len(rows) == 1
    assert (rows[0].game_id if entity == "preview" else rows[0]["player_id"]) == 101


@pytest.mark.unit
def test_sync_matches_classifies_non_opta_page_with_cloudflare_markup_as_not_available(
    tmp_path,
):
    # #2473 (WS-265-105=2026#2039095): a valid non-Opta WhoScored match page
    # embeds /cdn-cgi/challenge-platform/ even after FlareSolverr solves the
    # challenge. It must become not_available on the first solve instead of
    # burning browser retries as CloudflareChallenge.
    from scrapers.whoscored.transport import WhoScoredTransport

    non_opta_html = (
        "<html><head><title>Copa Libertadores Live</title></head><body>"
        '<script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script>'
        "<script>require.config.params['matchheader'] = {"
        "  input: [1, 2, 'Home', 'Away'], matchId: 2039095"
        "};</script>"
        "<script>require.config.params['args'] = {"
        "  matchId: 2039095, matchCentreData: null"
        "};</script>"
        "</body></html>"
    )

    class _CFDirectHTTP:
        def get(self, url, **_kwargs):
            return SimpleNamespace(
                status_code=403,
                content=b"<html><title>Just a moment...</title></html>",
                headers={"cf-ray": "cf-123"},
                url=url,
            )

        def close(self):
            return None

    class _OneSolveFS:
        def __init__(self):
            self.get_calls = 0

        def create_session(self, session_id=None, **_kwargs):
            return session_id or "s1"

        def destroy_session(self, session_id):
            return None

        def get(self, url, session_id, **_kwargs):
            self.get_calls += 1
            return {
                "status": 200,
                "html": non_opta_html,
                "headers": {"content-type": "text/html"},
                "url": url,
            }

        def close(self):
            return None

    service, repository, raw_store = _service(tmp_path)
    repository.list_match_candidates = lambda *_args, **_kwargs: [
        MatchCandidate(
            game_id=2039095,
            league="WS-265-105",
            season="2026",
            game="Home-Away",
            kickoff=datetime(2026, 11, 28),
            status=6,
            match_is_opta=False,
        )
    ]
    fs = _OneSolveFS()
    service.transport = WhoScoredTransport(
        direct_http_session=_CFDirectHTTP(),
        direct_fs_client=fs,
        direct_browser_attempts=4,
    )

    result = service.sync_matches()

    assert result.status == "success", result.as_dict()
    assert result.errors == []
    assert result.retryable == []
    assert result.succeeded == 1
    assert fs.get_calls == 1
    assert len(repository.failures) == 1
    assert repository.failures[0].state == "not_available"
    assert repository.failures[0].failure_code == "source_not_available"
    assert raw_store.has(match_page_target(2039095))


@pytest.mark.unit
def test_sync_matches_keeps_real_cloudflare_challenge_retryable(tmp_path):
    from scrapers.whoscored.transport import WhoScoredTransport

    challenge_html = (
        "<html><head><title>Just a moment...</title></head><body>"
        '<script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script>'
        "</body></html>"
    )

    class _CFDirectHTTP:
        def get(self, url, **_kwargs):
            return SimpleNamespace(
                status_code=403,
                content=challenge_html.encode(),
                headers={"cf-ray": "cf-123"},
                url=url,
            )

        def close(self):
            return None

    class _ChallengeFS:
        def create_session(self, session_id=None, **_kwargs):
            return session_id or "s1"

        def destroy_session(self, session_id):
            return None

        def get(self, url, session_id, **_kwargs):
            return {
                "status": 200,
                "html": challenge_html,
                "headers": {"content-type": "text/html"},
                "url": url,
            }

        def close(self):
            return None

    service, repository, raw_store = _service(tmp_path)
    repository.list_match_candidates = lambda *_args, **_kwargs: [
        MatchCandidate(
            game_id=2039095,
            league="WS-265-105",
            season="2026",
            game="Home-Away",
            kickoff=datetime(2026, 11, 28),
            status=6,
            match_is_opta=False,
        )
    ]
    service.transport = WhoScoredTransport(
        direct_http_session=_CFDirectHTTP(),
        direct_fs_client=_ChallengeFS(),
        direct_browser_attempts=1,
    )

    result = service.sync_matches()

    assert result.status == "retryable"
    assert len(repository.failures) == 1
    assert repository.failures[0].state == "retryable"
    assert not raw_store.has(match_page_target(2039095))


@pytest.mark.parametrize(
    "error_factory",
    [
        lambda url: CloudflareChallenge(
            'FlareSolverr HTTP 500: Probably your IP is banned',
            url=url,
            route=TransportRoute.DIRECT_FLARESOLVERR,
            status_code=500,
        ),
        lambda url: WhoScoredTransportError(
            "HTTP 502",
            kind=FailureKind.HTTP_STATUS,
            url=url,
            route=TransportRoute.DIRECT_HTTP,
            status_code=502,
            retryable=False,
        ),
        lambda url: WhoScoredTransportError(
            "empty response",
            kind=FailureKind.CONTENT,
            url=url,
            route=TransportRoute.DIRECT_HTTP,
            retryable=True,
        ),
    ],
)
def test_xg_direct_challenge_and_5xx_defer_stage_without_failing_weekly_run(
    tmp_path, error_factory
):
    """#1478: transient FlareSolverr/5xx/empty-body failures defer weekly xG."""
    service, repo, now, _, fetched, _, version = _xg_service(
        tmp_path, stages=(700, 701)
    )
    _xg_previous(repo, now, version, stages=(700, 701), days_ago=8)
    original = json.dumps(repo.stage_snapshot, sort_keys=True)
    prepare = service._prepare_stage_statistics

    def fail_second(**kwargs):
        if kwargs["stage_id"] == 700:
            return prepare(**kwargs)
        raise error_factory(kwargs["url"])

    service._prepare_stage_statistics = fail_second
    result = service.sync_stage_feeds()

    assert result.status == "success", result.errors
    assert result.skipped == 1
    assert result.metadata["stage_xg_deferred"] == [701]
    assert result.metadata["stage_xg_checked"] == []
    assert not repo.scope_snapshots
    assert json.dumps(repo.stage_snapshot, sort_keys=True) == original


@pytest.mark.parametrize(
    ("exc", "expected_status"),
    [
        (
            WhoScoredTransportError(
                "HTTP 502",
                kind=FailureKind.HTTP_STATUS,
                url="https://www.whoscored.com/tournaments/36/data/",
                route=TransportRoute.DIRECT_HTTP,
                status_code=502,
                retryable=False,
            ),
            "success",
        ),
        (
            WhoScoredTransportError(
                "empty response",
                kind=FailureKind.CONTENT,
                url="https://www.whoscored.com/tournaments/36/data/",
                route=TransportRoute.DIRECT_HTTP,
                retryable=True,
            ),
            "success",
        ),
        (
            WhoScoredTransportError(
                "HTTP request failed: TimeoutError",
                kind=FailureKind.TIMEOUT,
                url="https://www.whoscored.com/tournaments/36/data/",
                route=TransportRoute.DIRECT_HTTP,
                retryable=False,
            ),
            "success",
        ),
        (
            WhoScoredTransportError(
                "request ledger append failed: disk full",
                kind=FailureKind.CONFIG,
                url="https://www.whoscored.com/tournaments/36/data/",
                route=TransportRoute.DIRECT_HTTP,
                retryable=True,
            ),
            "failed",
        ),
        (
            WhoScoredTransportError(
                "HTTP 404",
                kind=FailureKind.HTTP_STATUS,
                url="https://www.whoscored.com/tournaments/36/data/",
                route=TransportRoute.DIRECT_HTTP,
                status_code=404,
                retryable=False,
            ),
            "failed",
        ),
    ],
)
def test_xg_schedule_collection_transport_error_defers_only_transient_failures(
    tmp_path, exc, expected_status
):
    """#1478: transient schedule transport errors defer weekly xG; 4xx/config stay fatal."""
    service, repo, now, _, _, _, version = _xg_service(tmp_path, stages=(700, 701))
    _xg_previous(repo, now, version, stages=(700, 701), days_ago=8)

    def fail_schedule():
        raise exc

    service._collect_season_schedule = fail_schedule
    result = service.sync_stage_feeds()

    assert result.status == expected_status
    assert not repo.scope_snapshots
    if expected_status == "success":
        assert result.skipped == 1
        assert result.metadata["stage_xg_deferred"] == [700, 701]
        assert result.metadata["stage_xg_checked"] == []
    else:
        assert str(exc) in result.errors[0]


def test_exhausted_empty_http_200_records_retryable_not_parse_failed_across_entities(
    tmp_path,
):
    """Retryable empty HTTP 200 CONTENT failures must never brick manifests as parse_failed."""
    from scrapers.whoscored.transport import WhoScoredTransport

    class _EmptyHTTP:
        def get(self, url, **_kwargs):
            return SimpleNamespace(
                status_code=200,
                content=b"",
                headers={"content-type": "text/html"},
                url=url,
            )

        def close(self):
            return None

    class _NoopFS:
        def close(self):
            return None

    service, repository, _ = _service(tmp_path)
    repository.list_match_candidates = lambda *_a, **_k: [
        MatchCandidate(
            game_id=1990001,
            league="INT-World Cup",
            season="2026",
            game="Home-Away",
            kickoff=datetime(2026, 11, 28),
            status=6,
            match_is_opta=True,
        )
    ]
    repository.list_preview_candidates = lambda *_a, **_k: [
        {
            "game_id": 1990002,
            "game": "Home-Away",
            "date": datetime(2026, 11, 29),
            "attempt_no": 1,
            "force_refresh": False,
        }
    ]
    service.transport = WhoScoredTransport(
        direct_http_session=_EmptyHTTP(),
        direct_fs_client=_NoopFS(),
        direct_http_attempts=1,
    )

    match_res = service.sync_matches()
    assert match_res.status == "retryable"
    assert match_res.errors == []
    assert repository.failures[-1].state == "retryable"

    preview_res = service.sync_previews()
    assert preview_res.status == "retryable"
    assert preview_res.errors == []
    assert repository.preview_failures[-1].state == "retryable"

    profile_res = service.sync_profiles(player_ids=[777], limit=1)
    assert profile_res.status == "retryable"
    assert profile_res.errors == []
    assert repository.profile_failures[-1]["state"] == "retryable"


def _make_match_candidates(ids):
    return [
        MatchCandidate(
            game_id=gid,
            league="INT-World Cup",
            season="2026",
            game=f"Home-{gid}-Away",
            kickoff=datetime(2026, 11, 28),
            status=6,
            match_is_opta=True,
        )
        for gid in ids
    ]


def _make_browser_cf_err(url, *, kind=FailureKind.BROWSER):
    if kind is FailureKind.CLOUDFLARE:
        return CloudflareChallenge(
            "Cloudflare challenge not solved",
            url=url,
            route=TransportRoute.DIRECT_FLARESOLVERR,
            status_code=403,
        )
    return WhoScoredTransportError(
        "FlareSolverr HTTP 500: Timeout after 45.0 seconds.",
        kind=kind,
        url=url,
        route=TransportRoute.DIRECT_FLARESOLVERR,
        retryable=True,
    )


def test_sync_matches_stops_early_after_three_consecutive_cf_browser_failures(tmp_path):
    service, repository, _ = _service(tmp_path)
    repository.list_match_candidates = lambda *_a, **_k: _make_match_candidates(
        [1, 2, 3, 4, 5, 6]
    )
    fetched_ids = []
    outcomes = {
        1: "ok",
        2: _make_browser_cf_err("https://www.whoscored.com/Matches/2/Live", kind=FailureKind.BROWSER),
        3: _make_browser_cf_err("https://www.whoscored.com/Matches/3/Live", kind=FailureKind.CLOUDFLARE),
        4: _make_browser_cf_err("https://www.whoscored.com/Matches/4/Live", kind=FailureKind.BROWSER),
        5: "ok",
        6: "ok",
    }

    def fake_fetch(target, validator=None, **_kwargs):
        gid = int(target.canonical_url.split("/Matches/")[1].split("/")[0])
        fetched_ids.append(gid)
        outcome = outcomes[gid]
        if isinstance(outcome, Exception):
            raise outcome
        resp = TransportResponse(
            url=target.canonical_url,
            content=b"<html>ok</html>",
            status_code=200,
            headers={},
            route=TransportRoute.DIRECT_HTTP,
            sha256="a" * 64,
            wire_bytes=15,
        )
        # Bypass HTML parser with a minimal valid match commit via stub below.
        if validator is not None:
            validator(resp)
        return resp, f"s3://raw/{gid}"

    import scrapers.whoscored.service as svc_mod
    from unittest.mock import patch

    def fake_parse(_html, *, scope, game_id, game):
        class _Ds:
            def __init__(self):
                self.rows = []
                self.status = DatasetStatus.AVAILABLE
                self.row_count = 0

        class _Parsed:
            events = _Ds()
            lineups = _Ds()
            datasets = {}
            event_types = ()
            parser_version = "v-test"

        return _Parsed()

    service._fetch = fake_fetch
    repository.validate_match_commit = lambda _commit: None
    with patch.object(svc_mod, "parse_match_html", side_effect=fake_parse):
        result = service.sync_matches(lane="history")

    assert fetched_ids == [1, 2, 3, 4]
    assert result.succeeded == 1
    assert result.retryable == ["2", "3", "4"]
    assert len(repository.failures) == 3
    assert all(f.state == "retryable" for f in repository.failures)


def test_sync_matches_resets_cf_streak_on_success_and_allows_disable_via_env(
    tmp_path, monkeypatch
):
    import scrapers.whoscored.service as svc_mod
    from unittest.mock import patch

    def fake_parse(_html, *, scope, game_id, game):
        class _Ds:
            def __init__(self):
                self.rows = []
                self.status = DatasetStatus.AVAILABLE
                self.row_count = 0

        class _Parsed:
            events = _Ds()
            lineups = _Ds()
            datasets = {}
            event_types = ()
            parser_version = "v-test"

        return _Parsed()

    def run_case(ids, outcomes):
        service, repository, _ = _service(tmp_path)
        repository.list_match_candidates = lambda *_a, **_k: _make_match_candidates(ids)
        fetched_ids = []

        def fake_fetch(target, validator=None, **_kwargs):
            gid = int(target.canonical_url.split("/Matches/")[1].split("/")[0])
            fetched_ids.append(gid)
            outcome = outcomes[gid]
            if isinstance(outcome, Exception):
                raise outcome
            resp = TransportResponse(
                url=target.canonical_url,
                content=b"<html>ok</html>",
                status_code=200,
                headers={},
                route=TransportRoute.DIRECT_HTTP,
                sha256="b" * 64,
                wire_bytes=15,
            )
            if validator is not None:
                validator(resp)
            return resp, f"s3://raw/{gid}"

        service._fetch = fake_fetch
        repository.validate_match_commit = lambda _commit: None
        with patch.object(svc_mod, "parse_match_html", side_effect=fake_parse):
            service.sync_matches(lane="history")
        return fetched_ids

    monkeypatch.delenv(svc_mod.MAX_CONSECUTIVE_CF_FAILURES_ENV, raising=False)
    fetched_reset = run_case(
        [1, 2, 3, 4, 5],
        {
            1: _make_browser_cf_err("u1"),
            2: _make_browser_cf_err("u2"),
            3: "ok",
            4: _make_browser_cf_err("u4"),
            5: _make_browser_cf_err("u5"),
        },
    )
    assert fetched_reset == [1, 2, 3, 4, 5]

    monkeypatch.setenv(svc_mod.MAX_CONSECUTIVE_CF_FAILURES_ENV, "0")
    fetched_disabled = run_case(
        [1, 2, 3, 4],
        {i: _make_browser_cf_err(f"u{i}") for i in (1, 2, 3, 4)},
    )
    assert fetched_disabled == [1, 2, 3, 4]


def test_collect_profile_pages_stops_early_after_three_consecutive_cf_browser_failures(
    tmp_path,
):
    service, repository, _ = _service(tmp_path)
    repository.profile_candidates = [10, 11, 12, 13, 14]
    fetched_ids = []

    def fake_fetch(target, **_kwargs):
        pid = int(target.canonical_url.split("/Players/")[1].split("/")[0])
        fetched_ids.append(pid)
        raise _make_browser_cf_err(target.canonical_url, kind=FailureKind.BROWSER)

    service._fetch = fake_fetch
    result = service.sync_profiles(limit=5)

    assert fetched_ids == [10, 11, 12]
    assert result.retryable == ["10", "11", "12"]
    assert len(repository.profile_failures) == 3
    assert all(f["state"] == "retryable" for f in repository.profile_failures)


@pytest.mark.unit
def test_discover_catalog_freezes_closed_historical_seasons_unless_full_history(
    monkeypatch,
):
    from scrapers.whoscored.service import WhoScoredIngestService as Svc

    competition = _discovery_competition_row()
    closed = _discovery_season_row(source_season_id=9000, season_id="2025")
    closed.update(
        {
            "is_active": False,
            "start": "2025-01-10",
            "end": "2025-11-20",
            "source_selected": False,
        }
    )
    active = _discovery_season_row(source_season_id=9001, season_id="2026")
    active.update(
        {
            "is_active": True,
            "start": "2026-06-01",
            "end": "2026-07-30",
            "source_selected": True,
        }
    )
    previous_catalog = SimpleNamespace(
        competitions=(),
        all_scopes=lambda: [
            SimpleNamespace(
                scope=SimpleNamespace(competition_id=competition["competition_id"]),
                source_season_id=9000,
                is_active=False,
            ),
            SimpleNamespace(
                scope=SimpleNamespace(competition_id=competition["competition_id"]),
                source_season_id=9001,
                is_active=True,
            ),
        ],
        to_rows=lambda: {"seasons": [closed, active]},
    )
    # Include one unseen season (9002) when testing incremental freeze so
    # requires_stage_backfill=True visits the closed historical season 9000.
    unseen = _discovery_season_row(source_season_id=9002, season_id="2024")
    unseen.update(
        {
            "is_active": False,
            "start": "2024-01-10",
            "end": "2024-11-20",
            "source_selected": False,
        }
    )
    # Mark closed season 9000 as source_selected=True so it is evaluated as an
    # activity_candidate before active season 9001.
    closed["source_selected"] = True
    active["source_selected"] = False
    _patch_catalog_discovery(
        monkeypatch,
        competition_rows=(competition,),
        season_rows=(active, closed, unseen),
        stage_rows=(
            _discovery_stage_row(source_season_id=9000, stage_id=700),
            _discovery_stage_row(source_season_id=9001, stage_id=701),
            _discovery_stage_row(source_season_id=9002, stage_id=702),
        ),
        schedule_rows=(
            {
                "date": datetime(2026, 7, 11, 19),
                "region_id": 247,
                "tournament_id": 36,
                "source_sex": 1,
            },
        ),
    )

    def run_mode(*, full_history):
        seen_ttls = {}

        def fake_fetch(self, target, **kwargs):
            if target.page_kind == "season_stages":
                seen_ttls[int(target.source_ids["source_season_id"])] = kwargs.get(
                    "cache_ttl"
                )
            content = b"{}"
            response = TransportResponse(
                url=target.canonical_url,
                content=content,
                status_code=200,
                headers={},
                route=TransportRoute.DIRECT_HTTP,
                wire_bytes=len(content),
                sha256=hashlib.sha256(content).hexdigest(),
            )
            assert kwargs["validator"](response) is True
            return response, f"s3://raw/{target.target_id}"

        monkeypatch.setattr(Svc, "_fetch", fake_fetch)
        repo = _CatalogRepository(previous=previous_catalog)
        Svc.discover_catalog(
            as_of_date=date(2026, 7, 16),
            repository=repo,
            transport=_CatalogTransport(),
            raw_store=object(),
            full_history=full_history,
        )
        return seen_ttls

    # Incremental discovery freezes the closed 2025 season (cache_ttl=None).
    inc_ttls = run_mode(full_history=False)
    assert inc_ttls[9000] is None
    # Full history still uses bounded 7d TTL on previously inactive seasons.
    full_ttls = run_mode(full_history=True)
    assert full_ttls[9000] == timedelta(days=7)


@pytest.mark.unit
def test_target_raw_cache_passes_prefetched_record_and_service_respects_owns_transport(
    tmp_path,
):
    from scrapers.whoscored.service import _TargetRawCache

    seen = {}

    class FakeStore:
        def load_bytes(self, target, *, record=None):
            seen["record"] = record
            return b"ok", record

    target = match_page_target(123)
    sentinel = SimpleNamespace(fetched_at="2026-12-30T10:00:00Z")
    cache = _TargetRawCache(
        FakeStore(),
        target,
        allow_load=True,
        content_type="text/html",
        prefetched_record=sentinel,
    )
    loaded = cache.load(target.target_id)
    assert loaded is not None and seen["record"] is sentinel

    # Service does not close an injected shared transport.
    closed = []

    class SharedTransport:
        raw_cache = None

        def close(self):
            closed.append("closed")

    service, _repo, _ = _service(tmp_path)
    service.transport = SharedTransport()
    service._owns_transport = False
    service.close()
    assert closed == []


def test_sync_profiles_chunks_large_commit_batches(tmp_path, monkeypatch):
    import scrapers.whoscored.service as svc_mod
    from scrapers.whoscored.repository import ProfileCommit

    service, repo, _ = _service(tmp_path)
    monkeypatch.setattr(svc_mod, "PROFILE_COMMIT_CHUNK_SIZE", 2)

    def fake_collect(player_ids, pending_commits, *_args):
        for pid in player_ids:
            pending_commits.append(
                ProfileCommit(
                    player_id=pid,
                    profile={"player_id": pid, "name": f"P{pid}"},
                    participations=[{"stage_id": 1}] if pid % 2 else [],
                    participations_status="available" if pid % 2 else "empty",
                    characteristics=[{"name": "Finishing"}],
                    payload_sha256=f"{pid:064x}",
                    raw_uri=f"s3://raw/p{pid}.html.gz",
                    transport_mode="direct_http",
                    parser_version=PARSER_VERSION,
                )
            )

    commit_sizes = []

    def fake_commit_profiles(commits):
        commit_sizes.append(len(commits))
        return tuple(c.batch_id for c in commits)

    monkeypatch.setattr(service, "_collect_profile_pages", fake_collect)
    monkeypatch.setattr(repo, "commit_profiles", fake_commit_profiles)

    res = service.sync_profiles(limit=5, player_ids=[1, 2, 3, 4, 5])
    assert commit_sizes == [2, 2, 1]
    assert res.succeeded == 5
    assert res.counts == {
        "player_profile_versions": 5,
        "player_stage_participations": 3,
        "player_characteristics": 5,
    }
    assert len(res.committed_batches["profile"]) == 5
    assert res.errors == []

    # Partial failure on chunk 2 preserves chunk 1's committed accounting.
    calls = {"n": 0}

    def fail_second_chunk(commits):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("trino blip")
        return tuple(c.batch_id for c in commits)

    monkeypatch.setattr(repo, "commit_profiles", fail_second_chunk)
    res_partial = service.sync_profiles(limit=5, player_ids=[1, 2, 3, 4, 5])
    assert res_partial.succeeded == 2
    assert len(res_partial.committed_batches["profile"]) == 2
    assert res_partial.counts["player_profile_versions"] == 2
    assert len(res_partial.errors) == 1
    assert "trino blip" in res_partial.errors[0]
