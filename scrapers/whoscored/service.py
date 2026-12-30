"""Application service for the WhoScored V2 ingestion pipeline."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence
from urllib.parse import urlencode, urljoin

from .catalog import (
    CatalogSeason,
    WhoScoredCatalog,
    apply_schedule_classification,
    build_technical_exclusion_audit,
)
from .domain import SeasonFormat, TournamentEligibility, WhoScoredScope
from .parsers import (
    CATALOG_AND_STAGE_FEED_PARSER_VERSIONS,
    MAX_PLAYER_STAGE_STAT_PAGES,
    PARSER_VERSION,
    CalendarMonth,
    DatasetStatus,
    MatchCentreDataAbsent,
    ParsedDataset,
    PlayerStageStatisticsPage,
    WhoScoredParseError,
    find_source_season_id,
    is_valid_match_page_without_matchcentre,
    merge_player_stage_statistics_pages,
    parse_all_regions,
    parse_calendar_months,
    parse_match_html,
    parse_preview_bundle,
    parse_profile_bundle,
    parse_schedule_bets,
    parse_schedule_incidents,
    parse_schedule_json,
    parse_season_page,
    parse_season_tables,
    parse_team_stage_statistics,
    parse_player_stage_statistics_page,
    parse_tournament_seasons,
)
from .raw_store import (
    RawObjectNotFound,
    RawObjectRecord,
    RawTarget,
    RawTargetLockTimeout,
    WhoScoredRawStore,
    match_page_target,
    preview_page_target,
    profile_page_target,
    schedule_month_target,
    stage_page_target,
)
from .runtime_limits import SOURCE_PAGE_REQUESTS_PER_MINUTE
from .repository import (
    canonical_catalog_raw_inputs,
    canonical_catalog_rows,
    catalog_raw_provenance_sha256,
    catalog_payload_sha256,
    entity_id_payload_sha256,
    deterministic_match_not_available_batch_id,
    deterministic_preview_not_available_batch_id,
    deterministic_profile_not_available_batch_id,
    ManifestFailure,
    MatchCommit,
    MATCH_REFRESH_DAYS,
    MATCH_NOT_AVAILABLE_BATCH_ID_PREFIX,
    PREVIEW_NOT_AVAILABLE_BATCH_ID_PREFIX,
    PROFILE_NOT_AVAILABLE_BATCH_ID_PREFIX,
    PROFILE_REFRESH_DAYS,
    ProfileCommit,
    PreviewCommit,
    PreviewFailure,
    DAILY_RETRYABLE_MAX_ATTEMPTS,
    TRUNCATED_MAX_ATTEMPTS,
    WhoScoredTruncatedMatchError,
    scope_write_chunk_rows_from_env,
    WhoScoredScopeRowSpool,
    WhoScoredRepository,
    ScheduleCompletenessError,
    IncidentsCompletenessError,
)
from .transport import (
    CachedPayload,
    FailureKind,
    FetchRequest,
    CloudflareChallenge,
    StageStatisticsUnavailable,
    StageBootstrapRedirect,
    ProxyUnavailable,
    TransportContext,
    TransportResponse,
    WhoScoredTransport,
    WhoScoredTransportError,
    stage_statistics_url_from_html,
)

logger = logging.getLogger(__name__)

DEFAULT_MAX_CONSECUTIVE_CF_FAILURES = 3
MAX_CONSECUTIVE_CF_FAILURES_ENV = "WHOSCORED_MAX_CONSECUTIVE_CF_FAILURES"


def _max_consecutive_cf_failures_from_env() -> int:
    raw = os.environ.get(MAX_CONSECUTIVE_CF_FAILURES_ENV, "").strip()
    if not raw:
        return DEFAULT_MAX_CONSECUTIVE_CF_FAILURES
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_MAX_CONSECUTIVE_CF_FAILURES
    return value if value >= 0 else DEFAULT_MAX_CONSECUTIVE_CF_FAILURES


def _is_cf_or_browser_challenge_failure(exc: WhoScoredTransportError) -> bool:
    return isinstance(exc, CloudflareChallenge) or (
        exc.retryable
        and exc.kind in {FailureKind.CLOUDFLARE, FailureKind.BROWSER}
    )


def _is_lower_sha256(value: str) -> bool:
    return len(value) == 64 and all(
        character in "0123456789abcdef" for character in value
    )


def _is_deferrable_stage_transport_error(exc: WhoScoredTransportError) -> bool:
    """True when a weekly stage-feed transport error should defer the scope.

    Unresolved Cloudflare challenges (with or without an open source circuit),
    retryable network/browser/empty-body glitches, pool-exhausted timeouts, and
    upstream HTTP 5xx responses (including pool-exhausted 502s) say nothing
    about the source's stage schema; preserving the previous published xG
    snapshot avoids failing the weekly run and re-running all 53 scopes across
    Airflow retries (#1478).  Local budget/config/cache faults, non-retryable
    redirects (3xx) and 4xx statuses remain fatal.
    """
    if exc.kind in {FailureKind.BUDGET, FailureKind.CONFIG, FailureKind.CACHE}:
        return False
    return (
        bool(exc.retryable)
        or exc.kind is FailureKind.TIMEOUT
        or (
            exc.kind is FailureKind.HTTP_STATUS
            and exc.status_code is not None
            and exc.status_code >= 500
        )
    )


def _retainable_incident_games(
    exc: IncidentsCompletenessError,
    schedule_by_id: Mapping[int, Mapping[str, Any]],
) -> Optional[list[int]]:
    """Games whose published incidents may be re-published (#WS-233-85).

    Only a finished game (schedule ``status == 6``) whose published rows the
    source dropped entirely is eligible. Any partial loss (some rows remain)
    or a game absent from this run's schedule is an unresolved source fact the
    caller must re-raise unchanged.
    """
    if not exc.published_batch_id or not exc.dropped_games:
        return None
    games: list[int] = []
    for game_id, (_before, after) in exc.dropped_games.items():
        row = schedule_by_id.get(int(game_id))
        status = row.get("status") if row is not None else None
        if after != 0 or row is None or status is None or int(status) != 6:
            return None
        games.append(int(game_id))
    return games


def _is_source_stage_statistics_unavailable(exc: WhoScoredTransportError) -> bool:
    """Recognise the legacy browser diagnostic for offline consumers only.

    Publication now requires persisted statistics HTML evidence instead.
    """
    return exc.kind is FailureKind.BROWSER and (
        "WhoScored page request header is unavailable." in str(exc)
    )


ACTIVE_SCHEDULE_CACHE_TTL = timedelta(hours=6)
# #1474: season and stage-calendar pages are re-read once a week.
WEEKLY_SCHEDULE_PAGE_CACHE_TTL = timedelta(days=7)
MIN_INITIAL_CATALOG_TOURNAMENTS = 100
SOURCE_PAGE_REQUEST_BURST_SIZE = 3
DEFAULT_STRUCTURED_REQUESTS_PER_MINUTE = 60
MAX_STRUCTURED_REQUESTS_PER_MINUTE = 60
STRUCTURED_REQUEST_BURST_SIZE = 4
STRUCTURED_PARSE_BATCH_SIZE = 8
PLAYER_STAGE_PAGINATION_BATCH_SIZE = 8
PROFILE_COMMIT_CHUNK_SIZE = 500
DEFAULT_CATALOG_REQUESTS_PER_MINUTE = 60
MAX_CATALOG_REQUESTS_PER_MINUTE = 60
CATALOG_REQUEST_BURST_SIZE = 4
TEAM_STAGE_STATISTICS_ENDPOINT = (
    "https://www.whoscored.com/statisticsfeed/1/getteamstatistics"
)
PLAYER_STAGE_STATISTICS_ENDPOINT = (
    "https://www.whoscored.com/statisticsfeed/1/getplayerstatistics"
)
TEAM_STAGE_STAT_TABS: tuple[tuple[str, str, str, str, str, str], ...] = (
    ("xg-teamstats", "summary", "xG", "false", "true", "false"),
)
PLAYER_STAGE_STAT_TABS: tuple[tuple[str, str, bool], ...] = (
    ("xg-stats", "summary", True),
)
# Existing offline capacity tooling imports these names. No Detailed request
# belongs to the xG collection policy.
TEAM_DETAILED_STAT_TABS: tuple = ()
PLAYER_DETAILED_STAT_TABS: tuple = ()
STAGE_XG_FEED_POLICY = "xg-only-v1"
STAGE_XG_REFRESH = timedelta(days=7)
STAGE_XG_TABLES = ("whoscored_team_stage_stats", "whoscored_player_stage_stats")


def structured_requests_per_minute_from_env(
    environ: Mapping[str, str] = os.environ,
) -> int:
    """Return the fail-closed per-task structured-source request ceiling."""

    raw = environ.get(
        "WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE",
        str(DEFAULT_STRUCTURED_REQUESTS_PER_MINUTE),
    )
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE must be an integer "
            f"between 1 and {MAX_STRUCTURED_REQUESTS_PER_MINUTE}"
        ) from exc
    if (
        str(raw).strip() != str(value)
        or not 1 <= value <= MAX_STRUCTURED_REQUESTS_PER_MINUTE
    ):
        raise ValueError(
            "WHOSCORED_STRUCTURED_REQUESTS_PER_MINUTE must be an integer "
            f"between 1 and {MAX_STRUCTURED_REQUESTS_PER_MINUTE}"
        )
    return value


def catalog_requests_per_minute_from_env(
    environ: Mapping[str, str] = os.environ,
) -> int:
    """Return the fail-closed catalog discovery request ceiling."""

    raw = environ.get(
        "WHOSCORED_CATALOG_REQUESTS_PER_MINUTE",
        str(DEFAULT_CATALOG_REQUESTS_PER_MINUTE),
    )
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "WHOSCORED_CATALOG_REQUESTS_PER_MINUTE must be an integer "
            f"between 1 and {MAX_CATALOG_REQUESTS_PER_MINUTE}"
        ) from exc
    if (
        str(raw).strip() != str(value)
        or not 1 <= value <= MAX_CATALOG_REQUESTS_PER_MINUTE
    ):
        raise ValueError(
            "WHOSCORED_CATALOG_REQUESTS_PER_MINUTE must be an integer "
            f"between 1 and {MAX_CATALOG_REQUESTS_PER_MINUTE}"
        )
    return value


@dataclass
class EntityResult:
    entity: str
    scope: str
    attempted: int = 0
    succeeded: int = 0
    skipped: int = 0
    retryable: list[str] = field(default_factory=list)
    terminal: list[str] = field(default_factory=list)
    tables: list[str] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    committed_batches: dict[str, list[str]] = field(default_factory=dict)
    attempted_snapshots: dict[str, dict[str, Any]] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    traffic: dict[str, Any] = field(default_factory=dict)

    @property
    def status(self) -> str:
        if self.errors:
            return "failed"
        if self.retryable:
            return "retryable"
        return "success"

    def as_dict(self) -> dict[str, Any]:
        return {
            "entity": self.entity,
            "scope": self.scope,
            "status": self.status,
            "attempted": self.attempted,
            "succeeded": self.succeeded,
            "skipped": self.skipped,
            "retryable": list(self.retryable),
            "terminal": list(self.terminal),
            "tables": list(dict.fromkeys(self.tables)),
            "counts": dict(self.counts),
            "committed_batches": {
                str(kind): list(batch_ids)
                for kind, batch_ids in self.committed_batches.items()
            },
            "attempted_snapshots": {
                str(kind): dict(snapshot)
                for kind, snapshot in self.attempted_snapshots.items()
            },
            "metadata": dict(self.metadata),
            "errors": list(self.errors),
            "traffic": dict(self.traffic),
        }


SCHEDULE_STATUS_POSTPONED = 2
SCHEDULE_STATUS_PLAYED = 6


def _schedule_status(row: Mapping[str, Any]) -> Optional[int]:
    try:
        return int(row.get("status"))
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class _SeasonSchedule:
    """Merged season schedule of one scope (see ``_collect_season_schedule``)."""

    source_season_id: int
    today: date
    active: bool
    stage_rows: list[dict[str, Any]]
    schedule_by_id: dict[int, dict[str, Any]]
    incident_by_key: dict[str, dict[str, Any]]
    bet_by_key: dict[str, dict[str, Any]]
    season_dataset_rows: dict[str, list[Mapping[str, Any]]]
    season_dataset_statuses: dict[str, list[DatasetStatus]]
    raw_uris: list[str]
    payload_hashes: list[str]
    source_stage_absent: list[int] = field(default_factory=list)
    stage_statistics_urls: dict[int, str] = field(default_factory=dict)


@dataclass(frozen=True)
class _ScheduleMonthDocument:
    """One parsed ``schedule_month`` document with its per-game side tables."""

    target: RawTarget
    parser: Callable[[TransportResponse], Any]
    month: CalendarMonth
    closed: bool
    raw_index: int
    schedule: ParsedDataset
    incidents: Mapping[int, Sequence[Mapping[str, Any]]]
    bets: Mapping[int, Sequence[Mapping[str, Any]]]

    @classmethod
    def parse(cls, *, schedule: ParsedDataset, **fields: Any) -> _ScheduleMonthDocument:
        incidents: dict[int, list[Mapping[str, Any]]] = {}
        for incident in parse_schedule_incidents(schedule).rows:
            incidents.setdefault(int(incident["game_id"]), []).append(incident)
        bets: dict[int, list[Mapping[str, Any]]] = {}
        for bet in parse_schedule_bets(schedule).rows:
            bets.setdefault(int(bet["game_id"]), []).append(bet)
        return cls(schedule=schedule, incidents=incidents, bets=bets, **fields)


def _schedule_game_owners(
    documents: Sequence[_ScheduleMonthDocument],
) -> dict[int, tuple[int, Mapping[str, Any]]]:
    """Choose the month document that owns each game (#1059).

    The owner is the document of the month containing the game's
    ``startTimeUtc``; among several such documents, or when none matches,
    the later one in traversal order wins.
    """

    owners: dict[int, tuple[int, Mapping[str, Any], bool]] = {}
    for index, document in enumerate(documents):
        for row in document.schedule.rows:
            game_id = int(row["game_id"])
            kickoff = row.get("date")
            in_month = isinstance(kickoff, datetime) and (
                kickoff.year,
                kickoff.month,
            ) == (document.month.year, document.month.month)
            previous = owners.get(game_id)
            if previous is None or in_month or not previous[2]:
                owners[game_id] = (index, row, in_month)
    return {game_id: (index, row) for game_id, (index, row, _) in owners.items()}


@dataclass(frozen=True)
class _ParsedFetchSpec:
    target: RawTarget
    parser: Callable[[TransportResponse], Any]
    content_type: str = "text/html"
    allow_cache: bool = True
    cache_ttl: Optional[timedelta] = None
    browser_bootstrap_url: Optional[str] = None
    page_factory: Optional[Callable[[int], _ParsedFetchSpec]] = None
    page_merger: Optional[
        Callable[[Sequence[PlayerStageStatisticsPage]], ParsedDataset]
    ] = None


def _resolve_raw_cache_allowance(
    raw_store: Any,
    target: RawTarget,
    *,
    allow_cache: bool,
    cache_ttl: Optional[timedelta],
) -> tuple[bool, Optional[RawObjectRecord]]:
    if not allow_cache:
        return False, None
    if cache_ttl is None:
        return True, None
    fresh_fn = (
        getattr(raw_store, "fresh_record", None)
        if not (
            "is_fresh" in type(raw_store).__dict__
            and "fresh_record" not in type(raw_store).__dict__
        )
        else None
    )
    if callable(fresh_fn):
        record = fresh_fn(target, max_age=cache_ttl)
        return (record is not None), record
    return bool(raw_store.is_fresh(target, max_age=cache_ttl)), None


class _TargetRawCache:
    """Bind transport's string cache hook to one typed raw target."""

    def __init__(
        self,
        store: WhoScoredRawStore,
        target: RawTarget,
        *,
        allow_load: bool,
        content_type: str,
        prefetched_record: Optional[RawObjectRecord] = None,
    ) -> None:
        self.backend = store
        self.target = target
        self.allow_load = allow_load
        self.content_type = content_type
        self.record: Optional[RawObjectRecord] = None
        self._prefetched_record = prefetched_record

    def load(self, key: str) -> Optional[CachedPayload]:
        if not self.allow_load or key != self.target.target_id:
            return None
        prefetched = self._prefetched_record
        self._prefetched_record = None
        try:
            if prefetched is not None:
                try:
                    content, record = self.backend.load_bytes(
                        self.target, record=prefetched
                    )
                except TypeError:
                    content, record = self.backend.load_bytes(self.target)
            else:
                content, record = self.backend.load_bytes(self.target)
        except RawObjectNotFound:
            return None
        self.record = record
        return CachedPayload(
            content=content,
            status_code=200,
            headers={},
            observed_at=record.fetched_at,
        )

    def store(self, key: str, payload: CachedPayload, sha256: str) -> None:
        if key != self.target.target_id:
            raise ValueError(f"raw cache key mismatch: {key!r}")
        record = self.backend.store_bytes(
            self.target,
            payload.content,
            content_type=self.content_type,
            charset="utf-8",
            fetched_at=payload.observed_at,
        )
        if record.content_hash != sha256:
            raise ValueError("raw store hash differs from transport hash")
        self.record = record

    @property
    def raw_uri(self) -> str:
        if self.record is None:
            raise RuntimeError("raw target has not been committed")
        return self.backend.object_uri(self.record.blob_key)


class _BatchRawCache:
    """Dispatch transport cache operations to independent typed raw targets."""

    def __init__(self, adapters: Sequence[_TargetRawCache]) -> None:
        self._adapters = {adapter.target.target_id: adapter for adapter in adapters}
        if len(self._adapters) != len(adapters):
            raise ValueError("batch raw targets must be unique")

    def load(self, key: str) -> Optional[CachedPayload]:
        try:
            adapter = self._adapters[key]
        except KeyError as exc:
            raise ValueError(f"unknown batch raw cache key: {key!r}") from exc
        return adapter.load(key)

    def store(self, key: str, payload: CachedPayload, sha256: str) -> None:
        try:
            adapter = self._adapters[key]
        except KeyError as exc:
            raise ValueError(f"unknown batch raw cache key: {key!r}") from exc
        adapter.store(key, payload, sha256)


class WhoScoredIngestService:
    """Coordinate discovery, transport, parsing and logical Iceberg commits."""

    def __init__(
        self,
        scope: CatalogSeason | WhoScoredScope,
        *,
        catalog: Optional[WhoScoredCatalog] = None,
        repository: Optional[WhoScoredRepository] = None,
        transport: Optional[WhoScoredTransport] = None,
        raw_store: Optional[WhoScoredRawStore] = None,
    ) -> None:
        self._owns_repository = repository is None
        self._owns_transport = transport is None
        self.repository = repository or WhoScoredRepository()
        self.transport = transport  # type: ignore[assignment]
        try:
            if catalog is None:
                try:
                    discovered = self.repository.load_discovered_catalog()
                    if not isinstance(discovered, WhoScoredCatalog):
                        raise TypeError(
                            "repository returned an invalid discovered catalog"
                        )
                    self.catalog = discovered
                except (LookupError, TypeError, AttributeError) as exc:
                    raise LookupError(
                        "WhoScored persisted discovery catalog is unavailable; "
                        "run the discovery workflow before constructing a scope service"
                    ) from exc
            else:
                self.catalog = catalog
            self.catalog_season = (
                scope
                if isinstance(scope, CatalogSeason)
                else self.catalog.resolve_scope(scope.competition_id, scope.season_id)
            )
            self.scope = self.catalog_season.scope
            self.competition = self.catalog.competition(self.scope.competition_id)
            self.raw_store = raw_store or WhoScoredRawStore.from_env(optional=False)
            self.transport = transport or WhoScoredTransport(
                flaresolverr_url=os.environ.get(
                    "FLARESOLVERR_URL", "http://flaresolverr:8191"
                ),
                context=TransportContext.from_env().request_context(
                    scope=self.scope.spec
                ),
            )
            from scrapers.utils.rate_limiter import RateLimiter

            self._rate_limiter = RateLimiter(
                max_requests=SOURCE_PAGE_REQUESTS_PER_MINUTE,
                window_seconds=60,
                burst_size=SOURCE_PAGE_REQUEST_BURST_SIZE,
            )
            self._structured_rate_limiter = RateLimiter(
                max_requests=structured_requests_per_minute_from_env(),
                window_seconds=60,
                burst_size=STRUCTURED_REQUEST_BURST_SIZE,
            )
            self._schema_ready = False
        except BaseException:
            if self._owns_transport and self.transport is not None:
                closer = getattr(self.transport, "close", None)
                if callable(closer):
                    try:
                        closer()
                    except Exception:
                        pass
            if self._owns_repository:
                repo_closer = getattr(self.repository, "close", None)
                if callable(repo_closer):
                    try:
                        repo_closer()
                    except Exception:
                        pass
            raise

    def _ensure_schema_once(self) -> None:
        if self._schema_ready or os.environ.get("WHOSCORED_SCHEMA_READY") == "1":
            return
        self.repository.ensure_schema()
        self._schema_ready = True

    def _fetch(
        self,
        target: RawTarget,
        *,
        validator: Callable[[TransportResponse], Optional[bool]],
        content_type: str = "text/html",
        allow_cache: bool = True,
        cache_ttl: Optional[timedelta] = None,
        browser_bootstrap_url: Optional[str] = None,
    ) -> tuple[TransportResponse, str]:
        """Singleflight one raw target, then re-check cache under the lock."""

        lock = getattr(self.raw_store, "target_lock", None)
        if callable(lock):
            try:
                with lock(target):
                    return self._fetch_unlocked(
                        target,
                        validator=validator,
                        content_type=content_type,
                        allow_cache=allow_cache,
                        cache_ttl=cache_ttl,
                        browser_bootstrap_url=browser_bootstrap_url,
                    )
            except RawTargetLockTimeout as exc:
                raise WhoScoredTransportError(
                    str(exc),
                    kind=FailureKind.CACHE,
                    url=target.canonical_url,
                    retryable=True,
                ) from exc
        # Lightweight discovery tests may inject a minimal raw-store seam.
        return self._fetch_unlocked(
            target,
            validator=validator,
            content_type=content_type,
            allow_cache=allow_cache,
            cache_ttl=cache_ttl,
            browser_bootstrap_url=browser_bootstrap_url,
        )

    def _fetch_unlocked(
        self,
        target: RawTarget,
        *,
        validator: Callable[[TransportResponse], Optional[bool]],
        content_type: str = "text/html",
        allow_cache: bool = True,
        cache_ttl: Optional[timedelta] = None,
        browser_bootstrap_url: Optional[str] = None,
    ) -> tuple[TransportResponse, str]:
        cache_load_allowed, prefetched_record = _resolve_raw_cache_allowance(
            self.raw_store,
            target,
            allow_cache=allow_cache,
            cache_ttl=cache_ttl,
        )
        adapter = _TargetRawCache(
            self.raw_store,
            target,
            allow_load=cache_load_allowed,
            content_type=content_type,
            prefetched_record=prefetched_record,
        )
        previous = self.transport.raw_cache
        self.transport.raw_cache = adapter
        try:
            response = self.transport.fetch(
                target.canonical_url,
                cache_key=target.target_id,
                validator=validator,
                before_network=self._rate_limiter.acquire,
                scope=(self.scope.spec if getattr(self, "scope", None) else "catalog"),
                entity=target.page_kind,
                browser_bootstrap_url=browser_bootstrap_url,
            )
        except WhoScoredTransportError as exc:
            # Validator/content failures are persisted by the transport before
            # they are raised. Carry that raw identity to the failure manifest
            # so a later parser version can replay it without network traffic.
            if adapter.record is not None:
                exc.payload_sha256 = adapter.record.content_hash
                exc.raw_uri = adapter.raw_uri
            raise
        finally:
            self.transport.raw_cache = previous
        return response, adapter.raw_uri

    def _fetch_parsed(
        self,
        target: RawTarget,
        *,
        parser: Callable[[TransportResponse], Any],
        content_type: str = "text/html",
        allow_cache: bool = True,
        cache_ttl: Optional[timedelta] = None,
        browser_bootstrap_url: Optional[str] = None,
    ) -> tuple[TransportResponse, str, Any]:
        """Run the parser exactly once as the transport validator."""
        holder: dict[str, Any] = {}

        def validate(response: TransportResponse) -> bool:
            try:
                holder["parsed"] = parser(response)
            except Exception as exc:
                raise WhoScoredParseError(
                    f"{target.target_id}: {type(exc).__name__}: {exc}"
                ) from exc
            return True

        response, raw_uri = self._fetch(
            target,
            validator=validate,
            content_type=content_type,
            allow_cache=allow_cache,
            cache_ttl=cache_ttl,
            browser_bootstrap_url=browser_bootstrap_url,
        )
        if "parsed" not in holder:
            raise WhoScoredParseError(
                f"validator did not parse raw target {target.target_id}"
            )
        return response, raw_uri, holder["parsed"]

    def _fetch_parsed_many(
        self, specs: Sequence[_ParsedFetchSpec]
    ) -> list[tuple[TransportResponse, str, Any]]:
        """Fetch and validate one atomic structured-feed group.

        Target locks are acquired in stable order, each raw target keeps its
        own cache object and parser validator, and no parsed result is returned
        until the transport has completed the full group.
        """

        items = tuple(specs)
        if not items:
            return []
        target_ids = [item.target.target_id for item in items]
        if len(set(target_ids)) != len(target_ids):
            raise WhoScoredParseError("structured feed targets must be unique")

        holders: list[dict[str, Any]] = [{} for _ in items]
        validators: list[Callable[[TransportResponse], bool]] = []
        for item, holder in zip(items, holders):

            def validate(
                response: TransportResponse,
                *,
                current=item,
                current_holder=holder,
            ) -> bool:
                try:
                    current_holder["parsed"] = current.parser(response)
                except Exception as exc:
                    raise WhoScoredParseError(
                        f"{current.target.target_id}: {type(exc).__name__}: {exc}"
                    ) from exc
                return True

            validators.append(validate)

        adapters: list[_TargetRawCache] = []

        def run_batch() -> list[TransportResponse]:
            nonlocal adapters
            # Freshness must be re-evaluated only after every target lock is
            # held. Another task may have completed this raw group while this
            # task was waiting; using a pre-lock snapshot would duplicate all
            # of its source requests.
            adapters = []
            for item in items:
                allow_load, prefetched_record = _resolve_raw_cache_allowance(
                    self.raw_store,
                    item.target,
                    allow_cache=item.allow_cache,
                    cache_ttl=item.cache_ttl,
                )
                adapters.append(
                    _TargetRawCache(
                        self.raw_store,
                        item.target,
                        allow_load=allow_load,
                        content_type=item.content_type,
                        prefetched_record=prefetched_record,
                    )
                )
            previous = self.transport.raw_cache
            self.transport.raw_cache = _BatchRawCache(adapters)
            try:
                return self.transport.fetch_many(
                    [
                        FetchRequest(
                            url=item.target.canonical_url,
                            cache_key=item.target.target_id,
                            validator=validator,
                            before_network=self._structured_rate_limiter.acquire,
                            scope=(
                                self.scope.spec
                                if getattr(self, "scope", None)
                                else "catalog"
                            ),
                            entity=item.target.page_kind,
                            browser_bootstrap_url=item.browser_bootstrap_url,
                        )
                        for item, validator in zip(items, validators)
                    ]
                )
            except WhoScoredTransportError as exc:
                matching = next(
                    (
                        adapter
                        for adapter in adapters
                        if adapter.target.canonical_url == exc.url
                        or adapter.target.target_id == getattr(exc, "cache_key", None)
                    ),
                    None,
                )
                if matching is not None and matching.record is not None:
                    exc.payload_sha256 = matching.record.content_hash
                    exc.raw_uri = matching.raw_uri
                raise
            finally:
                self.transport.raw_cache = previous

        lock = getattr(self.raw_store, "target_lock", None)
        try:
            if callable(lock):
                with ExitStack() as stack:
                    for item in sorted(items, key=lambda value: value.target.target_id):
                        stack.enter_context(lock(item.target))
                    responses = run_batch()
            else:
                responses = run_batch()
        except RawTargetLockTimeout as exc:
            raise WhoScoredTransportError(
                str(exc),
                kind=FailureKind.CACHE,
                url=items[0].target.canonical_url,
                retryable=True,
            ) from exc

        if len(responses) != len(items):
            raise WhoScoredParseError("structured feed transport batch is incomplete")
        parsed_results: list[tuple[TransportResponse, str, Any]] = []
        for item, holder, adapter, response in zip(items, holders, adapters, responses):
            if "parsed" not in holder:
                raise WhoScoredParseError(
                    f"validator did not parse raw target {item.target.target_id}"
                )
            parsed_results.append((response, adapter.raw_uri, holder["parsed"]))
        return parsed_results

    def _complete_player_statistics_pages(
        self,
        specs: Sequence[_ParsedFetchSpec],
        results: Sequence[tuple[TransportResponse, str, Any]],
    ) -> tuple[
        list[tuple[TransportResponse, str, Any]],
        list[tuple[TransportResponse, str]],
    ]:
        """Fetch every declared player-stat page and replace page-one envelopes."""

        if len(specs) != len(results):
            raise WhoScoredParseError("structured feed result/spec count mismatch")
        completed = list(results)
        additional_raw: list[tuple[TransportResponse, str]] = []
        for index, (spec, result) in enumerate(zip(specs, results)):
            first_response, first_uri, parsed = result
            if not isinstance(parsed, PlayerStageStatisticsPage):
                continue
            if spec.page_factory is None or spec.page_merger is None:
                raise WhoScoredParseError(
                    f"{spec.target.target_id} declared pagination without a handler"
                )
            if parsed.total_pages > MAX_PLAYER_STAGE_STAT_PAGES:
                raise WhoScoredParseError(
                    f"{spec.target.target_id} pagination exceeds its safety bound"
                )
            pages = [parsed]
            for first_page in range(
                2,
                parsed.total_pages + 1,
                PLAYER_STAGE_PAGINATION_BATCH_SIZE,
            ):
                stop_page = min(
                    parsed.total_pages + 1,
                    first_page + PLAYER_STAGE_PAGINATION_BATCH_SIZE,
                )
                next_specs = [
                    spec.page_factory(page_number)
                    for page_number in range(first_page, stop_page)
                ]
                for response, uri, next_page in self._fetch_parsed_many(next_specs):
                    if not isinstance(next_page, PlayerStageStatisticsPage):
                        raise WhoScoredParseError(
                            f"{spec.target.target_id} pagination ended before its "
                            f"declared {parsed.total_pages} pages"
                        )
                    pages.append(next_page)
                    additional_raw.append((response, uri))
            completed[index] = (
                first_response,
                first_uri,
                spec.page_merger(pages),
            )
        return completed, additional_raw

    @staticmethod
    def _entity_keyed(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        keyed: list[dict[str, Any]] = []
        seen: set[str] = set()
        for source in rows:
            row = dict(source)
            payload = json.dumps(
                row,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            )
            key = hashlib.sha256(payload.encode("utf-8")).hexdigest()
            if key in seen:
                continue
            seen.add(key)
            row["entity_key"] = key
            keyed.append(row)
        return keyed

    @staticmethod
    def _html_target(
        *, page_kind: str, target_id: str, url: str, source_ids: Mapping[str, str]
    ) -> RawTarget:
        return RawTarget(
            source="whoscored",
            page_kind=page_kind,
            target_id=target_id,
            canonical_url=url,
            source_ids=source_ids,
        )

    def _team_stage_statistics_spec(
        self,
        *,
        stage_id: int,
        source_season_id: int,
        active: bool,
        category: str,
        subcategory: str,
        sort_by: str,
        sort_ascending: str = "",
        inc_pens: str = "",
        against: str = "",
        detailed: bool = False,
        cache_ttl: Optional[timedelta],
        browser_bootstrap_url: str,
    ) -> _ParsedFetchSpec:
        params = {
            "category": category,
            "subcategory": subcategory,
            "statsAccumulationType": 0,
            "field": "Overall",
            "tournamentOptions": "",
            "timeOfTheGameStart": "",
            "timeOfTheGameEnd": "",
            "teamIds": "",
            "stageId": stage_id,
            "sortBy": sort_by,
            "sortAscending": sort_ascending,
            "page": "",
            "numberOfTeamsToPick": "",
            "isCurrent": str(active).lower(),
            "formation": "",
            "incPens": inc_pens,
            "against": against,
        }
        url = f"{TEAM_STAGE_STATISTICS_ENDPOINT}?{urlencode(params)}"
        family = "detailed:" if detailed else ""
        target = self._html_target(
            page_kind="team_stage_statistics",
            target_id=(
                f"whoscored:team-stats:{stage_id}:{family}{category}:{subcategory}"
            ),
            url=url,
            source_ids={
                "stage_id": str(stage_id),
                "category": category,
                "subcategory": subcategory,
            },
        )
        return _ParsedFetchSpec(
            target=target,
            parser=lambda response: parse_team_stage_statistics(
                response.content,
                scope=self.scope,
                stage_id=stage_id,
                source_season_id=source_season_id,
                source_category=category,
                source_subcategory=subcategory,
            ),
            content_type="application/json",
            cache_ttl=cache_ttl,
            browser_bootstrap_url=browser_bootstrap_url,
        )

    def _player_stage_statistics_spec(
        self,
        *,
        stage_id: int,
        source_season_id: int,
        active: bool,
        category: str,
        subcategory: str,
        sort_by: str = "Rating",
        inc_pens: bool = False,
        detailed: bool = False,
        page: int = 1,
        cache_ttl: Optional[timedelta],
        browser_bootstrap_url: str,
    ) -> _ParsedFetchSpec:
        params: dict[str, Any] = {
            "category": category,
            "subcategory": subcategory,
            "statsAccumulationType": 0,
            "isCurrent": str(active).lower(),
            "playerId": "",
            "teamIds": "",
            "matchId": "",
            "stageId": stage_id,
            "tournamentOptions": int(self.competition.tournament_id),
            "sortBy": sort_by,
            "sortAscending": "",
            "age": "",
            "ageComparisonType": "",
            "appearances": "",
            "appearancesComparisonType": "",
            "field": "Overall",
            "nationality": "",
            "positionOptions": "",
            "timeOfTheGameEnd": "",
            "timeOfTheGameStart": "",
            "isMinApp": "true",
            "page": int(page),
            "includeZeroValues": "true",
            "numberOfPlayersToPick": 5000,
        }
        if inc_pens:
            params["incPens"] = "true"
        url = f"{PLAYER_STAGE_STATISTICS_ENDPOINT}?{urlencode(params)}"
        family = "detailed:" if detailed else ""
        page_suffix = "" if int(page) == 1 else f":page:{int(page)}"
        target = self._html_target(
            page_kind="player_stage_statistics",
            target_id=(
                f"whoscored:player-stats:{stage_id}:{family}{category}:{subcategory}"
                f"{page_suffix}"
            ),
            url=url,
            source_ids={
                "stage_id": str(stage_id),
                "category": category,
                "subcategory": subcategory,
                "page": str(int(page)),
            },
        )
        return _ParsedFetchSpec(
            target=target,
            parser=lambda response: parse_player_stage_statistics_page(
                response.content,
                scope=self.scope,
                stage_id=stage_id,
                expected_page=int(page),
                source_season_id=source_season_id,
                source_category=category,
                source_subcategory=subcategory,
            ),
            content_type="application/json",
            cache_ttl=cache_ttl,
            browser_bootstrap_url=browser_bootstrap_url,
            page_factory=lambda next_page: self._player_stage_statistics_spec(
                stage_id=stage_id,
                source_season_id=source_season_id,
                active=active,
                category=category,
                subcategory=subcategory,
                sort_by=sort_by,
                inc_pens=inc_pens,
                detailed=detailed,
                page=next_page,
                cache_ttl=cache_ttl,
                browser_bootstrap_url=browser_bootstrap_url,
            ),
            page_merger=lambda pages: merge_player_stage_statistics_pages(
                pages,
                scope=self.scope,
                stage_id=stage_id,
                source_season_id=source_season_id,
                source_category=category,
                source_subcategory=subcategory,
            ),
        )

    @classmethod
    def discover_catalog(
        cls,
        *,
        as_of_date: date,
        repository: Optional[WhoScoredRepository] = None,
        transport: Optional[WhoScoredTransport] = None,
        raw_store: Optional[WhoScoredRawStore] = None,
        full_history: bool = False,
    ) -> EntityResult:
        """Discover and atomically publish the complete WhoScored catalog.

        The operation is intentionally resumable through raw targets.  It
        publishes nothing until every tournament/season/stage page required
        for the snapshot was parsed successfully.
        """
        if type(as_of_date) is not date:
            raise ValueError("as_of_date must be an exact date (not datetime)")
        as_of_iso = as_of_date.isoformat()
        result = EntityResult("catalog", "catalog", attempted=1)
        owns_repo = repository is None
        owns_transport = transport is None
        repo = repository or WhoScoredRepository()
        network = transport
        try:
            previous_generation: Optional[dict[str, Any]] = None
            try:
                previous_generation, previous_catalog = (
                    repo.load_catalog_generation_snapshot(
                        allow_legacy_parser_for_full_history=bool(full_history)
                    )
                )
            except LookupError:
                previous_catalog = None
            except Exception as exc:
                result.errors.append(f"catalog: {type(exc).__name__}: {exc}")
                if owns_repo:
                    repo_closer = getattr(repo, "close", None)
                    if callable(repo_closer):
                        try:
                            repo_closer()
                        except Exception:
                            logger.debug(
                                "discover_catalog repository close failed",
                                exc_info=True,
                            )
                return result
            store = raw_store or WhoScoredRawStore.from_env(optional=False)
            network = transport or WhoScoredTransport(
                flaresolverr_url=os.environ.get(
                    "FLARESOLVERR_URL", "http://flaresolverr:8191"
                ),
                context=TransportContext.from_env().request_context(
                    scope="catalog", entity="discovery"
                ),
            )
            bootstrap = cls.__new__(cls)
            bootstrap.repository = repo
            bootstrap.raw_store = store
            bootstrap.transport = network
            bootstrap.scope = None
            from scrapers.utils.rate_limiter import RateLimiter

            bootstrap._rate_limiter = RateLimiter(
                max_requests=catalog_requests_per_minute_from_env(),
                window_seconds=60,
                burst_size=CATALOG_REQUEST_BURST_SIZE,
            )
        except BaseException:
            if owns_transport and network is not None:
                closer = getattr(network, "close", None)
                if callable(closer):
                    try:
                        closer()
                    except Exception:
                        pass
            if owns_repo:
                repo_closer = getattr(repo, "close", None)
                if callable(repo_closer):
                    try:
                        repo_closer()
                    except Exception:
                        pass
            raise
        raw_inputs: list[dict[str, str]] = []
        root_raw_uri = ""
        # The first atomic snapshot must always contain historical stage
        # evidence.  Making that safety property automatic keeps the scheduled
        # production DAG bootstrappable; callers cannot accidentally publish a
        # latest-season-only catalog merely by omitting a one-time CLI flag.
        # Once a successful snapshot exists, ordinary discovery remains
        # incremental unless an explicit backfill requests full history.
        full_history = bool(full_history or previous_catalog is None)
        parent_catalog_batch_id: Optional[str] = None
        parent_catalog_payload_sha256: Optional[str] = None
        parent_catalog_raw_provenance_sha256: Optional[str] = None
        parent_generation_error: Optional[str] = None
        if not full_history:
            if previous_generation is None:
                parent_generation_error = (
                    "incremental catalog requires an exact parent generation"
                )
            else:
                parent_catalog_batch_id = str(
                    previous_generation.get("catalog_batch_id") or ""
                )
                parent_catalog_payload_sha256 = str(
                    previous_generation.get("catalog_payload_sha256") or ""
                )
                parent_catalog_raw_provenance_sha256 = str(
                    previous_generation.get("catalog_raw_provenance_sha256") or ""
                )
                if (
                    not parent_catalog_batch_id
                    or not _is_lower_sha256(parent_catalog_payload_sha256)
                    or not _is_lower_sha256(parent_catalog_raw_provenance_sha256)
                ):
                    parent_generation_error = (
                        "incremental catalog parent generation is incomplete"
                    )
        previous_activity: dict[tuple[str, int], bool] = {}
        previous_season_keys: set[tuple[str, int]] = set()
        previous_season_rows: dict[tuple[str, int], dict[str, Any]] = {}
        if previous_catalog is not None:
            for item in previous_catalog.all_scopes():
                if item.source_season_id is not None:
                    key = (item.scope.competition_id, int(item.source_season_id))
                    previous_activity[key] = bool(item.is_active)
                    previous_season_keys.add(key)
            for row in previous_catalog.to_rows().get("seasons", ()):
                if (
                    row.get("competition_id")
                    and row.get("source_season_id") is not None
                ):
                    previous_season_rows[
                        (str(row["competition_id"]), int(row["source_season_id"]))
                    ] = dict(row)

        def fetch_parsed(
            target: RawTarget,
            parser: Callable[[TransportResponse], Any],
            *,
            content_type: str = "text/html",
            cache_ttl: Optional[timedelta] = None,
        ) -> tuple[TransportResponse, str, Any]:
            parsed_holder: dict[str, Any] = {}

            def validate(response: TransportResponse) -> bool:
                try:
                    parsed_holder["value"] = parser(response)
                except Exception as exc:
                    raise WhoScoredParseError(
                        f"{target.target_id}: {type(exc).__name__}: {exc}"
                    ) from exc
                return True

            response, uri = bootstrap._fetch(
                target,
                validator=validate,
                content_type=content_type,
                allow_cache=True,
                cache_ttl=cache_ttl,
            )
            raw_inputs.append(
                {
                    "target_id": target.target_id,
                    "url": target.canonical_url,
                    "raw_uri": uri,
                    "sha256": response.sha256,
                    "as_of_date": as_of_iso,
                }
            )
            # The validator is the single parse. A raw-cache implementation
            # used by a test may omit validator execution, so fail closed.
            if "value" not in parsed_holder:
                raise WhoScoredParseError(
                    f"validator did not parse discovery target {target.target_id}"
                )
            return response, uri, parsed_holder["value"]

        try:
            if parent_generation_error is not None:
                raise RuntimeError(parent_generation_error)
            network.probe_egress()
            identity_catalog = WhoScoredCatalog.from_file()
            competition_aliases = {
                (int(item.region_id), int(item.tournament_id)): item.competition_id
                for item in identity_catalog.competitions
                if item.region_id is not None and item.tournament_id is not None
            }
            root_target = RawTarget(
                source="whoscored",
                page_kind="all_regions",
                target_id="whoscored:catalog:all-regions",
                canonical_url="https://www.whoscored.com/",
                source_ids={"catalog": "all-regions"},
            )
            _root_response, root_raw_uri, competitions_ds = fetch_parsed(
                root_target,
                lambda response: parse_all_regions(
                    response.content,
                    competition_aliases=competition_aliases,
                ),
                cache_ttl=timedelta(hours=24),
            )
            competition_rows = [dict(row) for row in competitions_ds.rows]
            minimum_tournaments = int(
                os.environ.get(
                    "WHOSCORED_CATALOG_MIN_TOURNAMENTS",
                    str(MIN_INITIAL_CATALOG_TOURNAMENTS),
                )
            )
            if minimum_tournaments < 1:
                raise ValueError("WHOSCORED_CATALOG_MIN_TOURNAMENTS must be positive")
            if previous_catalog is None and len(competition_rows) < minimum_tournaments:
                raise WhoScoredParseError(
                    "allRegions catalog is implausibly small: "
                    f"{len(competition_rows)} tournaments, minimum={minimum_tournaments}"
                )
            if previous_catalog is not None:
                previous_competition_keys = {
                    (item.region_id, item.tournament_id)
                    for item in previous_catalog.competitions
                    if item.region_id is not None and item.tournament_id is not None
                }
                current_competition_keys = {
                    (int(row["region_id"]), int(row["tournament_id"]))
                    for row in competition_rows
                    if row.get("region_id") is not None
                    and row.get("tournament_id") is not None
                }
                missing_competitions = sorted(
                    previous_competition_keys - current_competition_keys
                )
                if missing_competitions:
                    raise WhoScoredParseError(
                        "allRegions catalog lost previously published tournaments: "
                        + ", ".join(
                            f"{region_id}/{tournament_id}"
                            for region_id, tournament_id in missing_competitions[:20]
                        )
                    )
            season_rows: list[dict[str, Any]] = []
            stage_rows: list[dict[str, Any]] = []
            classification_schedule_rows: list[dict[str, Any]] = []
            activity_expected: set[tuple[str, int]] = set()
            activity_evidence: set[tuple[str, int]] = set()
            historical_stage_expected: set[tuple[str, int]] = set()
            historical_stage_evidence: set[tuple[str, int]] = set()
            visited_season_keys: set[tuple[str, int]] = set()
            menu_absent_seasons: dict[tuple[str, int], dict[str, Any]] = {}

            for competition in competition_rows:
                competition_id = str(competition["competition_id"])
                region_id = int(competition["region_id"])
                tournament_id = int(competition["tournament_id"])
                # Names/source metadata already give a definitive exclusion
                # for women, youth and reserve tournaments. Keep those rows in
                # the auditable catalog without spending more requests. A
                # technical override is different: fetch its current
                # season/stage evidence so the snapshot-bound duplicate audit
                # can revalidate it instead of trusting a stale registry entry.
                if str(competition.get("eligibility", "")) in {
                    TournamentEligibility.EXCLUDED_WOMEN.value,
                    TournamentEligibility.EXCLUDED_YOUTH.value,
                    TournamentEligibility.EXCLUDED_RESERVE.value,
                }:
                    continue
                tournament_url = urljoin(
                    "https://www.whoscored.com/",
                    str(
                        competition.get("tournament_url")
                        or (f"/Regions/{region_id}/Tournaments/{tournament_id}")
                    ),
                )
                tournament_target = bootstrap._html_target(
                    page_kind="tournament_seasons",
                    target_id=f"whoscored:tournament:{region_id}:{tournament_id}",
                    url=tournament_url,
                    source_ids={
                        "competition_id": competition_id,
                        "region_id": str(region_id),
                        "tournament_id": str(tournament_id),
                    },
                )
                _, _, seasons_ds = fetch_parsed(
                    tournament_target,
                    lambda response, row=competition: parse_tournament_seasons(
                        response.text, competition_row=row
                    ),
                    cache_ttl=(
                        ACTIVE_SCHEDULE_CACHE_TTL
                        if any(
                            active
                            for (
                                known_competition,
                                _,
                            ), active in previous_activity.items()
                            if known_competition == competition_id
                        )
                        else timedelta(days=7)
                    ),
                )
                tournament_seasons = [dict(row) for row in seasons_ds.rows]
                season_rows.extend(tournament_seasons)

                # ``selected`` is merely WhoScored's dropdown default.  It is
                # retained as source metadata, while activity is derived from
                # the actual fixture horizon below.
                # Keep WhoScored's dropdown order.  The canonical split-year
                # token wraps at the century boundary (``9900`` -> ``0001``),
                # so lexical ordering can put 1999/00 ahead of 2025/26 and make
                # a future-edition fallback silently select ancient fixtures.
                recognizable_seasons = [
                    row
                    for row in tournament_seasons
                    if row.get("season_id")
                    and row.get("season_format")
                    and row.get("source_season_id")
                ]
                default_seasons = [
                    row
                    for row in recognizable_seasons
                    if row.get("source_selected") is True
                ]
                activity_seasons: list[dict[str, Any]] = []
                activity_ids: set[int] = set()
                for row in (*default_seasons, *recognizable_seasons):
                    source_id = int(row["source_season_id"])
                    if source_id not in activity_ids:
                        activity_ids.add(source_id)
                        activity_seasons.append(row)
                for row in recognizable_seasons:
                    row["is_active"] = False
                requires_stage_backfill = full_history or any(
                    (competition_id, int(row["source_season_id"]))
                    not in previous_season_keys
                    for row in recognizable_seasons
                )
                ordered_seasons = list(activity_seasons)
                if requires_stage_backfill:
                    ordered_seasons.extend(
                        row
                        for row in recognizable_seasons
                        if int(row["source_season_id"]) not in activity_ids
                    )
                activity_search_complete = False
                pending_fixture_evidence: dict[tuple[str, int], dict[str, Any]] = {}
                for season in ordered_seasons:
                    source_season_id = int(season["source_season_id"])
                    activity_candidate = (
                        not activity_search_complete
                        and source_season_id in activity_ids
                    )
                    scope = WhoScoredScope(
                        competition_id,
                        str(season["season_id"]),
                        SeasonFormat.coerce(str(season["season_format"])),
                    )
                    key = (competition_id, source_season_id)
                    visited_season_keys.add(key)
                    if activity_candidate:
                        activity_expected.add(key)
                    if requires_stage_backfill:
                        historical_stage_expected.add(key)
                    previously_active = previous_activity.get(key)
                    previous_row = previous_season_rows.get(key)
                    previous_end: Optional[date] = None
                    if previous_row is not None and previous_row.get("end"):
                        try:
                            previous_end = date.fromisoformat(
                                str(previous_row["end"])[:10]
                            )
                        except ValueError:
                            previous_end = None
                    season_frozen_closed = (
                        not full_history
                        and previously_active is False
                        and previous_end is not None
                        and previous_end < as_of_date - timedelta(days=45)
                    )
                    mutable_ttl = (
                        None
                        if season_frozen_closed
                        else (
                            ACTIVE_SCHEDULE_CACHE_TTL
                            if previously_active is not False
                            else timedelta(days=7)
                        )
                    )
                    season_target = stage_page_target(
                        scope,
                        region_id=region_id,
                        tournament_id=tournament_id,
                        source_season_id=source_season_id,
                    )
                    try:
                        _, _, season_page = fetch_parsed(
                            season_target,
                            lambda response, current_scope=scope, source_id=source_season_id: (
                                parse_season_page(
                                    response.text,
                                    scope=current_scope,
                                    region_id=region_id,
                                    tournament_id=tournament_id,
                                    source_season_id=source_id,
                                )
                            ),
                            cache_ttl=mutable_ttl if activity_candidate else None,
                        )
                    except WhoScoredTransportError as exc:
                        if (
                            exc.kind is not FailureKind.HTTP_STATUS
                            or exc.status_code not in {403, 404}
                        ):
                            raise
                        season.update(
                            {
                                "is_active": False,
                                "eligibility": (
                                    TournamentEligibility.SOURCE_UNAVAILABLE.value
                                ),
                                "classification_reason": (
                                    f"season_stage_page_http_{exc.status_code}"
                                ),
                            }
                        )
                        activity_expected.discard(key)
                        historical_stage_expected.discard(key)
                        continue
                    current_stages = [dict(row) for row in season_page.stages.rows]
                    stage_rows.extend(current_stages)
                    if current_stages:
                        historical_stage_evidence.add(key)
                    else:
                        season.update(
                            {
                                "is_active": False,
                                "eligibility": (
                                    TournamentEligibility.SOURCE_UNAVAILABLE.value
                                ),
                                "classification_reason": "season_stage_list_empty",
                            }
                        )
                        activity_expected.discard(key)
                        historical_stage_expected.discard(key)
                        continue

                    if not activity_candidate:
                        continue
                    activity_dates: list[date] = []
                    schedule_source_unavailable = False
                    calendar_months_observed = False
                    try:
                        for stage in current_stages:
                            stage_id = int(stage["stage_id"])
                            calendar_target = bootstrap._html_target(
                                page_kind="stage_calendar",
                                target_id=f"whoscored:calendar:{stage_id}",
                                url=urljoin(
                                    "https://www.whoscored.com/",
                                    str(
                                        stage.get("source_url")
                                        or (
                                            f"/Regions/{region_id}/Tournaments/{tournament_id}"
                                            f"/Seasons/{source_season_id}/Stages/{stage_id}"
                                        )
                                    ),
                                ),
                                source_ids={"stage_id": str(stage_id)},
                            )
                            _, _, months = fetch_parsed(
                                calendar_target,
                                lambda response: parse_calendar_months(response.text),
                                cache_ttl=mutable_ttl,
                            )
                            ordered_months = tuple(sorted(set(months)))
                            calendar_months_observed = calendar_months_observed or bool(
                                ordered_months
                            )
                            month_records: dict[
                                tuple[int, int], list[dict[str, Any]]
                            ] = {}
                            # The latest non-empty month proves the end of the
                            # fixture interval; the earliest proves its start.
                            # This distinguishes a current long qualification
                            # from a not-yet-started future edition without
                            # downloading every intervening month.
                            for month_search in (
                                reversed(ordered_months),
                                iter(ordered_months),
                            ):
                                for month in month_search:
                                    month_key = (month.year, month.month)
                                    if month_key not in month_records:
                                        month_target = schedule_month_target(
                                            stage_id, month.year, month.month
                                        )
                                        _, _, schedule_ds = fetch_parsed(
                                            month_target,
                                            lambda response, current_scope=scope, current_stage=stage_id, current_stage_row=stage: (
                                                parse_schedule_json(
                                                    response.content,
                                                    scope=current_scope,
                                                    stage_id=current_stage,
                                                    stage=current_stage_row.get(
                                                        "stage_name"
                                                    )
                                                    or current_stage_row.get("stage"),
                                                )
                                            ),
                                            content_type="application/json",
                                            cache_ttl=mutable_ttl,
                                        )
                                        schedule_records = [
                                            dict(row) for row in schedule_ds.rows
                                        ]
                                        month_records[month_key] = schedule_records
                                        classification_schedule_rows.extend(
                                            schedule_records
                                        )
                                        for record in schedule_records:
                                            value = record.get("date")
                                            try:
                                                parsed_date = (
                                                    value.date()
                                                    if isinstance(value, datetime)
                                                    else date.fromisoformat(
                                                        str(value)[:10]
                                                    )
                                                )
                                            except (TypeError, ValueError):
                                                continue
                                            activity_dates.append(parsed_date)
                                    if month_records[month_key]:
                                        break
                    except WhoScoredTransportError as exc:
                        if (
                            exc.kind is not FailureKind.HTTP_STATUS
                            or exc.status_code not in {403, 404}
                        ):
                            raise
                        activity_dates = []
                        schedule_source_unavailable = True

                    if activity_dates:
                        for (
                            pending_key,
                            pending_season,
                        ) in pending_fixture_evidence.items():
                            pending_season.update(
                                {
                                    "is_active": False,
                                    "eligibility": (
                                        TournamentEligibility.SOURCE_UNAVAILABLE.value
                                    ),
                                    "classification_reason": (
                                        "newer_season_has_no_fixture_date_evidence"
                                    ),
                                }
                            )
                            activity_expected.discard(pending_key)
                        pending_fixture_evidence.clear()
                        activity_evidence.add(key)
                        first_fixture = min(activity_dates)
                        last_fixture = max(activity_dates)
                        season["start"] = first_fixture.isoformat()
                        season["end"] = last_fixture.isoformat()
                        season["is_active"] = (
                            first_fixture - timedelta(days=45)
                            <= as_of_date
                            <= last_fixture + timedelta(days=45)
                        )
                        if season["is_active"]:
                            activity_search_complete = True
                            if not requires_stage_backfill:
                                break
                        elif last_fixture < as_of_date - timedelta(days=45):
                            # Source order is newest-first. Once the first
                            # accessible edition has ended, every following
                            # edition is historical and cannot be active.
                            activity_search_complete = True
                            if not requires_stage_backfill:
                                break
                    elif schedule_source_unavailable or not calendar_months_observed:
                        season.update(
                            {
                                "is_active": False,
                                "eligibility": (
                                    TournamentEligibility.SOURCE_UNAVAILABLE.value
                                ),
                                "classification_reason": (
                                    "season_has_no_accessible_fixture_date_evidence"
                                    if schedule_source_unavailable
                                    else "season_stage_calendars_empty"
                                ),
                            }
                        )
                        activity_expected.discard(key)
                    else:
                        # Keep the candidate unresolved until an older source
                        # season proves that this is merely a not-yet-started
                        # edition. If no fallback supplies fixture dates, the
                        # final completeness pass quarantines the catalog.
                        pending_fixture_evidence[key] = season

            if previous_catalog is not None:
                # Normal discovery stops after the active edition. Preserve
                # the last published evidence for untouched historical rows;
                # otherwise a previously explicit source_unavailable season
                # reverts to parent=included without stage evidence.
                for season in season_rows:
                    if (
                        not season.get("competition_id")
                        or season.get("source_season_id") is None
                    ):
                        continue
                    key = (
                        str(season["competition_id"]),
                        int(season["source_season_id"]),
                    )
                    previous = previous_season_rows.get(key)
                    if previous is None or key in visited_season_keys:
                        continue
                    for field in (
                        "start",
                        "end",
                        "eligibility",
                        "classification_reason",
                    ):
                        season[field] = previous.get(field)
                    if (
                        previous.get("eligibility")
                        == TournamentEligibility.SOURCE_UNAVAILABLE.value
                    ):
                        season["is_active"] = False
                    else:
                        try:
                            previous_start = (
                                date.fromisoformat(str(previous["start"])[:10])
                                if previous.get("start")
                                else None
                            )
                            previous_end = (
                                date.fromisoformat(str(previous["end"])[:10])
                                if previous.get("end")
                                else None
                            )
                        except ValueError:
                            previous_start = previous_end = None
                        season["is_active"] = bool(
                            (previous_start is not None or previous_end is not None)
                            and (
                                previous_start is None
                                or previous_start - timedelta(days=45) <= as_of_date
                            )
                            and (
                                previous_end is None
                                or as_of_date <= previous_end + timedelta(days=45)
                            )
                        )
                current_season_keys = {
                    (str(row.get("competition_id")), int(row["source_season_id"]))
                    for row in season_rows
                    if row.get("competition_id")
                    and row.get("source_season_id") is not None
                }
                missing_seasons = sorted(previous_season_keys - current_season_keys)
                for key in missing_seasons:
                    previous = previous_season_rows.get(key)
                    if previous is None:
                        raise WhoScoredParseError(
                            "tournament season menus lost previously published "
                            f"seasons: {key[0]}/{key[1]}"
                        )
                    # WhoScored silently drops junk menu entries (e.g. World
                    # Cup "2000/2001"). Keep the published evidence instead of
                    # failing discovery; the row becomes inactive and says why.
                    retained = dict(previous)
                    retained["is_active"] = False
                    retained["classification_reason"] = "source_menu_absent"
                    season_rows.append(retained)
                    menu_absent_seasons[key] = retained
                if menu_absent_seasons:
                    logger.warning(
                        "tournament season menus no longer list previously "
                        "published seasons; retained as source_menu_absent: %s",
                        ", ".join(
                            f"{competition_id}/{source_season_id}"
                            for competition_id, source_season_id in menu_absent_seasons
                        ),
                    )

            if previous_catalog is not None and (
                not full_history or menu_absent_seasons
            ):
                existing_stage_rows = [
                    row
                    for row in previous_catalog.to_rows().get("stages", ())
                    if not full_history
                    or (
                        str(row.get("competition_id") or ""),
                        int(row["source_season_id"])
                        if row.get("source_season_id") is not None
                        else -1,
                    )
                    in menu_absent_seasons
                ]
                stage_keys = {
                    (
                        row.get("competition_id"),
                        row.get("source_season_id"),
                        row.get("stage_id"),
                    )
                    for row in stage_rows
                }
                for row in existing_stage_rows:
                    key = (
                        row.get("competition_id"),
                        row.get("source_season_id"),
                        row.get("stage_id"),
                    )
                    if key not in stage_keys:
                        stage_rows.append(dict(row))
                        stage_keys.add(key)

            if previous_catalog is not None:
                previous_stage_keys = {
                    (
                        str(row.get("competition_id") or ""),
                        int(row["source_season_id"]),
                        int(row["stage_id"]),
                    )
                    for row in previous_catalog.to_rows().get("stages", ())
                    if row.get("competition_id")
                    and row.get("source_season_id") is not None
                    and row.get("stage_id") is not None
                }
                current_stage_keys = {
                    (
                        str(row.get("competition_id") or ""),
                        int(row["source_season_id"]),
                        int(row["stage_id"]),
                    )
                    for row in stage_rows
                    if row.get("competition_id")
                    and row.get("source_season_id") is not None
                    and row.get("stage_id") is not None
                }
                missing_stages = sorted(previous_stage_keys - current_stage_keys)
                if missing_stages:
                    raise WhoScoredParseError(
                        "season stage menus lost previously published stages: "
                        + ", ".join(
                            f"{competition_id}/{source_season_id}/{stage_id}"
                            for competition_id, source_season_id, stage_id in missing_stages[
                                :20
                            ]
                        )
                    )

            resolved_rows = apply_schedule_classification(
                {
                    "competitions": competition_rows,
                    "seasons": season_rows,
                    "stages": stage_rows,
                },
                classification_schedule_rows,
            )
            if menu_absent_seasons:
                # Parent inheritance rewrites ordinary reasons to
                # ``parent:*``; restore the published eligibility and the
                # explicit menu-absence reason for retained seasons.
                retained_seasons: list[dict[str, Any]] = []
                for source in resolved_rows["seasons"]:
                    row = dict(source)
                    retained = menu_absent_seasons.get(
                        (
                            str(row.get("competition_id") or ""),
                            int(row["source_season_id"])
                            if row.get("source_season_id") is not None
                            else -1,
                        )
                    )
                    if retained is not None:
                        row.update(
                            {
                                "is_active": False,
                                "eligibility": retained.get("eligibility"),
                                "classification_reason": "source_menu_absent",
                            }
                        )
                    retained_seasons.append(row)
                resolved_rows = {**resolved_rows, "seasons": tuple(retained_seasons)}
            missing_activity_evidence = activity_expected - activity_evidence
            missing_stage_evidence = (
                historical_stage_expected - historical_stage_evidence
            )
            if missing_activity_evidence or missing_stage_evidence:
                resolved_seasons: list[dict[str, Any]] = []
                for source in resolved_rows["seasons"]:
                    row = dict(source)
                    key = (
                        str(row.get("competition_id") or ""),
                        int(row["source_season_id"])
                        if row.get("source_season_id") is not None
                        else -1,
                    )
                    if key in missing_activity_evidence:
                        row.update(
                            {
                                "is_active": None,
                                "eligibility": "quarantined",
                                "classification_reason": (
                                    "active_candidate_has_no_fixture_date_evidence"
                                ),
                            }
                        )
                    elif key in missing_stage_evidence:
                        row.update(
                            {
                                "eligibility": "quarantined",
                                "classification_reason": (
                                    "historical_season_has_no_stage_evidence"
                                ),
                            }
                        )
                    resolved_seasons.append(row)
                resolved_rows = {
                    **resolved_rows,
                    "seasons": tuple(resolved_seasons),
                }
                exceptional_seasons = {
                    (
                        str(row.get("competition_id") or ""),
                        int(row["source_season_id"]),
                    ): (
                        str(row.get("eligibility")),
                        str(row.get("classification_reason") or "season_unclassified"),
                    )
                    for row in resolved_seasons
                    if row.get("source_season_id") is not None
                    and row.get("eligibility")
                    in {
                        TournamentEligibility.QUARANTINED.value,
                        TournamentEligibility.SOURCE_UNAVAILABLE.value,
                    }
                }
                resolved_stages: list[dict[str, Any]] = []
                for source in resolved_rows["stages"]:
                    row = dict(source)
                    key = (
                        str(row.get("competition_id") or ""),
                        int(row["source_season_id"])
                        if row.get("source_season_id") is not None
                        else -1,
                    )
                    disposition = exceptional_seasons.get(key)
                    if disposition is not None:
                        row["eligibility"], reason = disposition
                        row["classification_reason"] = f"season:{reason}"
                    resolved_stages.append(row)
                resolved_rows = {
                    **resolved_rows,
                    "stages": tuple(resolved_stages),
                }
            resolved_rows = canonical_catalog_rows(resolved_rows)
            discovered = WhoScoredCatalog.from_rows(resolved_rows)
            eligible_without_stages = sorted(
                season.scope.spec
                for season in discovered.enabled_scopes()
                if not season.stage_ids
            )
            catalog_payload_sha256_value = catalog_payload_sha256(resolved_rows)
            technical_audit = build_technical_exclusion_audit(
                resolved_rows,
                source_snapshot_sha256=_root_response.sha256,
            )
            technical_audit_payload = json.dumps(
                technical_audit,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
            technical_audit_sha256 = hashlib.sha256(technical_audit_payload).hexdigest()
            # A discovery batch represents both the parsed catalog and the
            # immutable raw observations that produced it.  Hashing only the
            # parser output makes a source refresh whose semantics are
            # unchanged reuse the old batch id while presenting different
            # ``raw_inputs_json`` to the repository.  The repository then
            # correctly rejects that ambiguous provenance as a conflict.
            # Normalize the list once and use the exact same order for both
            # identity and persistence.
            raw_inputs = list(canonical_catalog_raw_inputs(raw_inputs))
            raw_inputs_payload = json.dumps(
                raw_inputs,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            raw_inputs_sha256 = catalog_raw_provenance_sha256(raw_inputs)
            discovery_mode = "full_history" if full_history else "incremental"
            batch_identity = (
                f"{PARSER_VERSION}\0{discovery_mode}\0"
                f"{catalog_payload_sha256_value}\0{raw_inputs_sha256}\0"
                f"{technical_audit_sha256}\0{as_of_iso}\0"
                f"{parent_catalog_batch_id or ''}\0"
                f"{parent_catalog_payload_sha256 or ''}\0"
                f"{parent_catalog_raw_provenance_sha256 or ''}"
            )
            discovery_batch_id = (
                "wsc2-" + hashlib.sha256(batch_identity.encode("utf-8")).hexdigest()
            )
            technical_audit_descriptor: Optional[dict[str, Any]] = None
            result.metadata.update(
                {
                    "catalog_batch_id": discovery_batch_id,
                    "catalog_payload_sha256": catalog_payload_sha256_value,
                    "catalog_raw_provenance_sha256": raw_inputs_sha256,
                    "catalog_as_of_date": as_of_iso,
                    "catalog_source_snapshot_sha256": _root_response.sha256,
                    "technical_exclusion_audit_sha256": technical_audit_sha256,
                    "technical_exclusion_audit": technical_audit,
                    "parent_catalog_batch_id": parent_catalog_batch_id,
                    "parent_catalog_payload_sha256": (parent_catalog_payload_sha256),
                    "parent_catalog_raw_provenance_sha256": (
                        parent_catalog_raw_provenance_sha256
                    ),
                }
            )
            if hasattr(store, "store_bytes") and hasattr(store, "object_uri"):
                technical_audit_target = RawTarget(
                    source="whoscored",
                    page_kind="catalog_technical_audit",
                    target_id=(
                        f"whoscored:catalog-technical-audit:{discovery_batch_id}"
                    ),
                    canonical_url=(
                        "https://www.whoscored.com/catalog/technical-audit/"
                        f"{discovery_batch_id}"
                    ),
                    source_ids={"discovery_batch_id": discovery_batch_id},
                )
                technical_audit_record = store.store_bytes(
                    technical_audit_target,
                    technical_audit_payload,
                    content_type="application/json",
                    charset="utf-8",
                    fetcher_version=PARSER_VERSION,
                )
                technical_audit_uri = store.object_uri(technical_audit_record.blob_key)
                technical_audit_descriptor = {
                    "target_id": technical_audit_target.target_id,
                    "raw_uri": technical_audit_uri,
                    "payload_sha256": technical_audit_sha256,
                    "audit_type": technical_audit["audit_type"],
                    "source_snapshot_sha256": _root_response.sha256,
                    "candidate_count": technical_audit["candidate_count"],
                    "unresolved_candidate_count": technical_audit[
                        "unresolved_candidate_count"
                    ],
                    "as_of_date": as_of_iso,
                    "encoding": "application/json+gzip",
                }
                result.metadata["technical_exclusion_audit_uri"] = technical_audit_uri
            quarantined_by_kind: dict[str, int] = {}
            quarantined_by_reason: dict[str, int] = {}
            quarantined_competition_ids: set[str] = set()
            for quarantine in discovered.quarantined:
                kind = str(quarantine.get("record_type") or "unknown")
                reason = str(
                    quarantine.get("classification_reason") or "reason_missing"
                )
                competition_id = str(quarantine.get("competition_id") or "")
                if competition_id:
                    quarantined_competition_ids.add(competition_id)
                quarantined_by_kind[kind] = quarantined_by_kind.get(kind, 0) + 1
                quarantined_by_reason[reason] = quarantined_by_reason.get(reason, 0) + 1
            result.counts.update(
                {
                    "competitions": len(competition_rows),
                    "eligible_competitions": sum(
                        item.whoscored_enabled for item in discovered.competitions
                    ),
                    "excluded_women": sum(
                        str(row.get("eligibility")) == "excluded_women"
                        for row in resolved_rows["competitions"]
                    ),
                    "excluded_youth": sum(
                        str(row.get("eligibility")) == "excluded_youth"
                        for row in resolved_rows["competitions"]
                    ),
                    "excluded_reserve": sum(
                        str(row.get("eligibility")) == "excluded_reserve"
                        for row in resolved_rows["competitions"]
                    ),
                    "excluded_technical": sum(
                        str(row.get("eligibility")) == "excluded_technical"
                        for row in resolved_rows["competitions"]
                    ),
                    "technical_duplicate_candidates": int(
                        technical_audit["candidate_count"]
                    ),
                    "unresolved_technical_duplicate_candidates": int(
                        technical_audit["unresolved_candidate_count"]
                    ),
                    "seasons": len(season_rows),
                    "source_unavailable_seasons": sum(
                        str(row.get("eligibility")) == "source_unavailable"
                        for row in resolved_rows["seasons"]
                    ),
                    "stages": len(stage_rows),
                    "eligible_scopes": len(discovered.eligible_scopes()),
                    "active_scopes": sum(
                        item.eligibility is TournamentEligibility.INCLUDED
                        and item.is_active is True
                        for item in discovered.all_scopes()
                    ),
                    "quarantined": len(discovered.quarantined),
                    "quarantined_competitions": quarantined_by_kind.get(
                        "competition", 0
                    ),
                    "quarantined_seasons": quarantined_by_kind.get("season", 0),
                    "quarantined_stages": quarantined_by_kind.get("stage", 0),
                    "quarantined_unique_competitions": len(quarantined_competition_ids),
                    "quarantine_reasons": len(quarantined_by_reason),
                    "eligible_seasons_without_stages": len(eligible_without_stages),
                    "full_history": int(full_history),
                }
            )
            result.tables.extend(
                [
                    "iceberg.bronze.whoscored_competitions",
                    "iceberg.bronze.whoscored_seasons",
                    "iceberg.bronze.whoscored_stages",
                    "iceberg.bronze.whoscored_catalog_manifest",
                ]
            )
            if (
                discovered.quarantined
                or eligible_without_stages
                or technical_audit["unresolved_candidate_count"]
            ):
                result.succeeded = 0
                problems: list[str] = []
                if discovered.quarantined:
                    reason_summary = ", ".join(
                        f"{reason}={count}"
                        for reason, count in sorted(quarantined_by_reason.items())
                    )
                    samples = []
                    for quarantine in discovered.quarantined:
                        if len(samples) >= 10:
                            break
                        identity = "/".join(
                            str(value)
                            for value in (
                                quarantine.get("record_type"),
                                quarantine.get("competition_id"),
                                quarantine.get("source_season_id"),
                                quarantine.get("stage_id"),
                            )
                            if value not in (None, "")
                        )
                        if identity and identity not in samples:
                            samples.append(identity)
                    problems.append(
                        f"{len(discovered.quarantined)} quarantined records "
                        f"across {len(quarantined_competition_ids)} competitions "
                        f"({reason_summary}; samples: {', '.join(samples)})"
                    )
                if eligible_without_stages:
                    problems.append(
                        f"{len(eligible_without_stages)} eligible seasons without stages "
                        f"({', '.join(eligible_without_stages[:10])})"
                    )
                if technical_audit["unresolved_candidate_count"]:
                    unresolved_samples = [
                        f"{item['candidate_type']}:{item['candidate_key']}"
                        for item in technical_audit["candidates"]
                        if item["review_disposition"]
                        == "requires_versioned_source_id_review"
                    ]
                    problems.append(
                        f"{technical_audit['unresolved_candidate_count']} "
                        "unreviewed technical duplicate candidates "
                        f"({', '.join(unresolved_samples[:10])})"
                    )
                result.errors.append("catalog completeness: " + "; ".join(problems))
            else:
                persisted_raw_inputs: Sequence[Mapping[str, Any]] = raw_inputs
                persisted_raw_uri = root_raw_uri
                # A first full-history catalog has more provenance than can
                # fit in one Trino query literal (10k+ raw inputs can exceed
                # query.max-length). Persist the complete canonical list as
                # one content-addressed raw object and put only its compact,
                # hash-bound descriptor in the commit manifest. Tests may use
                # a minimal raw-store seam; production always has store_bytes.
                if hasattr(store, "store_bytes") and hasattr(store, "object_uri"):
                    provenance_target = RawTarget(
                        source="whoscored",
                        page_kind="catalog_provenance",
                        target_id=f"whoscored:catalog-provenance:{discovery_batch_id}",
                        canonical_url=(
                            "https://www.whoscored.com/catalog/provenance/"
                            f"{discovery_batch_id}"
                        ),
                        source_ids={"discovery_batch_id": discovery_batch_id},
                    )
                    provenance_record = store.store_bytes(
                        provenance_target,
                        raw_inputs_payload.encode("utf-8"),
                        content_type="application/json",
                        charset="utf-8",
                        fetcher_version=PARSER_VERSION,
                    )
                    persisted_raw_uri = store.object_uri(provenance_record.blob_key)
                    descriptors = [
                        {
                            "target_id": provenance_target.target_id,
                            "raw_uri": persisted_raw_uri,
                            "payload_sha256": raw_inputs_sha256,
                            "input_count": len(raw_inputs),
                            "as_of_date": as_of_iso,
                            "encoding": "application/json+gzip",
                        },
                    ]
                    if technical_audit_descriptor is not None:
                        descriptors.append(technical_audit_descriptor)
                    persisted_raw_inputs = tuple(
                        sorted(
                            descriptors,
                            key=lambda item: str(item.get("target_id") or ""),
                        )
                    )
                repo.persist_discovered_catalog(
                    discovered,
                    discovery_batch_id=discovery_batch_id,
                    raw_uri=persisted_raw_uri,
                    payload_sha256=catalog_payload_sha256_value,
                    raw_inputs=persisted_raw_inputs,
                    raw_provenance_sha256=raw_inputs_sha256,
                    discovery_mode=discovery_mode,
                    as_of_date=as_of_date,
                    parent_catalog_batch_id=parent_catalog_batch_id,
                    parent_catalog_payload_sha256=(parent_catalog_payload_sha256),
                    parent_catalog_raw_provenance_sha256=(
                        parent_catalog_raw_provenance_sha256
                    ),
                )
                result.succeeded = len(competition_rows)
        except ProxyUnavailable:
            raise
        except Exception as exc:
            result.errors.append(f"catalog: {type(exc).__name__}: {exc}")
        finally:
            try:
                result.traffic = dict(network.get_traffic_stats())
            except (AttributeError, TypeError):
                result.traffic = {}
            try:
                if owns_transport and network is not None:
                    closer = getattr(network, "close", None)
                    if callable(closer):
                        closer()
            finally:
                if owns_repo:
                    repo_closer = getattr(repo, "close", None)
                    if callable(repo_closer):
                        try:
                            repo_closer()
                        except Exception:
                            logger.debug(
                                "discover_catalog repository close failed",
                                exc_info=True,
                            )
        return result

    def _source_season_id(self) -> int:
        configured = self.catalog_season.source_season_id
        if configured is not None:
            return int(configured)
        existing = self.repository.latest_source_season_id(
            self.scope.competition_id, self.scope.season_id
        )
        if existing is not None:
            return existing
        if self.competition.region_id is None or self.competition.tournament_id is None:
            raise RuntimeError(
                f"{self.scope.spec}: WhoScored source ids are not configured"
            )
        url = (
            "https://www.whoscored.com/Regions/"
            f"{self.competition.region_id}/Tournaments/{self.competition.tournament_id}"
        )
        target = self._html_target(
            page_kind="tournament",
            target_id=f"whoscored:tournament:{self.scope.competition_id}",
            url=url,
            source_ids={
                "competition_id": self.scope.competition_id,
                "region_id": str(self.competition.region_id),
                "tournament_id": str(self.competition.tournament_id),
            },
        )

        def validate(response: TransportResponse) -> bool:
            find_source_season_id(response.text, self.scope)
            return True

        active = self._scope_is_active()
        response, _ = self._fetch(
            target,
            validator=validate,
            allow_cache=True,
            cache_ttl=ACTIVE_SCHEDULE_CACHE_TTL if active else None,
        )
        return find_source_season_id(response.text, self.scope)

    def _scope_is_active(self) -> bool:
        """Use catalog evidence; never treat an undated historical scope as current."""
        if self.catalog_season.is_active is not None:
            return bool(self.catalog_season.is_active)
        today = date.today()
        if self.catalog_season.start is None and self.catalog_season.end is None:
            return False
        return (
            self.catalog_season.start is None or self.catalog_season.start <= today
        ) and (self.catalog_season.end is None or self.catalog_season.end >= today)

    def _collect_season_schedule(self, *, refresh_months: bool = False) -> _SeasonSchedule:
        """Fetch and merge one scope's season page, stage calendars and months.

        Shared by ``sync_schedule`` (daily) and ``sync_stage_feeds`` (weekly):
        the season page and calendars keep a weekly TTL, months the active TTL
        only around the current month, so the second caller reads the raw
        cache the first one just wrote.
        """

        # Validate the memory ceiling before any source request. A typo in
        # production configuration must not consume network/proxy bytes
        # and then fail only after every stage has been parsed.
        scope_write_chunk_rows_from_env()
        source_season_id = self._source_season_id()
        today = date.today()
        active = self._scope_is_active()
        if self.competition.region_id is None or self.competition.tournament_id is None:
            raise RuntimeError(f"{self.scope.spec}: missing region/tournament ids")
        season_target = stage_page_target(
            self.scope,
            region_id=self.competition.region_id,
            tournament_id=self.competition.tournament_id,
            source_season_id=source_season_id,
        )

        season_response, season_raw_uri, season_page = self._fetch_parsed(
            season_target,
            parser=lambda response: parse_season_page(
                response.text,
                scope=self.scope,
                region_id=int(self.competition.region_id),
                tournament_id=int(self.competition.tournament_id),
                source_season_id=source_season_id,
            ),
            cache_ttl=WEEKLY_SCHEDULE_PAGE_CACHE_TTL if active else None,
        )
        raw_uris = [season_raw_uri]
        payload_hashes = [season_response.sha256]
        stage_rows = [dict(row) for row in season_page.stages.rows]
        source_stage_ids = sorted({int(row["stage_id"]) for row in stage_rows})
        expected_stage_ids = sorted(
            {int(stage_id) for stage_id in self.catalog_season.stage_ids}
        )
        # #1598: a stage the source dropped (observed is a strict subset of
        # the frozen catalog) must not sink the whole season schedule; the
        # remaining stages are collected and the absence is recorded.  A new
        # stage still needs discover, and an empty menu is never a subset.
        source_stage_absent = sorted(set(expected_stage_ids) - set(source_stage_ids))
        if not source_stage_ids or not set(source_stage_ids) <= set(expected_stage_ids):
            raise WhoScoredParseError(
                "source schedule stages differ from the frozen catalog: "
                f"expected={expected_stage_ids}, observed={source_stage_ids}"
            )
        if source_stage_absent:
            logger.warning(
                "%s: source schedule no longer lists frozen catalog stage(s) %s; "
                "collecting observed stages %s",
                self.scope.spec,
                source_stage_absent,
                source_stage_ids,
            )
        schedule_by_id: dict[int, dict[str, Any]] = {}
        incident_by_key: dict[str, dict[str, Any]] = {}
        bet_by_key: dict[str, dict[str, Any]] = {}
        month_documents: list[_ScheduleMonthDocument] = []
        season_dataset_rows: dict[str, list[Mapping[str, Any]]] = {
            "standings": [],
            "forms": [],
            "streaks": [],
            "performance": [],
        }
        season_dataset_statuses: dict[str, list[DatasetStatus]] = {
            name: [] for name in season_dataset_rows
        }
        stage_statistics_urls: dict[int, str] = {}
        for stage in stage_rows:
            stage_id = int(stage["stage_id"])
            # Discovery and scope ingestion share one raw target.  Bind it
            # to the same source-provided stage URL in both paths; using a
            # constructed ``/Stages/{id}`` URL here while discovery used
            # ``/Stages/{id}/Fixtures/{slug}`` made each workflow
            # quarantine the other's otherwise valid manifest as a target
            # mismatch and refetch the page direct.
            calendar_url = urljoin(
                "https://www.whoscored.com/",
                str(
                    stage.get("source_url")
                    or (
                        f"/Regions/{self.competition.region_id}"
                        f"/Tournaments/{self.competition.tournament_id}"
                        f"/Seasons/{source_season_id}/Stages/{stage_id}"
                    )
                ),
            )
            calendar_target = self._html_target(
                page_kind="stage_calendar",
                target_id=f"whoscored:calendar:{stage_id}",
                url=calendar_url,
                source_ids={"stage_id": str(stage_id)},
            )

            calendar_response, calendar_raw_uri, calendar_bundle = self._fetch_parsed(
                calendar_target,
                parser=lambda response: (
                    parse_calendar_months(response.text),
                    parse_season_tables(
                        response.text,
                        scope=self.scope,
                        source_season_id=source_season_id,
                    ),
                ),
                cache_ttl=WEEKLY_SCHEDULE_PAGE_CACHE_TTL if active else None,
            )
            months, stage_tables = calendar_bundle
            statistics_ids = {
                "region_id": self.competition.region_id,
                "tournament_id": self.competition.tournament_id,
                "season_id": source_season_id,
                "stage_id": stage_id,
            }
            statistics_url = stage_statistics_url_from_html(
                calendar_response.text, **statistics_ids
            ) or stage_statistics_url_from_html(season_response.text, **statistics_ids)
            if statistics_url is not None:
                stage_statistics_urls[stage_id] = statistics_url
            for name, dataset in stage_tables.items():
                season_dataset_rows[name].extend(dataset.rows)
                season_dataset_statuses[name].append(dataset.status)
            raw_uris.append(calendar_raw_uri)
            payload_hashes.append(calendar_response.sha256)
            for month in months:
                month_target = schedule_month_target(stage_id, month.year, month.month)
                if month.month == 12:
                    next_month = date(month.year + 1, 1, 1)
                else:
                    next_month = date(month.year, month.month + 1, 1)
                # A month is immutable after a grace period for postponed
                # games and corrections. Mutable months use the same short
                # TTL, so retries are offline but changes arrive same-day.
                closed_month = next_month + timedelta(days=7) <= today
                # #1474: only the current month +/- 1 is re-read daily; a
                # farther open month stays in the raw cache until it nears.
                near_month = (
                    abs((month.year - today.year) * 12 + month.month - today.month) <= 1
                )

                def month_parser(
                    response: TransportResponse,
                    current_stage: int = stage_id,
                    stage_row: Mapping[str, Any] = stage,
                ) -> ParsedDataset:
                    return parse_schedule_json(
                        response.content,
                        scope=self.scope,
                        stage_id=current_stage,
                        stage=stage_row.get("stage_name") or stage_row.get("stage"),
                    )

                month_response, month_raw_uri, parsed = self._fetch_parsed(
                    month_target,
                    parser=month_parser,
                    content_type="application/json",
                    allow_cache=not refresh_months,
                    cache_ttl=(
                        ACTIVE_SCHEDULE_CACHE_TTL
                        if active and not closed_month and near_month
                        else None
                    ),
                )
                month_documents.append(
                    _ScheduleMonthDocument.parse(
                        target=month_target,
                        parser=month_parser,
                        month=month,
                        closed=closed_month,
                        raw_index=len(raw_uris),
                        schedule=parsed,
                    )
                )
                raw_uris.append(month_raw_uri)
                payload_hashes.append(month_response.sha256)

        # A postponed game can sit in a closed month cached without expiry
        # while its new date appears in another month (#1059).  Such a
        # closed month keeps the active TTL until the game is played.
        if active and not refresh_months:
            owners = _schedule_game_owners(month_documents)
            occurrences: dict[int, int] = {}
            for document in month_documents:
                for row in document.schedule.rows:
                    game_id = int(row["game_id"])
                    occurrences[game_id] = occurrences.get(game_id, 0) + 1
            for index, document in enumerate(month_documents):
                if not document.closed or not any(
                    (
                        _schedule_status(row) == SCHEDULE_STATUS_POSTPONED
                        or occurrences[int(row["game_id"])] > 1
                    )
                    and _schedule_status(owners[int(row["game_id"])][1])
                    != SCHEDULE_STATUS_PLAYED
                    for row in document.schedule.rows
                ):
                    continue
                month_response, month_raw_uri, parsed = self._fetch_parsed(
                    document.target,
                    parser=document.parser,
                    content_type="application/json",
                    cache_ttl=ACTIVE_SCHEDULE_CACHE_TTL,
                )
                raw_uris[document.raw_index] = month_raw_uri
                payload_hashes[document.raw_index] = month_response.sha256
                month_documents[index] = _ScheduleMonthDocument.parse(
                    target=document.target,
                    parser=document.parser,
                    month=document.month,
                    closed=document.closed,
                    raw_index=document.raw_index,
                    schedule=parsed,
                )

        # One game can appear in two month documents (postponed/moved).
        # Its schedule row, incidents and bets all come from the one
        # document chosen by ``_schedule_game_owners``; a conflict inside
        # one document is still rejected by ``parse_schedule_json``.
        owners = _schedule_game_owners(month_documents)
        for index, document in enumerate(month_documents):
            for row in document.schedule.rows:
                game_id = int(row["game_id"])
                if owners[game_id][0] != index:
                    continue
                schedule_by_id[game_id] = dict(row)
                for incident in document.incidents.get(game_id, ()):
                    incident_by_key[str(incident["entity_key"])] = dict(incident)
                for bet in document.bets.get(game_id, ()):
                    bet_by_key[str(bet["entity_key"])] = dict(bet)

        if not schedule_by_id:
            raise WhoScoredParseError("season schedule contains no matches")

        return _SeasonSchedule(
            source_season_id=source_season_id,
            today=today,
            active=active,
            stage_rows=stage_rows,
            schedule_by_id=schedule_by_id,
            incident_by_key=incident_by_key,
            bet_by_key=bet_by_key,
            season_dataset_rows=season_dataset_rows,
            season_dataset_statuses=season_dataset_statuses,
            raw_uris=raw_uris,
            payload_hashes=payload_hashes,
            source_stage_absent=source_stage_absent,
            stage_statistics_urls=stage_statistics_urls,
        )

    def sync_schedule(self) -> EntityResult:
        """Daily: season schedule, incidents, bets and season tables."""
        result = EntityResult(
            "schedule",
            self.scope.spec,
            attempted=1,
            committed_batches={"scope": []},
        )
        try:
            for refresh_months in (False, True):
                collected = (
                    self._collect_season_schedule(refresh_months=True)
                    if refresh_months
                    else self._collect_season_schedule()
                )
                result.metadata.update(
                    {
                        "source_stage_ids": sorted(
                            {int(row["stage_id"]) for row in collected.stage_rows}
                        ),
                        "source_stage_count": len(
                            {int(row["stage_id"]) for row in collected.stage_rows}
                        ),
                    }
                )
                if collected.source_stage_absent:
                    result.metadata["source_stage_absent"] = list(
                        collected.source_stage_absent
                    )
                schedule_by_id = collected.schedule_by_id
                incident_by_key = collected.incident_by_key
                bet_by_key = collected.bet_by_key
                season_dataset_rows = collected.season_dataset_rows
                season_dataset_statuses = collected.season_dataset_statuses
                raw_uris = list(collected.raw_uris)
                payload_hashes = list(collected.payload_hashes)
                datasets: dict[str, Sequence[Mapping[str, Any]]] = {
                    "whoscored_schedule": list(schedule_by_id.values()),
                    "whoscored_match_incidents": list(incident_by_key.values()),
                    "whoscored_match_bets": list(bet_by_key.values()),
                }
                distinct_keys: dict[str, str] = {
                    "whoscored_schedule": "game_id",
                    "whoscored_match_incidents": "entity_key",
                    "whoscored_match_bets": "entity_key",
                }
                source_empty: set[str] = set()
                source_unavailable: set[str] = set()
                if not incident_by_key:
                    source_empty.add("whoscored_match_incidents")
                if not bet_by_key:
                    source_empty.add("whoscored_match_bets")
                season_mapping = {
                    "standings": "whoscored_stage_standings",
                    "forms": "whoscored_stage_forms",
                    "streaks": "whoscored_stage_streaks",
                    "performance": "whoscored_stage_performance",
                }
                for name, table in season_mapping.items():
                    rows = season_dataset_rows[name]
                    statuses = season_dataset_statuses[name]
                    datasets[table] = self._entity_keyed(rows)
                    distinct_keys[table] = "entity_key"
                    if rows:
                        continue
                    if DatasetStatus.EMPTY in statuses:
                        source_empty.add(table)
                    else:
                        source_unavailable.add(table)

                # #WS-233-85: an incidents shrink of finished games the source
                # emptied is repaired once per refresh pass by re-publishing
                # the retained rows of the previous snapshot.
                incidents_retained = False
                try:
                    while True:
                        combined_hash = hashlib.sha256(
                            json.dumps(
                                sorted(payload_hashes), separators=(",", ":")
                            ).encode("utf-8")
                        ).hexdigest()
                        try:
                            scope_batch_id = self.repository.commit_scope_bundle(
                                league=self.scope.competition_id,
                                season=self.scope.season_id,
                                entity_group="season",
                                datasets=datasets,
                                distinct_keys=distinct_keys,
                                payload_sha256=combined_hash,
                                raw_uris=raw_uris,
                                source_empty=source_empty,
                                source_unavailable=source_unavailable,
                                checked_stage_ids=(
                                    result.metadata["source_stage_ids"]
                                    + collected.source_stage_absent
                                ),
                                **(
                                    {"require_schedule_game_ids": True}
                                    if refresh_months
                                    else {}
                                ),
                            )
                            break
                        except IncidentsCompletenessError as exc:
                            # #WS-233-85: WhoScored's playoff calendar empties the
                            # incidents of finished games still present in the schedule.
                            # Keep the strict no-shrink guard, but re-publish the rows
                            # of the previous snapshot for games the source dropped
                            # entirely — once per refresh pass, and only for a complete
                            # drop of a finished game.
                            if incidents_retained:
                                raise
                            emptied = _retainable_incident_games(exc, schedule_by_id)
                            if not emptied:
                                raise
                            incidents_retained = True
                            retained_rows, retained_uris, retained_sha256 = (
                                self.repository.load_published_scope_incidents(
                                    league=self.scope.competition_id,
                                    season=self.scope.season_id,
                                    batch_id=exc.published_batch_id,
                                    game_ids=emptied,
                                )
                            )
                            if not retained_rows:
                                raise
                            added_rows = 0
                            for row in retained_rows:
                                key = str(row.get("entity_key") or "")
                                if key and key not in incident_by_key:
                                    incident_by_key[key] = row
                                    added_rows += 1
                            if not added_rows:
                                raise
                            for uri in retained_uris:
                                if uri and uri not in raw_uris:
                                    raw_uris.append(uri)
                            if retained_sha256 and retained_sha256 not in payload_hashes:
                                payload_hashes.append(retained_sha256)
                            datasets["whoscored_match_incidents"] = list(
                                incident_by_key.values()
                            )
                            if incident_by_key:
                                source_empty.discard("whoscored_match_incidents")
                            result.metadata["incidents_shrink_retained"] = {
                                "published_batch_id": exc.published_batch_id,
                                "game_ids": sorted(emptied),
                                "rows_retained": len(retained_rows),
                            }
                            logger.warning(
                                "%s: retaining %s published incident rows of finished games "
                                "%s emptied by the source (published batch %s)",
                                self.scope.spec,
                                len(retained_rows),
                                sorted(emptied),
                                exc.published_batch_id,
                            )
                except ScheduleCompletenessError as exc:
                    result.metadata["schedule_recheck"] = {
                        "attempted": refresh_months,
                        "new_count": exc.new_count,
                        "old_count": exc.old_count,
                        "raw_uris": raw_uris,
                    }
                    if not refresh_months and collected.active:
                        result.metadata["schedule_recheck"]["attempted"] = True
                        logger.warning(
                            "%s: schedule shrank from %s to %s; rechecking all months once",
                            self.scope.spec, exc.old_count, exc.new_count,
                        )
                        continue
                    try:
                        missing = exc.missing_game_ids or self.repository.missing_schedule_game_ids(
                            self.scope.competition_id, self.scope.season_id, schedule_by_id
                        )
                        result.metadata["schedule_recheck"]["missing_game_ids"] = list(missing)
                        logger.error(
                            "%s: incomplete schedule after recheck; missing_game_ids=%s",
                            self.scope.spec, list(missing),
                        )
                    except Exception as diagnostic_exc:
                        result.metadata["schedule_recheck"]["diagnostic_error"] = (
                            type(diagnostic_exc).__name__
                        )
                    raise
                result.committed_batches["scope"].append(str(scope_batch_id))
                result.succeeded = 1
                for table, rows in datasets.items():
                    result.counts[table.removeprefix("whoscored_")] = len(rows)
                    result.tables.append(f"iceberg.bronze.{table}")
                break
        except ProxyUnavailable:
            raise
        except WhoScoredTransportError:
            # #2473: an unsolved Cloudflare challenge, a timeout or a dead proxy
            # says nothing about the schedule itself.  Keep the typed failure so
            # the runner reports the scope by the transport's own retryable flag
            # instead of a fatal RuntimeError built from a string.
            raise
        except Exception as exc:
            result.errors.append(f"schedule: {type(exc).__name__}: {exc}")
        return result

    def _prepare_stage_statistics(
        self, *, stage_id: int, url: str, final: bool
    ) -> tuple[TransportResponse, str]:
        """Persist the source statistics page under the usual raw target lock."""
        target = self._html_target(
            page_kind="stage_statistics_page",
            target_id=f"whoscored:stage-statistics:{stage_id}",
            url=url,
            source_ids={"stage_id": str(stage_id)},
        )

        def prepare() -> tuple[TransportResponse, str]:
            allow_load, prefetched_record = _resolve_raw_cache_allowance(
                self.raw_store,
                target,
                allow_cache=not final,
                cache_ttl=STAGE_XG_REFRESH,
            )
            adapter = _TargetRawCache(
                self.raw_store,
                target,
                allow_load=allow_load,
                content_type="text/html",
                prefetched_record=prefetched_record,
            )
            previous = self.transport.raw_cache
            self.transport.raw_cache = adapter
            try:
                response = self.transport.prepare_stage_statistics(
                    url,
                    cache_key=target.target_id,
                    before_network=self._rate_limiter.acquire,
                    scope=self.scope.spec,
                    entity=target.page_kind,
                )
                return response, adapter.raw_uri
            except WhoScoredTransportError as exc:
                if adapter.record is not None:
                    exc.payload_sha256 = adapter.record.content_hash
                    exc.raw_uri = adapter.raw_uri
                raise
            finally:
                self.transport.raw_cache = previous

        lock = getattr(self.raw_store, "target_lock", None)
        try:
            if callable(lock):
                with lock(target):
                    return prepare()
            return prepare()
        except RawTargetLockTimeout as exc:
            raise WhoScoredTransportError(
                str(exc), kind=FailureKind.CACHE, url=url, retryable=True
            ) from exc

    def sync_stage_feeds(self) -> EntityResult:
        """Collect only xG weekly, preserving published data on deferred work."""
        result = EntityResult(
            "stages",
            self.scope.spec,
            attempted=1,
            committed_batches={"scope": []},
        )
        spools: list[WhoScoredScopeRowSpool] = []
        try:
            collected = self._collect_season_schedule()
            stage_ids = {int(row["stage_id"]) for row in collected.stage_rows}
            result.metadata.update(
                {
                    "source_stage_ids": sorted(stage_ids),
                    "source_stage_count": len(stage_ids),
                    "feed_policy": STAGE_XG_FEED_POLICY,
                    "stage_xg_checked": [],
                    "stage_xg_retained": [],
                    "stage_xg_deferred": [],
                    "stage_xg_redirected": [],
                    "stage_xg_shrink_retained": [],
                }
            )
            previous = (
                self.repository.latest_stage_feed_snapshot(
                    self.scope.competition_id, self.scope.season_id
                )
                or {}
            )
            feed_states = {
                key: value
                for key, value in previous.get("feed_states", {}).items()
                if ":team:xg-teamstats:" in key or ":player:xg-stats:" in key
            }
            feed_checks = {
                key: dict(value)
                for key, value in previous.get("feed_checks", {}).items()
                if int(key) in stage_ids
            }
            policy_current = (
                previous.get("feed_policy") == STAGE_XG_FEED_POLICY
                and previous.get("parser_version")
                in CATALOG_AND_STAGE_FEED_PARSER_VERSIONS
            )
            raw_uris = [collected.raw_uris[0]]
            payload_hashes = [collected.payload_hashes[0]]
            rows = {}
            for table in STAGE_XG_TABLES:
                spool = WhoScoredScopeRowSpool(
                    table=table,
                    league=self.scope.competition_id,
                    season=self.scope.season_id,
                )
                spools.append(spool)
                rows[table] = spool
            retained: set[int] = set()
            checked_stages: list[int] = []
            now = datetime.now(timezone.utc)
            changed = False
            # Read published counts only once a stage is actually fetched: a
            # finished scope whose stages are all retained must not scan its
            # partition just to skip (weekly OOM on large finished partitions).
            published: Optional[dict[tuple[int, str], int]] = None
            for stage in collected.stage_rows:
                stage_id = int(stage["stage_id"])
                key = str(stage_id)
                team_key = f"{stage_id}:team:xg-teamstats:summary"
                player_key = f"{stage_id}:player:xg-stats:summary"
                contracts = (
                    (team_key, STAGE_XG_TABLES[0]),
                    (player_key, STAGE_XG_TABLES[1]),
                )
                kickoffs = [
                    r["date"]
                    for r in collected.schedule_by_id.values()
                    if int(r.get("stage_id") or -1) == stage_id
                    and isinstance(r.get("date"), datetime)
                ]
                final = not collected.active or bool(
                    kickoffs
                    and max(kickoffs).date() + STAGE_XG_REFRESH <= collected.today
                )
                check = feed_checks.get(key, {})
                checked_at = None
                try:
                    checked_at = datetime.fromisoformat(check.get("checked_at", ""))
                    if checked_at.tzinfo is None:
                        checked_at = None
                except (ValueError, TypeError):
                    pass
                if (
                    policy_current
                    and checked_at is not None
                    and checked_at <= now
                    and all(k in feed_states for k, _ in contracts)
                    and (
                        (final and check.get("final") is True)
                        or (not final and now - checked_at < STAGE_XG_REFRESH)
                    )
                ):
                    retained.add(stage_id)
                    result.metadata["stage_xg_retained"].append(stage_id)
                    continue
                # Future fixtures do not yet prove source statistics absence.
                # Leave the stage due; never freeze it as a historical verdict.
                if kickoffs and min(kickoffs).date() > collected.today:
                    retained.add(stage_id)
                    result.metadata["stage_xg_deferred"].append(stage_id)
                    continue
                bootstrap_url = getattr(collected, "stage_statistics_urls", {}).get(stage_id) or (
                    f"https://www.whoscored.com/regions/{self.competition.region_id}"
                    f"/tournaments/{self.competition.tournament_id}"
                    f"/seasons/{collected.source_season_id}/stages/{stage_id}/teamstatistics"
                )
                cache_ttl = STAGE_XG_REFRESH
                team = self._team_stage_statistics_spec(
                    stage_id=stage_id,
                    source_season_id=collected.source_season_id,
                    active=collected.active,
                    category="xg-teamstats",
                    subcategory="summary",
                    sort_by="xG",
                    sort_ascending="false",
                    inc_pens="true",
                    against="false",
                    cache_ttl=cache_ttl,
                    browser_bootstrap_url=bootstrap_url,
                )
                player = self._player_stage_statistics_spec(
                    stage_id=stage_id,
                    source_season_id=collected.source_season_id,
                    active=collected.active,
                    category="xg-stats",
                    subcategory="summary",
                    inc_pens=True,
                    cache_ttl=cache_ttl,
                    browser_bootstrap_url=bootstrap_url,
                )
                specs = [
                    replace(spec, allow_cache=False) if final else spec
                    for spec in (team, player)
                ]
                if final and player.page_factory is not None:
                    specs[1] = replace(
                        specs[1],
                        page_factory=lambda page, factory=player.page_factory: replace(
                            factory(page), allow_cache=False
                        ),
                    )
                for spool in spools:
                    spool.begin_stage()
                try:
                    bootstrap, bootstrap_uri = self._prepare_stage_statistics(
                        stage_id=stage_id, url=bootstrap_url, final=final
                    )
                    structured = self._fetch_parsed_many(specs)
                    structured, paginated = self._complete_player_statistics_pages(
                        specs, structured
                    )
                    if len(structured) != 2:
                        raise WhoScoredParseError(
                            f"stage {stage_id} xG batch is incomplete"
                        )
                    observations = [bootstrap.observed_at]
                    stage_inputs = [(bootstrap_uri, bootstrap.sha256)]
                    stage_states = {}
                    stage_counts = {}
                    for (feed_key, table), (response, uri, parsed) in zip(
                        contracts, structured
                    ):
                        if parsed.status is DatasetStatus.NOT_AVAILABLE:
                            # A missing JSON structure is drift, not an absent HTML token.
                            raise WhoScoredParseError(
                                f"stage {stage_id} xG structure is unavailable"
                            )
                        stage_states[feed_key] = parsed.status.value
                        count_before = len(rows[table])
                        rows[table].append_entity_rows(parsed.rows)
                        stage_counts[feed_key.split(":")[2]] = (
                            len(rows[table]) - count_before
                        )
                        observations.append(response.observed_at)
                        stage_inputs.append((uri, response.sha256))
                    stage_inputs.extend(
                        (uri, response.sha256) for response, uri in paginated
                    )
                    for response, _uri in paginated:
                        observations.append(response.observed_at)
                    checked = min(datetime.fromisoformat(t) for t in observations)
                except WhoScoredTransportError as exc:
                    for spool in spools:
                        spool.rollback_stage()
                    if isinstance(exc, StageBootstrapRedirect):
                        logger.warning(
                            "%s: stage=%s xG bootstrap HTTP %s; url=%r location=%r; redirected",
                            self.scope.spec, stage_id, exc.status_code, exc.url,
                            exc.redirect_location,
                        )
                        result.metadata["stage_xg_redirected"].append({
                            "stage_id": stage_id, "status_code": exc.status_code,
                            "url": exc.url, "location": exc.redirect_location,
                        })
                        retained.add(stage_id)
                        continue
                    if _is_deferrable_stage_transport_error(exc):
                        logger.warning(
                            "%s: stage=%s weekly xG deferred after transient transport error: %s",
                            self.scope.spec,
                            stage_id,
                            exc,
                        )
                        result.metadata["stage_xg_deferred"].append(stage_id)
                        result.skipped = 1
                        return result  # Preserve the complete previous scope snapshot.
                    if not isinstance(exc, StageStatisticsUnavailable):
                        raise
                    if not getattr(exc, "raw_uri", None) or not getattr(
                        exc, "payload_sha256", None
                    ):
                        raise WhoScoredParseError(
                            "source absence requires persisted HTML evidence"
                        ) from exc
                    checked = datetime.fromisoformat(exc.observed_at)
                    raw_uris.append(exc.raw_uri)
                    payload_hashes.append(exc.payload_sha256)
                    for feed_key, _table in contracts:
                        feed_states[feed_key] = DatasetStatus.NOT_AVAILABLE.value
                    retained.add(stage_id)
                except Exception:
                    for spool in spools:
                        spool.rollback_stage()
                    raise
                else:
                    if published is None:
                        published = self.repository.published_stage_xg_counts(
                            self.scope.competition_id,
                            self.scope.season_id,
                            stage_ids=stage_ids,
                        )
                    counts = {
                        category: {
                            "old": published.get((stage_id, category), 0),
                            "new": count,
                        }
                        for category, count in stage_counts.items()
                    }
                    if any(count["new"] < count["old"] for count in counts.values()):
                        for spool in spools:
                            spool.rollback_stage()
                        retained.add(stage_id)
                        result.metadata["stage_xg_shrink_retained"].append(
                            {"stage_id": stage_id, "counts": counts}
                        )
                        continue
                    for spool in spools:
                        spool.commit_stage()
                    feed_states.update(stage_states)
                    for uri, digest in stage_inputs:
                        raw_uris.append(uri)
                        payload_hashes.append(digest)
                feed_checks[key] = {"checked_at": checked.isoformat(), "final": final}
                checked_stages.append(stage_id)
                changed = True
            for stage_id in collected.source_stage_absent:
                key = str(stage_id)
                check = {"checked_at": now.isoformat(), "final": not collected.active}
                if previous.get("feed_checks", {}).get(key, {}).get("final") is not True:
                    changed = True
                feed_checks[key] = check
                for suffix in ("team:xg-teamstats:summary", "player:xg-stats:summary"):
                    feed_states[f"{stage_id}:{suffix}"] = DatasetStatus.NOT_AVAILABLE.value
            if not changed:
                if policy_current and previous:
                    self.repository.cleanup_stage_feed_snapshot(
                        league=self.scope.competition_id,
                        season=self.scope.season_id,
                        batch_id=previous["batch_id"],
                    )
                result.skipped = 1
                return result
            # Copy only retained xG data. Never reintroduce the 66 retired feeds.
            if retained and previous:
                raw_uris.extend(previous["raw_uris"])
                payload_hashes.append(previous["payload_sha256"])
                for table in STAGE_XG_TABLES:
                    rows[table].append_published_rows(
                        self.repository.iter_stage_xg_rows(
                            self.scope.competition_id,
                            self.scope.season_id,
                            table=table,
                            stage_ids=retained,
                            batch_id=previous["batch_id"],
                        )
                    )
            source_empty = {table for table, values in rows.items() if not values}
            source_unavailable = {
                table
                for index, table in enumerate(STAGE_XG_TABLES)
                if table in source_empty
                and any(
                    feed_states.get(
                        f"{stage_id}:"
                        + (
                            "team:xg-teamstats:summary"
                            if index == 0
                            else "player:xg-stats:summary"
                        )
                    )
                    == DatasetStatus.NOT_AVAILABLE.value
                    for stage_id in stage_ids
                )
            }
            combined_hash = hashlib.sha256(
                json.dumps(sorted(payload_hashes), separators=(",", ":")).encode()
            ).hexdigest()
            batch_id = self.repository.commit_scope_bundle(
                league=self.scope.competition_id,
                season=self.scope.season_id,
                entity_group="stages",
                datasets=rows,
                distinct_keys={table: "entity_key" for table in rows},
                payload_sha256=combined_hash,
                raw_uris=raw_uris,
                source_empty=source_empty - source_unavailable,
                source_unavailable=source_unavailable,
                feed_states=feed_states,
                feed_policy=STAGE_XG_FEED_POLICY,
                feed_checks=feed_checks,
                expected_previous_stage_batch_id=previous.get("batch_id", ""),
            )
            result.committed_batches["scope"].append(str(batch_id))
            result.metadata["stage_xg_checked"] = checked_stages
            result.succeeded = 1
            for table, values in rows.items():
                result.counts[table.removeprefix("whoscored_")] = len(values)
                result.tables.append(f"iceberg.bronze.{table}")
        except ProxyUnavailable:
            raise
        except WhoScoredTransportError as exc:
            if _is_deferrable_stage_transport_error(exc):
                deferred_ids = list(
                    result.metadata.get("source_stage_ids")
                    or sorted({int(sid) for sid in self.catalog_season.stage_ids})
                )
                if not deferred_ids:
                    try:
                        previous_snapshot = (
                            self.repository.latest_stage_feed_snapshot(
                                self.scope.competition_id, self.scope.season_id
                            )
                            or {}
                        )
                        deferred_ids = sorted(
                            {int(key) for key in previous_snapshot.get("feed_checks", {})}
                        )
                    except Exception:
                        deferred_ids = []
                result.metadata.setdefault("feed_policy", STAGE_XG_FEED_POLICY)
                result.metadata.setdefault("stage_xg_checked", [])
                result.metadata.setdefault("stage_xg_retained", [])
                result.metadata["stage_xg_deferred"] = deferred_ids
                result.metadata.setdefault("stage_xg_redirected", [])
                result.metadata.setdefault("stage_xg_shrink_retained", [])
                logger.warning(
                    "%s: weekly xG deferred before stage collection (%s): %s",
                    self.scope.spec,
                    deferred_ids,
                    exc,
                )
                result.skipped = 1
                return result
            result.errors.append(f"stages: {type(exc).__name__}: {exc}")
        except Exception as exc:
            result.errors.append(f"stages: {type(exc).__name__}: {exc}")
        finally:
            active_exc = sys.exc_info()[0] is not None
            first_close_exc: Optional[Exception] = None
            for spool in spools:
                try:
                    spool.close()
                except Exception as close_exc:
                    logger.warning(
                        "Failed closing WhoScored stage spool %s: %s",
                        getattr(spool, "table", "<unknown>"),
                        close_exc,
                        exc_info=True,
                    )
                    if first_close_exc is None:
                        first_close_exc = close_exc
            if first_close_exc is not None and not active_exc:
                raise first_close_exc
        return result

    def sync_matches(
        self,
        *,
        match_ids: Optional[Iterable[int]] = None,
        limit: Optional[int] = None,
        force_replay: bool = False,
        historical_replay: bool = False,
        lane: Optional[str] = None,
    ) -> EntityResult:
        result = EntityResult(
            "matches",
            self.scope.spec,
            committed_batches={"match": [], "match_not_available": []},
        )
        self._ensure_schema_once()
        candidates = self.repository.list_match_candidates(
            self.scope.competition_id,
            self.scope.season_id,
            match_ids=match_ids,
            limit=limit,
            include_success=force_replay,
            include_exact_count=True,
            **({"lane": lane} if lane is not None else {}),
        )
        result.attempted = len(candidates)
        result.attempted_snapshots["match"] = {
            "schema_version": 1,
            "count": result.attempted,
            "payload_sha256": entity_id_payload_sha256(
                int(candidate.game_id) for candidate in candidates
            ),
        }
        # Backlog visibility: how many due matches this bounded run left
        # un-fetched (``limit`` per scope). Pure observability — no gate.
        total_candidates = (
            candidates[0].exact_candidate_count
            if candidates and candidates[0].exact_candidate_count is not None
            else result.attempted
        )
        result.metadata["match_candidates"] = {
            "schema_version": 1,
            "count": int(total_candidates),
            "attempted": result.attempted,
            "remaining": max(0, int(total_candidates) - result.attempted),
        }
        pending: list[tuple[MatchCommit, Any]] = []
        # Failure manifests are appended once, after the match batch commit
        # (in ``finally``: they persist even when commit_matches fails).  The
        # result bookkeeping of each failure is applied only once it landed.
        failure_rows: list[dict[str, Any]] = []
        failure_outcomes: list[tuple[str, str]] = []
        proxy_down: Optional[ProxyUnavailable] = None
        max_cf_streak = _max_consecutive_cf_failures_from_env()
        consecutive_cf_failures = 0
        for idx, candidate in enumerate(candidates):
            target = match_page_target(candidate.game_id)
            response: Optional[TransportResponse] = None
            raw_uri: Optional[str] = None
            parsed_holder: dict[str, Any] = {}

            def validate(response: TransportResponse) -> bool:
                parsed_holder["html"] = response.text
                try:
                    parsed_holder["match"] = parse_match_html(
                        response.text,
                        scope=self.scope,
                        game_id=candidate.game_id,
                        game=candidate.game,
                    )
                except MatchCentreDataAbsent as exc:
                    parsed_holder["matchcentre_absent"] = True
                    if is_valid_match_page_without_matchcentre(
                        response.text,
                        game_id=candidate.game_id,
                    ):
                        # #2473: a proven non-Opta match page (two independent
                        # match-id markers, no matchCentreData) is a real
                        # WhoScored document even when Cloudflare embeds
                        # /cdn-cgi/challenge-platform/ markup. Raise CONTENT so
                        # transport persists raw proof and never misclassifies
                        # it as an unsolved Cloudflare challenge.
                        raise WhoScoredTransportError(
                            f"content validator failed: {exc}",
                            kind=FailureKind.CONTENT,
                            url=response.url,
                            route=response.route,
                            status_code=response.status_code,
                        ) from exc
                    raise
                return True

            try:
                response, raw_uri = self._fetch(
                    target,
                    validator=validate,
                    # A truncated page is retried from the source (#1484):
                    # the cached copy is the very page that was truncated.
                    allow_cache=candidate.previous_failure_code != "truncated",
                    # Final historical pages are immutable source evidence.
                    # Reparse persisted raw bytes regardless of age and use
                    # the source only when that object is absent or invalid.
                    # A parser-version change is the same replay in any lane.
                    cache_ttl=(
                        None
                        if historical_replay or candidate.parser_replay
                        else timedelta(days=MATCH_REFRESH_DAYS)
                    ),
                )
                parsed = parsed_holder["match"]
                additional = {
                    name: dataset.rows
                    for name, dataset in parsed.datasets.items()
                    if name not in {"events", "lineups"}
                }
                commit = MatchCommit(
                    game_id=candidate.game_id,
                    league=self.scope.competition_id,
                    season=self.scope.season_id,
                    game=candidate.game,
                    payload_sha256=response.sha256,
                    raw_uri=raw_uri,
                    events=parsed.events.rows,
                    lineups=parsed.lineups.rows,
                    lineups_available=(
                        parsed.lineups.status is DatasetStatus.AVAILABLE
                    ),
                    transport_mode=response.route.value,
                    proxy_mode="none",
                    http_status=response.status_code,
                    direct_bytes=response.wire_bytes,
                    parser_version=parsed.parser_version,
                    kickoff=candidate.kickoff,
                    attempt_no=int(candidate.attempt_no),
                    datasets=additional,
                    dataset_statuses={
                        name: dataset.status.value
                        for name, dataset in parsed.datasets.items()
                    },
                    is_opta=candidate.match_is_opta,
                    schedule_status=candidate.status,
                )
                try:
                    self.repository.validate_match_commit(commit)
                except WhoScoredTruncatedMatchError:
                    raise
                except ValueError as exc:
                    raise WhoScoredParseError(str(exc)) from exc
                pending.append((commit, parsed))
                consecutive_cf_failures = 0
            except WhoScoredTransportError as exc:
                source_match_unavailable = (
                    exc.kind is FailureKind.CONTENT
                    and parsed_holder.get("matchcentre_absent") is True
                    and is_valid_match_page_without_matchcentre(
                        str(parsed_holder.get("html") or ""),
                        game_id=candidate.game_id,
                    )
                )
                if source_match_unavailable:
                    state = "not_available"
                elif exc.kind is FailureKind.CONTENT and not exc.retryable:
                    state = "parse_failed"
                else:
                    # Task-scoped safety ceilings and cache/proxy
                    # infrastructure failures are not permanent facts about
                    # a match.  In particular TransportBudgetExceeded is
                    # deliberately non-retryable inside one task, but the
                    # candidate must be eligible again in a later DagRun.
                    retryable_kinds = {
                        FailureKind.BUDGET,
                        FailureKind.BROWSER,
                        FailureKind.CACHE,
                        FailureKind.CLOUDFLARE,
                        FailureKind.CONFIG,
                        FailureKind.PROXY,
                        FailureKind.TIMEOUT,
                    }
                    state = (
                        "retryable"
                        if (
                            exc.retryable
                            or exc.kind in retryable_kinds
                            or exc.status_code == 404
                        )
                        else "terminal"
                    )
                attempt_no = int(candidate.attempt_no)
                retry_after = None
                if state == "retryable":
                    if lane == "current":
                        # A current-lane game sits inside the 24h SLA window:
                        # 12h/24h/48h backoffs would skip it across the two
                        # daily runs, so its ceiling stays at 3h/6h.
                        delay_hours = min(3 * (2 ** min(attempt_no - 1, 1)), 6)
                    else:
                        delay_hours = min(6 * (2 ** min(attempt_no - 1, 3)), 48)
                    retry_after = datetime.now(timezone.utc).replace(
                        tzinfo=None
                    ) + timedelta(hours=delay_hours)
                try:
                    failure_row, failure_batch_id = self.repository.build_failure_row(
                        ManifestFailure(
                            game_id=candidate.game_id,
                            league=self.scope.competition_id,
                            season=self.scope.season_id,
                            state=state,
                            failure_code=(
                                "source_not_available"
                                if state == "not_available"
                                else exc.kind.value
                            ),
                            error=str(exc)[:4000],
                            retry_after=retry_after,
                            attempt_no=attempt_no,
                            game=candidate.game,
                            kickoff=candidate.kickoff,
                            is_opta=candidate.match_is_opta,
                            transport_mode=exc.route.value if exc.route else "none",
                            proxy_mode="none",
                            http_status=exc.status_code,
                            payload_sha256=getattr(exc, "payload_sha256", None),
                            raw_uri=getattr(exc, "raw_uri", None),
                        )
                    )
                    failure_rows.append(failure_row)
                except Exception as manifest_exc:
                    result.errors.append(
                        f"game {candidate.game_id} failure manifest: "
                        f"{type(manifest_exc).__name__}: {manifest_exc}"
                    )
                else:
                    if state == "not_available":
                        expected_failure_batch_id = (
                            deterministic_match_not_available_batch_id(
                                candidate.game_id,
                                league=self.scope.competition_id,
                                season=self.scope.season_id,
                                failure_code="source_not_available",
                                http_status=exc.status_code,
                                payload_sha256=getattr(exc, "payload_sha256", None),
                                raw_uri=getattr(exc, "raw_uri", None),
                            )
                        )
                        suffix = (
                            failure_batch_id.removeprefix(
                                MATCH_NOT_AVAILABLE_BATCH_ID_PREFIX
                            )
                            if isinstance(failure_batch_id, str)
                            else ""
                        )
                        if (
                            not isinstance(failure_batch_id, str)
                            or not failure_batch_id.startswith(
                                MATCH_NOT_AVAILABLE_BATCH_ID_PREFIX
                            )
                            or not _is_lower_sha256(suffix)
                            or failure_batch_id != expected_failure_batch_id
                        ):
                            result.errors.append(
                                f"game {candidate.game_id}: repository returned no "
                                "exact not-available outcome identity"
                            )
                        else:
                            failure_outcomes.append(("not_available", failure_batch_id))
                    elif state == "parse_failed":
                        result.errors.append(f"game {candidate.game_id}: {exc}")
                    else:
                        failure_outcomes.append((state, str(candidate.game_id)))
                if _is_cf_or_browser_challenge_failure(exc):
                    consecutive_cf_failures += 1
                    if max_cf_streak > 0 and consecutive_cf_failures >= max_cf_streak:
                        remaining = len(candidates) - (idx + 1)
                        if remaining > 0:
                            logger.warning(
                                "WhoScored stopping match batch early for %s after %d "
                                "consecutive Cloudflare/browser failures "
                                "(%d/%d candidates left untouched)",
                                self.scope.spec,
                                consecutive_cf_failures,
                                remaining,
                                len(candidates),
                            )
                        break
                else:
                    consecutive_cf_failures = 0
            except WhoScoredParseError as exc:
                consecutive_cf_failures = 0
                attempt_no = int(candidate.attempt_no)
                truncated = isinstance(exc, WhoScoredTruncatedMatchError)
                state = "parse_failed"
                retry_after = None
                if truncated:
                    # #1484: refetch a truncated page a bounded number of
                    # times, then record it as a terminal source fact.
                    # ``attempt_no`` continues any retryable streak (it is 1
                    # otherwise), so alternating truncation and transport
                    # failures still hit the daily retry ceiling.
                    state = (
                        "terminal"
                        if (
                            candidate.previous_failure_code == "truncated"
                            and attempt_no >= TRUNCATED_MAX_ATTEMPTS
                        )
                        or attempt_no >= DAILY_RETRYABLE_MAX_ATTEMPTS
                        else "retryable"
                    )
                    if state == "retryable":
                        if lane == "current":
                            # Same current-lane ceiling as the transport path:
                            # a truncated final inside the SLA window must not
                            # wait out a 12h+ backoff.
                            delay_hours = min(3 * (2 ** min(attempt_no - 1, 1)), 6)
                        else:
                            delay_hours = min(6 * (2 ** min(attempt_no - 1, 3)), 48)
                        retry_after = datetime.now(timezone.utc).replace(
                            tzinfo=None
                        ) + timedelta(hours=delay_hours)
                try:
                    failure_row, _failure_batch_id = self.repository.build_failure_row(
                        ManifestFailure(
                            game_id=candidate.game_id,
                            league=self.scope.competition_id,
                            season=self.scope.season_id,
                            state=state,
                            failure_code=(
                                "truncated" if truncated else FailureKind.CONTENT.value
                            ),
                            error=str(exc)[:4000],
                            retry_after=retry_after,
                            attempt_no=attempt_no,
                            game=candidate.game,
                            kickoff=candidate.kickoff,
                            is_opta=candidate.match_is_opta,
                            payload_sha256=(
                                response.sha256 if response is not None else None
                            ),
                            raw_uri=raw_uri,
                            transport_mode=(
                                response.route.value if response is not None else "none"
                            ),
                            proxy_mode="none",
                            http_status=(
                                response.status_code if response is not None else None
                            ),
                            direct_bytes=(
                                response.wire_bytes if response is not None else 0
                            ),
                        )
                    )
                    failure_rows.append(failure_row)
                except Exception as manifest_exc:
                    result.errors.append(
                        f"game {candidate.game_id} failure manifest: "
                        f"{type(manifest_exc).__name__}: {manifest_exc}"
                    )
                else:
                    if truncated:
                        failure_outcomes.append((state, str(candidate.game_id)))
                if not truncated:
                    result.errors.append(f"game {candidate.game_id}: {exc}")
            except ProxyUnavailable as exc:
                # Dead pool: no failure row, no attempt_no bump for this or
                # any later candidate; already parsed matches still commit.
                proxy_down = exc
                break
            except Exception as exc:
                result.errors.append(
                    f"game {candidate.game_id}: {type(exc).__name__}: {exc}"
                )
        try:
            if pending:
                try:
                    expected_batch_ids = tuple(
                        commit.batch_id for commit, _parsed in pending
                    )
                    committed_batch_ids = tuple(
                        self.repository.commit_matches(
                            [commit for commit, _parsed in pending]
                        )
                    )
                    if committed_batch_ids != expected_batch_ids:
                        raise RuntimeError(
                            "match repository returned different committed batch ids"
                        )
                except Exception as exc:
                    result.errors.append(f"match batch: {type(exc).__name__}: {exc}")
                else:
                    result.committed_batches["match"].extend(committed_batch_ids)
                    result.succeeded += len(pending)
                    for _commit, parsed in pending:
                        for name, dataset in parsed.datasets.items():
                            result.counts[name] = (
                                result.counts.get(name, 0) + dataset.row_count
                            )
                    self._record_event_type_dictionaries(pending, result)
        finally:
            if failure_rows:
                self._write_failure_batch("match", self.repository.write_failure_rows,
                                          failure_rows, failure_outcomes, result)
        if proxy_down is not None:
            raise proxy_down
        if candidates or result.succeeded:
            result.tables.extend(
                [
                    "iceberg.bronze.whoscored_matches",
                    "iceberg.bronze.whoscored_events",
                    "iceberg.bronze.whoscored_lineups",
                    "iceberg.bronze.whoscored_substitutions",
                    "iceberg.bronze.whoscored_formations",
                    "iceberg.bronze.whoscored_team_match_stats",
                    "iceberg.bronze.whoscored_player_match_stats",
                    "iceberg.bronze.whoscored_event_type_dictionary",
                    "iceberg.bronze.whoscored_match_ingest_manifest",
                ]
            )
        return result

    def _record_event_type_dictionaries(
        self, pending: Sequence[tuple[MatchCommit, Any]], result: EntityResult
    ) -> None:
        """Store each new page dictionary after its match batch committed."""

        for commit, parsed in pending:
            if not parsed.event_types:
                continue
            try:
                if self.repository.record_event_type_dictionary(
                    parsed.event_types,
                    game_id=commit.game_id,
                    parser_version=commit.parser_version,
                ):
                    result.counts["event_type_dictionary"] = result.counts.get(
                        "event_type_dictionary", 0
                    ) + len(parsed.event_types)
            except Exception as exc:
                result.errors.append(
                    f"event type dictionary (game {commit.game_id}): "
                    f"{type(exc).__name__}: {exc}"
                )
                return

    @staticmethod
    def _write_failure_batch(
        entity: str,
        write_rows: Callable,
        rows: list[dict[str, Any]],
        outcomes: list[tuple[str, str]],
        result: EntityResult,
    ) -> None:
        if not rows:
            return
        try:
            write_rows(rows)
        except Exception as exc:
            result.errors.append(
                f"{entity} failure manifests ({len(rows)} rows): "
                f"{type(exc).__name__}: {exc}"
            )
            return
        for state, value in outcomes:
            if state == "not_available":
                result.committed_batches[f"{entity}_not_available"].append(value)
                result.succeeded += 1
                result.counts["not_available"] = (
                    result.counts.get("not_available", 0) + 1
                )
            elif state == "retryable":
                result.retryable.append(value)
            else:
                result.terminal.append(value)

    def sync_previews(
        self,
        *,
        limit: Optional[int] = None,
        match_ids: Optional[Iterable[int]] = None,
        force_replay: bool = False,
        historical: bool = False,
    ) -> EntityResult:
        result = EntityResult(
            "previews",
            self.scope.spec,
            committed_batches={"preview": [], "preview_not_available": []},
        )
        self._ensure_schema_once()
        candidates = self.repository.list_preview_candidates(
            self.scope.competition_id,
            self.scope.season_id,
            limit=limit,
            match_ids=match_ids,
            force_replay=force_replay,
            **({"historical": True} if historical else {}),
        )
        result.attempted = len(candidates)
        result.attempted_snapshots["preview"] = {
            "schema_version": 1,
            "count": result.attempted,
            "payload_sha256": entity_id_payload_sha256(
                int(candidate["game_id"]) for candidate in candidates
            ),
        }
        failure_rows = []
        failure_outcomes = []
        pending: list[tuple[PreviewCommit, Any]] = []
        try:
            proxy_down = self._collect_preview_pages(
                candidates, pending, failure_rows, failure_outcomes, result,
            )
        finally:
            self._write_failure_batch(
                "preview", self.repository.write_preview_failure_rows,
                failure_rows, failure_outcomes, result,
            )
        if pending:
            try:
                expected_batch_ids = tuple(
                    commit.batch_id for commit, _parsed in pending
                )
                committed_batch_ids = tuple(
                    self.repository.commit_previews(
                        [commit for commit, _parsed in pending]
                    )
                )
                if committed_batch_ids != expected_batch_ids:
                    raise RuntimeError(
                        "preview repository returned different committed batch ids"
                    )
            except Exception as exc:
                result.errors.append(f"preview batch: {type(exc).__name__}: {exc}")
            else:
                result.committed_batches["preview"].extend(committed_batch_ids)
                result.succeeded += len(pending)
                for _commit, parsed in pending:
                    for name, dataset in parsed.datasets.items():
                        result.counts[name] = (
                            result.counts.get(name, 0) + dataset.row_count
                        )
        if proxy_down is not None:
            raise proxy_down
        if candidates:
            result.tables.extend(
                [
                    "iceberg.bronze.whoscored_missing_players",
                    "iceberg.bronze.whoscored_preview_lineups",
                    "iceberg.bronze.whoscored_preview_sections",
                    "iceberg.bronze.whoscored_preview_ingest_manifest",
                ]
            )
        return result

    def _collect_preview_pages(
        self,
        candidates: Sequence[Mapping[str, Any]],
        pending: list[tuple[PreviewCommit, Any]],
        failure_rows: list[dict[str, Any]],
        failure_outcomes: list[tuple[str, str]],
        result: EntityResult,
    ) -> Optional[ProxyUnavailable]:
        for candidate in candidates:
            target = preview_page_target(candidate["game_id"])
            parsed_holder: dict[str, Any] = {}

            def validate(response: TransportResponse) -> bool:
                parsed_holder["preview"] = parse_preview_bundle(
                    response.text,
                    scope=self.scope,
                    game_id=candidate["game_id"],
                    game=candidate["game"],
                    home_team=candidate["home_team"],
                    away_team=candidate["away_team"],
                )
                return True

            try:
                # Parser-version refreshes and due retries replay raw first;
                # a cache miss naturally reaches the source. Only a cadence
                # refresh after a successful snapshot bypasses that object so
                # mutable injury news is actually refreshed.
                response, raw_uri = self._fetch(
                    target,
                    validator=validate,
                    allow_cache=not bool(candidate["force_refresh"]),
                )
            except WhoScoredTransportError as exc:
                if exc.status_code in {404, 410}:
                    state = "not_available"
                elif exc.kind is FailureKind.CONTENT and not exc.retryable:
                    state = "parse_failed"
                else:
                    retryable_kinds = {
                        FailureKind.BUDGET,
                        FailureKind.BROWSER,
                        FailureKind.CACHE,
                        FailureKind.CLOUDFLARE,
                        FailureKind.CONFIG,
                        FailureKind.PROXY,
                        FailureKind.TIMEOUT,
                    }
                    state = (
                        "retryable"
                        if (exc.retryable or exc.kind in retryable_kinds)
                        else "terminal"
                    )
                attempt_no = int(candidate["attempt_no"])
                retry_after = None
                if state == "retryable":
                    delay_hours = min(6 * (2 ** min(attempt_no - 1, 3)), 48)
                    retry_after = datetime.now(timezone.utc).replace(
                        tzinfo=None
                    ) + timedelta(hours=delay_hours)
                try:
                    row, failure_batch_id = self.repository.build_preview_failure_row(
                        PreviewFailure(
                            game_id=int(candidate["game_id"]),
                            league=self.scope.competition_id,
                            season=self.scope.season_id,
                            game=str(candidate["game"]),
                            kickoff=candidate["date"],
                            state=state,
                            failure_code=exc.kind.value,
                            error=str(exc),
                            retry_after=retry_after,
                            attempt_no=attempt_no,
                            transport_mode=(exc.route.value if exc.route else "none"),
                            proxy_mode="none",
                            http_status=exc.status_code,
                            payload_sha256=getattr(exc, "payload_sha256", None),
                            raw_uri=getattr(exc, "raw_uri", None),
                        )
                    )
                    failure_rows.append(row)
                except Exception as manifest_exc:
                    result.errors.append(
                        f"preview {candidate['game_id']} failure manifest: "
                        f"{type(manifest_exc).__name__}: {manifest_exc}"
                    )
                else:
                    if state == "retryable":
                        failure_outcomes.append(("retryable", str(candidate["game_id"])))
                    elif state == "not_available":
                        expected_failure_batch_id = (
                            deterministic_preview_not_available_batch_id(
                                int(candidate["game_id"]),
                                league=self.scope.competition_id,
                                season=self.scope.season_id,
                                failure_code=exc.kind.value,
                                http_status=exc.status_code,
                                payload_sha256=getattr(exc, "payload_sha256", None),
                                raw_uri=getattr(exc, "raw_uri", None),
                            )
                        )
                        suffix = (
                            failure_batch_id.removeprefix(
                                PREVIEW_NOT_AVAILABLE_BATCH_ID_PREFIX
                            )
                            if isinstance(failure_batch_id, str)
                            else ""
                        )
                        if (
                            not isinstance(failure_batch_id, str)
                            or not failure_batch_id.startswith(
                                PREVIEW_NOT_AVAILABLE_BATCH_ID_PREFIX
                            )
                            or not _is_lower_sha256(suffix)
                            or failure_batch_id != expected_failure_batch_id
                        ):
                            result.errors.append(
                                f"preview {candidate['game_id']}: repository returned "
                                "no exact not-available outcome identity"
                            )
                        else:
                            failure_outcomes.append(("not_available", failure_batch_id))
                    elif state == "terminal":
                        failure_outcomes.append(("terminal", str(candidate["game_id"])))
                    else:
                        # Parser/content drift must fail visibly. Transport
                        # has already persisted the raw payload.
                        result.errors.append(f"preview {candidate['game_id']}: {exc}")
                continue

            try:
                parsed = parsed_holder["preview"]
                commit = PreviewCommit(
                    game_id=int(candidate["game_id"]),
                    league=self.scope.competition_id,
                    season=self.scope.season_id,
                    game=str(candidate["game"]),
                    kickoff=candidate["date"],
                    payload_sha256=response.sha256,
                    raw_uri=raw_uri,
                    missing_players=parsed.missing_players.rows,
                    transport_mode=response.route.value,
                    proxy_mode="none",
                    http_status=response.status_code,
                    direct_bytes=response.wire_bytes,
                    attempt_no=int(candidate["attempt_no"]),
                    datasets={
                        "preview_lineups": parsed.preview_lineups.rows,
                        "preview_sections": parsed.preview_sections.rows,
                    },
                    dataset_statuses={
                        name: dataset.status.value
                        for name, dataset in parsed.datasets.items()
                    },
                    parser_version=parsed.parser_version,
                )
                try:
                    self.repository.validate_preview_commit(commit)
                except ValueError as exc:
                    raise WhoScoredParseError(str(exc)) from exc
                pending.append((commit, parsed))
            except WhoScoredParseError as exc:
                try:
                    row, _ = self.repository.build_preview_failure_row(
                        PreviewFailure(
                            game_id=int(candidate["game_id"]),
                            league=self.scope.competition_id,
                            season=self.scope.season_id,
                            game=str(candidate["game"]),
                            kickoff=candidate["date"],
                            state="parse_failed",
                            failure_code=FailureKind.CONTENT.value,
                            error=str(exc),
                            retry_after=None,
                            attempt_no=int(candidate["attempt_no"]),
                            payload_sha256=response.sha256,
                            raw_uri=raw_uri,
                            transport_mode=response.route.value,
                            proxy_mode="none",
                            http_status=response.status_code,
                            direct_bytes=response.wire_bytes,
                        )
                    )
                    failure_rows.append(row)
                except Exception as manifest_exc:
                    result.errors.append(
                        f"preview {candidate['game_id']} failure manifest: "
                        f"{type(manifest_exc).__name__}: {manifest_exc}"
                    )
                result.errors.append(f"preview {candidate['game_id']}: {exc}")
            except ProxyUnavailable as exc:
                return exc
            except Exception as exc:
                result.errors.append(
                    f"preview {candidate['game_id']}: {type(exc).__name__}: {exc}"
                )
        return None

    def _profile_candidate_scopes(
        self,
        selectors: Optional[Iterable[CatalogSeason | WhoScoredScope | str]],
    ) -> tuple[WhoScoredScope, ...]:
        """Resolve and deduplicate the roster scopes for one global profile run."""
        raw_selectors = (self.scope,) if selectors is None else tuple(selectors)
        resolved: list[WhoScoredScope] = []
        seen: set[str] = set()
        for selector in raw_selectors:
            if isinstance(selector, CatalogSeason):
                configured = self.catalog.resolve_scope(
                    selector.scope.competition_id, selector.scope.season_id
                )
            elif isinstance(selector, WhoScoredScope):
                configured = self.catalog.resolve_scope(
                    selector.competition_id, selector.season_id
                )
            elif isinstance(selector, str):
                configured = self.catalog.parse_scope_spec(selector)
            else:
                raise TypeError(
                    "profile candidate scopes must be catalog scopes or canonical specs"
                )
            competition = self.catalog.competition(configured.scope.competition_id)
            if not competition.whoscored_enabled:
                raise ValueError(
                    f"WhoScored is not enabled for {configured.scope.competition_id}"
                )
            if configured.scope.spec not in seen:
                seen.add(configured.scope.spec)
                resolved.append(configured.scope)
        if not resolved:
            raise ValueError("profile ingestion requires at least one candidate scope")
        return tuple(resolved)

    def sync_profiles(
        self,
        *,
        limit: int = 500,
        candidate_scopes: Optional[
            Iterable[CatalogSeason | WhoScoredScope | str]
        ] = None,
        player_ids: Optional[Iterable[int]] = None,
    ) -> EntityResult:
        self._ensure_schema_once()
        scopes = self._profile_candidate_scopes(candidate_scopes)
        result = EntityResult(
            "profiles",
            ",".join(scope.spec for scope in scopes),
            committed_batches={"profile": [], "profile_not_available": []},
        )
        if player_ids is None:
            selected_player_ids = self.repository.list_profile_candidates(
                scopes=scopes,
                limit=limit,
            )
        else:
            raw_player_ids = list(player_ids)
            if any(
                type(value) is not int or value <= 0 for value in raw_player_ids
            ) or raw_player_ids != sorted(set(raw_player_ids)):
                raise ValueError(
                    "explicit profile player_ids must be sorted unique IDs"
                )
            selected_player_ids = list(raw_player_ids)
            if len(selected_player_ids) > int(limit):
                raise ValueError("explicit profile player_ids exceed the task limit")
        result.attempted = len(selected_player_ids)
        result.attempted_snapshots["profile"] = {
            "schema_version": 1,
            "count": result.attempted,
            "payload_sha256": entity_id_payload_sha256(selected_player_ids),
        }
        failure_rows = []
        failure_outcomes = []
        pending_commits: list[ProfileCommit] = []
        try:
            self._collect_profile_pages(
                selected_player_ids, pending_commits, failure_rows, failure_outcomes, result,
            )
        finally:
            self._write_failure_batch(
                "profile", self.repository.write_profile_failure_rows,
                failure_rows, failure_outcomes, result,
            )
        if pending_commits:
            chunk_size = max(1, int(PROFILE_COMMIT_CHUNK_SIZE))
            chunks = (
                (pending_commits,)
                if len(pending_commits) <= chunk_size
                else tuple(
                    pending_commits[offset : offset + chunk_size]
                    for offset in range(0, len(pending_commits), chunk_size)
                )
            )
            committed_versions = 0
            committed_participations = 0
            committed_characteristics = 0
            try:
                for chunk in chunks:
                    expected_batch_ids = tuple(commit.batch_id for commit in chunk)
                    committed_batch_ids = tuple(
                        self.repository.commit_profiles(chunk)
                    )
                    if committed_batch_ids != expected_batch_ids:
                        raise RuntimeError(
                            "profile repository returned different committed batch ids"
                        )
                    result.committed_batches["profile"].extend(committed_batch_ids)
                    result.succeeded += len(chunk)
                    committed_versions += len(chunk)
                    committed_participations += sum(
                        len(commit.participations) for commit in chunk
                    )
                    committed_characteristics += sum(
                        len(commit.characteristics) for commit in chunk
                    )
            except Exception as exc:
                result.errors.append(f"profile batch: {type(exc).__name__}: {exc}")
            if committed_versions:
                result.counts["player_profile_versions"] = committed_versions
                result.counts["player_stage_participations"] = committed_participations
                result.counts["player_characteristics"] = committed_characteristics
        if selected_player_ids:
            result.tables.extend(
                [
                    "iceberg.bronze.whoscored_player_profile_versions",
                    "iceberg.bronze.whoscored_player_stage_participations",
                    "iceberg.bronze.whoscored_player_characteristics",
                    "iceberg.bronze.whoscored_profile_ingest_manifest",
                ]
            )
        return result

    def _collect_profile_pages(
        self,
        selected_player_ids: Sequence[int],
        pending_commits: list[ProfileCommit],
        failure_rows: list[dict[str, Any]],
        failure_outcomes: list[tuple[str, str]],
        result: EntityResult,
    ) -> None:
        parser_replays = self.repository.list_profile_parser_replays(
            selected_player_ids
        )
        max_cf_streak = _max_consecutive_cf_failures_from_env()
        consecutive_cf_failures = 0
        for idx, player_id in enumerate(selected_player_ids):
            target = profile_page_target(player_id)
            parsed_holder: dict[str, Any] = {}

            def validate(response: TransportResponse) -> bool:
                parsed = parse_profile_bundle(response.text, player_id=player_id)
                parsed_holder["profile"] = parsed
                if parsed.participations.status is DatasetStatus.NOT_AVAILABLE:
                    raise WhoScoredParseError(
                        "profile participation/playerStatistics structure is absent"
                    )
                row = parsed.profiles.rows[0]
                useful = sum(
                    row.get(key) is not None
                    for key in (
                        "date_of_birth",
                        "height_cm",
                        "nationality",
                        "current_team_id",
                        "shirt_number",
                        "age",
                        "positions",
                    )
                )
                # WhoScored legitimately omits biographical fields for some
                # reserve/new players while still publishing their team,
                # position and tournament participation.  Those are valid
                # profiles, not parser drift.  Requiring a name plus one
                # independent descriptor keeps challenge/error shells out
                # without rejecting sparse source records.
                if not row.get("name") or useful < 1:
                    raise WhoScoredParseError("profile lacks required identity fields")
                return True

            try:
                response, raw_uri = self._fetch(
                    target,
                    validator=validate,
                    allow_cache=True,
                    # A parser-version change rereads the stored page of any
                    # age (#1483); only cadence refreshes reach the source.
                    cache_ttl=(
                        None
                        if player_id in parser_replays
                        else timedelta(days=PROFILE_REFRESH_DAYS)
                    ),
                )
            except WhoScoredTransportError as exc:
                # Local safety ceilings and storage/proxy infrastructure
                # failures are task-scoped, not permanent facts about a
                # player.  Marking them terminal would blacklist the profile
                # forever after one capped run.
                retryable_kinds = {
                    FailureKind.BUDGET,
                    FailureKind.CACHE,
                    FailureKind.CONFIG,
                    FailureKind.PROXY,
                    FailureKind.TIMEOUT,
                }
                if exc.status_code in {404, 410}:
                    state = "not_available"
                elif exc.kind is FailureKind.CONTENT and not exc.retryable:
                    state = "parse_failed"
                else:
                    state = (
                        "retryable"
                        if exc.retryable or exc.kind in retryable_kinds
                        else "terminal"
                    )
                retry_after = (
                    datetime.now(timezone.utc).replace(tzinfo=None)
                    + timedelta(hours=24)
                    if state == "retryable"
                    else None
                )
                try:
                    row, failure_batch_id = self.repository.build_profile_failure_row(
                        player_id=player_id,
                        state=state,
                        failure_code=exc.kind.value,
                        error=str(exc),
                        retry_after=retry_after,
                        transport_mode=exc.route.value if exc.route else "none",
                        proxy_mode="none",
                        http_status=exc.status_code,
                        payload_sha256=getattr(exc, "payload_sha256", None),
                        raw_uri=getattr(exc, "raw_uri", None),
                    )
                    failure_rows.append(row)
                except Exception as manifest_exc:
                    result.errors.append(
                        f"profile {player_id} failure manifest: "
                        f"{type(manifest_exc).__name__}: {manifest_exc}"
                    )
                else:
                    if state == "parse_failed":
                        result.errors.append(f"profile {player_id}: {exc}")
                    elif state == "not_available":
                        expected_failure_batch_id = (
                            deterministic_profile_not_available_batch_id(
                                player_id,
                                failure_code=exc.kind.value,
                                http_status=exc.status_code,
                                payload_sha256=getattr(exc, "payload_sha256", None),
                                raw_uri=getattr(exc, "raw_uri", None),
                            )
                        )
                        suffix = (
                            failure_batch_id.removeprefix(
                                PROFILE_NOT_AVAILABLE_BATCH_ID_PREFIX
                            )
                            if isinstance(failure_batch_id, str)
                            else ""
                        )
                        if (
                            not isinstance(failure_batch_id, str)
                            or not failure_batch_id.startswith(
                                PROFILE_NOT_AVAILABLE_BATCH_ID_PREFIX
                            )
                            or not _is_lower_sha256(suffix)
                            or failure_batch_id != expected_failure_batch_id
                        ):
                            result.errors.append(
                                f"profile {player_id}: repository returned no exact "
                                "not-available outcome identity"
                            )
                        else:
                            failure_outcomes.append(("not_available", failure_batch_id))
                    else:
                        failure_outcomes.append((state, str(player_id)))
                if _is_cf_or_browser_challenge_failure(exc):
                    consecutive_cf_failures += 1
                    if max_cf_streak > 0 and consecutive_cf_failures >= max_cf_streak:
                        remaining = len(selected_player_ids) - (idx + 1)
                        if remaining > 0:
                            logger.warning(
                                "WhoScored stopping profile batch early for %s after %d "
                                "consecutive Cloudflare/browser failures "
                                "(%d/%d candidates left untouched)",
                                self.scope.spec,
                                consecutive_cf_failures,
                                remaining,
                                len(selected_player_ids),
                            )
                        break
                else:
                    consecutive_cf_failures = 0
                continue

            consecutive_cf_failures = 0
            try:
                parsed = parsed_holder["profile"]
                profile = dict(parsed.profiles.rows[0])
                if profile.get("date_of_birth"):
                    profile["date_of_birth"] = date.fromisoformat(
                        profile["date_of_birth"]
                    )
            except (WhoScoredParseError, ValueError) as exc:
                try:
                    row, _ = self.repository.build_profile_failure_row(
                        player_id=player_id,
                        state="parse_failed",
                        failure_code=FailureKind.CONTENT.value,
                        error=str(exc),
                        retry_after=None,
                        transport_mode=response.route.value,
                        proxy_mode="none",
                        http_status=response.status_code,
                        direct_bytes=response.wire_bytes,
                        payload_sha256=response.sha256,
                        raw_uri=raw_uri,
                    )
                    failure_rows.append(row)
                except Exception as manifest_exc:
                    result.errors.append(
                        f"profile {player_id} failure manifest: "
                        f"{type(manifest_exc).__name__}: {manifest_exc}"
                    )
                else:
                    result.errors.append(f"profile {player_id}: {exc}")
                continue

            pending_commits.append(
                ProfileCommit(
                    player_id=player_id,
                    profile=profile,
                    payload_sha256=response.sha256,
                    raw_uri=raw_uri,
                    transport_mode=response.route.value,
                    proxy_mode="none",
                    direct_bytes=response.wire_bytes,
                    parser_version=parsed.parser_version,
                    participations=parsed.participations.rows,
                    participations_status=parsed.participations.status.value,
                    characteristics=parsed.characteristics.rows,
                )
            )

    def traffic_stats(self) -> dict[str, Any]:
        return self.transport.get_traffic_stats()

    def probe_egress(self) -> None:
        """ipify through the pool before a work item (#1476)."""
        self.transport.probe_egress()

    def close(self) -> None:
        try:
            if (
                getattr(self, "_owns_transport", True)
                and getattr(self, "transport", None) is not None
            ):
                self.transport.close()
        finally:
            if getattr(self, "_owns_repository", False):
                repo_closer = getattr(getattr(self, "repository", None), "close", None)
                if callable(repo_closer):
                    try:
                        repo_closer()
                    except Exception:
                        logger.debug(
                            "WhoScoredIngestService repository close failed",
                            exc_info=True,
                        )

    def __enter__(self) -> "WhoScoredIngestService":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False
