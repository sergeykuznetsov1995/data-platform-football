"""Production wiring for SofaScore endpoint specs, raw replay and lineage."""

from __future__ import annotations

import os
from dataclasses import replace
from dataclasses import dataclass
from typing import Iterable, Mapping, Optional, Sequence

from scrapers.sofascore.adapters import (
    PrefetchedCaptureTransport,
    PyIcebergManifestStore,
    TrinoManifestStore,
)
from scrapers.sofascore.iceberg_writer import use_pyiceberg_bronze_writer
from scrapers.sofascore.capture_engine import (
    CaptureSink,
    CaptureResult,
    EndpointSpec,
    HttpPayload,
    SchemaValidationError,
    SofaScoreCaptureEngine,
)
from scrapers.sofascore.manifest import (
    BatchingManifestStore,
    EndpointManifest,
    JsonFileManifestStore,
    ManifestKey,
    ManifestStatus,
    ManifestStore,
    utc_now_iso,
)
from scrapers.sofascore.rate_control import production_rate_limiter
from scrapers.sofascore.writer_lock import optional_manifest_writer_lock
from scrapers.sofascore.raw_store import (
    PayloadTarget,
    RawPayloadNotFound,
    RawPayloadStore,
)
from scrapers.sofascore.workload_plan import allocation_budget_bytes
from scripts.proxy_filter.budget import (
    ProductionBudgetUnavailable,
    SharedBudgetLedger,
    load_verified_policy,
)


EVENT_PATHS = {
    'event': '/api/v1/event/{target_id}',
    'lineups': '/api/v1/event/{target_id}/lineups',
    'statistics': '/api/v1/event/{target_id}/statistics',
    'shotmap': '/api/v1/event/{target_id}/shotmap',
    'incidents': '/api/v1/event/{target_id}/incidents',
}

PLAYER_PATHS = {
    'player_profile': '/api/v1/player/{target_id}',
    'player_season_statistics': (
        '/api/v1/player/{target_id}/unique-tournament/'
        '{source_tournament_id}/season/{source_season_id}/statistics/overall'
    ),
}

PLAYER_TARGET_TYPES = {
    'player_profile': 'player',
    'player_season_statistics': 'season_player',
}


@dataclass(frozen=True)
class CaptureRuntime:
    engine: SofaScoreCaptureEngine
    manifest_store: ManifestStore
    raw_store: RawPayloadStore
    budget_error: Optional[str] = None


class DeferredMaterialization(RuntimeError):
    """Raw/parser succeeded; Bronze commit must finalize the endpoint."""


class DeferredCaptureSink(CaptureSink):
    def write(self, key, datasets, raw) -> None:
        raise DeferredMaterialization(
            f'endpoint {key.endpoint} awaits atomic Bronze MERGE'
        )


def _with_allocation_headroom(policy):
    """Give the local ledger the same enforcement cap as the signed allocation.

    The artifact keeps the honest measured maximum; every ENFORCEMENT cap on
    the paid path is that maximum plus the structural headroom (#1044).  The
    signed plan already applies it to ``WorkloadAllocation.budget_bytes``, so
    the class-scoped local policy has to agree byte for byte: otherwise
    ``_AllocationBudgetView`` rejects the run as a provenance mismatch.

    A resumed allocation can warm the browser on any missing endpoint. Cold
    per-request measurements attribute that bootstrap to the first endpoint
    of the sample, so they cannot cap a different first endpoint on resume.
    Reserve the unchanged signed class remainder for each known endpoint; the
    shared ledger and gateway still enforce the exact allocation total. Keep
    the artifact's per-request observations unchanged.
    """

    return replace(
        policy,
        hard_run_bytes=allocation_budget_bytes(policy.hard_run_bytes),
        endpoint_reservation_bytes={
            endpoint: allocation_budget_bytes(policy.hard_run_bytes)
            for endpoint in policy.endpoint_reservation_bytes
        },
    )


def build_manifest_store(manifest_backend: Optional[str] = None) -> ManifestStore:
    """Create one store for a scope phase's planning and capture runtimes."""
    backend = (
        manifest_backend
        or os.environ.get('SOFASCORE_MANIFEST_BACKEND')
        or 'json'
    ).strip().lower()
    batch_size = max(
        1, int(os.environ.get('SOFASCORE_MANIFEST_BATCH_SIZE', '2000'))
    )
    if backend == 'pyiceberg' or (
        backend == 'trino' and use_pyiceberg_bronze_writer()
    ):
        store = BatchingManifestStore(
            PyIcebergManifestStore(),
            max_pending=batch_size,
            commit_lock=optional_manifest_writer_lock,
        )
    elif backend == 'trino':
        from scrapers.base.trino_manager import TrinoTableManager

        # Explicit SOFASCORE_BRONZE_WRITER=trino rollback path.
        store = BatchingManifestStore(
            TrinoManifestStore(TrinoTableManager()),
            max_pending=batch_size,
            commit_lock=optional_manifest_writer_lock,
        )
    elif backend == 'json':
        path = os.environ.get(
            'SOFASCORE_MANIFEST_PATH', '/tmp/sofascore-endpoint-manifest.json'
        )
        store = JsonFileManifestStore(path)
    else:
        raise ValueError(f'unsupported SofaScore manifest backend: {backend!r}')
    return store


def build_capture_runtime(
    *,
    run_id: str,
    task_id: str,
    raw_store_uri: Optional[str] = None,
    manifest_backend: Optional[str] = None,
    workload_class: Optional[str] = None,
    manifest_store: Optional[ManifestStore] = None,
) -> CaptureRuntime:
    """Build the shared CLI/DAG/backfill raw+manifest runtime.

    Airflow sets ``SOFASCORE_MANIFEST_BACKEND=trino``.  A standalone CLI uses
    the same state machine with an atomic JSON manifest, which keeps offline
    fixture/smoke runs independent of a live lakehouse.
    """
    raw_uri = (
        raw_store_uri
        or os.environ.get('SOFASCORE_RAW_STORE_URI')
        or 'file:///tmp/sofascore-raw'
    )
    raw_store = RawPayloadStore.from_uri(raw_uri)
    if manifest_store is None:
        manifest_store = build_manifest_store(manifest_backend)
    budget = None
    budget_error = None
    artifact_path = os.environ.get('SOFASCORE_PROXY_BUDGET_ARTIFACT', '').strip()
    ledger_path = os.environ.get('SOFASCORE_PROXY_BUDGET_LEDGER', '').strip()
    if bool(artifact_path) != bool(ledger_path):
        budget_error = (
            'SOFASCORE_PROXY_BUDGET_ARTIFACT and '
            'SOFASCORE_PROXY_BUDGET_LEDGER must be configured together'
        )
    elif artifact_path:
        try:
            policy = load_verified_policy(
                artifact_path,
                workload_class=workload_class,
            )
            # ``workload_class`` is set exactly when a signed allocation drives
            # this run (the runner derives it from the plan), so this is the
            # one seam where the local caps must match the plan's budget.
            if workload_class:
                policy = _with_allocation_headroom(policy)
            budget = SharedBudgetLedger(ledger_path, policy)
        except ProductionBudgetUnavailable as exc:
            # A bad/unreviewed canary must not disable raw replay or exact
            # no-op runs. Paid EndpointSpecs still fail closed because the
            # engine receives no budget ledger.
            budget_error = str(exc)

    engine = SofaScoreCaptureEngine(
        raw_store=raw_store,
        manifest_store=manifest_store,
        transport=PrefetchedCaptureTransport({}),
        sink=DeferredCaptureSink(),
        run_id=run_id,
        task_id=task_id,
        budget=budget,
        rate_limiter=production_rate_limiter(os.environ),
        max_workers=max(1, int(os.environ.get('SOFASCORE_MAX_CONCURRENCY', '4'))),
    )
    return CaptureRuntime(engine, manifest_store, raw_store, budget_error)


def _schema_validator(endpoint: str):
    def validate(payload):
        if not isinstance(payload, dict):
            return False
        if endpoint == 'event':
            value = payload.get('event', payload)
            season_obj = value.get('season') if isinstance(value, dict) else None
            season_id = (
                season_obj.get('id') if isinstance(season_obj, dict) else None
            )
            structurally_valid = (
                isinstance(value, dict)
                and value.get('id') is not None
                and isinstance(season_obj, dict)
                and not isinstance(season_id, bool)
                and season_id not in (None, '')
                and isinstance(value.get('homeTeam'), dict)
                and isinstance(value.get('awayTeam'), dict)
            )
        elif endpoint == 'lineups':
            structurally_valid = all(
                side in payload
                and isinstance(payload.get(side), dict)
                and 'players' in payload[side]
                and isinstance(payload[side].get('players'), list)
                for side in ('home', 'away')
            )
        else:
            required_key = {
                'statistics': 'statistics',
                'shotmap': 'shotmap',
                'incidents': 'incidents',
            }[endpoint]
            structurally_valid = (
                required_key in payload
                and isinstance(payload.get(required_key), list)
            )
        if not structurally_valid:
            return False

        # The versioned coverage contract owns required JSON paths and arrays
        # that must survive exact raw capture. Cardinality is intentionally not
        # checked here: parser row counts are only available after this gate.
        from dags.utils.sofascore_dq import validate_raw_payload

        return validate_raw_payload(endpoint, payload).passed

    return validate


def _empty_predicate(endpoint: str):
    def empty(payload):
        if endpoint == 'event':
            return not bool(payload.get('event', payload))
        if endpoint == 'lineups':
            return not any(
                (payload.get(side) or {}).get('players')
                for side in ('home', 'away')
            )
        return not bool(payload.get({
            'statistics': 'statistics',
            'shotmap': 'shotmap',
            'incidents': 'incidents',
        }[endpoint]))

    return empty


def _validated_normalized_rows(endpoint: str, payload, rows):
    """Require the declared raw collection to survive normalization exactly."""

    materialized = list(rows)
    from dags.utils.sofascore_dq import validate_raw_payload

    report = validate_raw_payload(
        endpoint,
        payload,
        normalized_row_count=len(materialized),
    )
    if not report.passed:
        findings = "; ".join(
            f"{finding.code}: {finding.message}" for finding in report.findings
        )
        raise SchemaValidationError(
            f"{endpoint} raw-to-normalized cardinality failed: {findings}"
        )
    return materialized


def _parsers(endpoint: str, target_id: str):
    # Lazy import avoids importing pandas/soccerdata for manifest-only checks.
    from scrapers.sofascore.scraper import SofaScoreScraper

    if endpoint == 'event':
        return {
            'events': lambda payload: list(filter(None, [
                SofaScoreScraper._flatten_full_event(target_id, payload)
            ])),
            'event_participants': lambda payload: (
                SofaScoreScraper._flatten_event_participants(target_id, payload)
            ),
            'venue': lambda payload: list(filter(None, [
                SofaScoreScraper._flatten_event_venue(target_id, payload)
            ])),
        }
    if endpoint == 'lineups':
        def ratings(payload):
            return [
                row
                for side in ('home', 'away')
                for row in SofaScoreScraper._flatten_lineup_side(
                    target_id, side, payload.get(side) or {}
                )
            ]

        def lineups(payload):
            rows = [
                {key: value for key, value in row.items() if key != 'rating'}
                for row in ratings(payload)
            ]
            return _validated_normalized_rows('lineups', payload, rows)

        return {
            'player_ratings': ratings,
            'lineups': lineups,
            'event_player_stats': lambda payload: (
                SofaScoreScraper._flatten_event_player_stats_from_lineups(
                    target_id, payload
                )
            ),
        }
    if endpoint == 'statistics':
        return {
            'match_stats': lambda payload: (
                _validated_normalized_rows(
                    'statistics',
                    payload,
                    SofaScoreScraper._flatten_match_stats(target_id, payload),
                )
            )
        }
    if endpoint == 'shotmap':
        return {
            'event_shotmap': lambda payload: (
                _validated_normalized_rows(
                    'shotmap',
                    payload,
                    SofaScoreScraper._flatten_shotmap(target_id, payload),
                )
            )
        }
    return {
        'incidents': lambda payload: (
            _validated_normalized_rows(
                'incidents',
                payload,
                SofaScoreScraper._flatten_incidents(target_id, payload),
            )
        )
    }


def _player_schema_validator(endpoint: str, target_id: str):
    def validate(payload):
        if not isinstance(payload, dict):
            return False
        if endpoint == 'player_profile':
            if 'player' not in payload:
                return False
            player = payload.get('player')
            if player is None:
                return True
            return (
                isinstance(player, dict)
                and player.get('id') is not None
                and str(player.get('id')) == target_id
            )
        statistics = payload.get('statistics')
        team = payload.get('team')
        return (
            'statistics' in payload
            and isinstance(statistics, dict)
            and (team is None or isinstance(team, dict))
        )

    return validate


def _player_empty_predicate(endpoint: str):
    def empty(payload):
        if endpoint == 'player_profile':
            return payload.get('player') is None
        return not bool(payload.get('statistics'))

    return empty


def _player_parsers(
    endpoint: str,
    target_id: str,
    source_tournament_id: int,
    source_season_id: int,
):
    # Reuse the compatibility flatteners so replay and legacy Bronze keep the
    # same column contract while exact raw bytes remain the source of truth.
    from scrapers.sofascore.scraper import SofaScoreScraper

    if endpoint == 'player_profile':
        return {
            'player_profile': lambda payload: list(filter(None, [
                SofaScoreScraper._flatten_player_profile(payload)
            ]))
        }
    return {
        'player_season_stats': lambda payload: list(filter(None, [
            SofaScoreScraper._flatten_player_season_stats(
                target_id,
                source_tournament_id,
                source_season_id,
                payload,
            )
        ]))
    }


def build_event_spec(
    *,
    source_tournament_id: str | int,
    source_season_id: str | int,
    target_id: str | int,
    endpoint: str,
    freshness_key: str,
    paid_proxy: bool,
    allow_not_supported_404: bool = False,
) -> EndpointSpec:
    endpoint = str(endpoint)
    if endpoint not in EVENT_PATHS:
        raise ValueError(f'unsupported event endpoint: {endpoint!r}')
    target = str(target_id)
    path = EVENT_PATHS[endpoint].format(target_id=target)
    return EndpointSpec(
        key=ManifestKey(
            source_tournament_id=str(source_tournament_id),
            source_season_id=str(source_season_id),
            target_type='event',
            target_id=target,
            endpoint=endpoint,
            freshness_key=str(freshness_key),
        ),
        url=f'https://www.sofascore.com{path}',
        schema_validator=_schema_validator(endpoint),
        empty_predicate=_empty_predicate(endpoint),
        parsers=_parsers(endpoint, target),
        paid_proxy=paid_proxy,
        # Every event endpoint in the coverage contract is required for a
        # scheduled event, so before the final whistle a 404 means "not
        # published yet, retry later" and stays retryable. For a FINISHED
        # match (freshness_key == 'final', or an explicit post-maturity repair
        # recheck with allow_not_supported_404=True, #2768) the same 404 is the
        # source stating it never published this endpoint and never will (#1039:
        # historical seasons carry permanent lineups holes) — a terminal
        # NOT_SUPPORTED that endpoint resume skips instead of retrying forever.
        not_supported_http_statuses=(
            (404,)
            if str(freshness_key) == 'final' or allow_not_supported_404
            else ()
        ),
    )


def build_player_spec(
    *,
    source_tournament_id: str | int,
    source_season_id: str | int,
    target_id: str | int,
    endpoint: str,
    freshness_key: str,
    paid_proxy: bool,
) -> EndpointSpec:
    """Build a raw/replay spec for one exact player payload.

    Profile snapshots are keyed to the requested source competition season even
    though SofaScore's profile URL itself is season-independent. This prevents
    a current-club snapshot from being materialized without capture-season
    lineage. Season statistics always use the explicit tournament and season
    IDs in the source URL; no latest/default-season fallback exists here.
    """
    endpoint = str(endpoint)
    if endpoint not in PLAYER_PATHS:
        raise ValueError(f'unsupported player endpoint: {endpoint!r}')
    target = str(target_id).strip()
    source_tournament = str(source_tournament_id).strip()
    source_season = str(source_season_id).strip()
    if not target or not source_tournament or not source_season:
        raise ValueError('player and source tournament/season IDs must not be empty')
    try:
        numeric_tournament = int(source_tournament)
        numeric_season = int(source_season)
    except ValueError as exc:
        raise ValueError('SofaScore tournament and season IDs must be integers') from exc
    if numeric_tournament <= 0 or numeric_season <= 0:
        raise ValueError('SofaScore tournament and season IDs must be positive')
    path = PLAYER_PATHS[endpoint].format(
        target_id=target,
        source_tournament_id=source_tournament,
        source_season_id=source_season,
    )
    return EndpointSpec(
        key=ManifestKey(
            source_tournament_id=source_tournament,
            source_season_id=source_season,
            target_type=PLAYER_TARGET_TYPES[endpoint],
            target_id=target,
            endpoint=endpoint,
            freshness_key=str(freshness_key),
        ),
        url=f'https://www.sofascore.com{path}',
        schema_validator=_player_schema_validator(endpoint, target),
        empty_predicate=_player_empty_predicate(endpoint),
        parsers=_player_parsers(
            endpoint,
            target,
            numeric_tournament,
            numeric_season,
        ),
        paid_proxy=paid_proxy,
        # On closed final seasons a 404 profile means SofaScore permanently
        # deleted/never published the player page (matching build_event_spec);
        # active weekly runs keep 404 retryable. The 95% profile gate in
        # run_sofascore_scraper still blocks mass-404 outages.
        not_supported_http_statuses=(
            (404,)
            if endpoint != 'player_profile' or str(freshness_key) == 'final'
            else ()
        ),
    )


def endpoint_resume_plan(
    manifest_store: ManifestStore,
    specs: Iterable[EndpointSpec],
) -> dict[str, tuple[str, ...]]:
    """Return only non-terminal endpoint names, grouped by target id."""
    plan: dict[str, list[str]] = {}
    for spec in specs:
        record = manifest_store.get(spec.key)
        if record is not None and record.is_terminal:
            continue
        plan.setdefault(spec.key.target_id, []).append(spec.key.endpoint)
    return {target: tuple(names) for target, names in plan.items()}


# Endpoints a scope probe may exclude; ``event`` is the match's identity and
# is never trimmed.
_PROBE_EXCLUDABLE_ENDPOINTS = frozenset(EVENT_PATHS) - {'event'}


def scope_probe_exclusions(
    manifest_store: ManifestStore,
    probe_specs: Iterable[EndpointSpec],
    *,
    min_matches: int = 3,
) -> frozenset[str]:
    """Reconstruct a legacy A2 verdict for saved-manifest replay only.

    Normal production capture does not use this all-or-nothing first-batch
    rule. New availability observations use ``scope_endpoint_availability``
    and never infer terminal unsupported states for unobserved targets.
    """
    verdicts: dict[str, list[bool]] = {}
    for spec in probe_specs:
        endpoint = spec.key.endpoint
        if endpoint not in _PROBE_EXCLUDABLE_ENDPOINTS:
            continue
        record = manifest_store.get(spec.key)
        if record is None or not record.is_terminal:
            continue
        verdicts.setdefault(endpoint, []).append(
            record.status == ManifestStatus.NOT_SUPPORTED
        )
    return frozenset(
        endpoint
        for endpoint, flags in verdicts.items()
        if len(flags) >= min_matches and all(flags)
    )


def scope_endpoint_availability(
    records: Iterable[EndpointManifest],
    *,
    source_tournament_id: str | int,
    source_season_id: str | int,
    control_match_ids: Sequence[str] = (),
) -> dict[str, dict]:
    """Measure real final HTTP evidence; never infer unobserved matches.

    A saved 404 must retain raw lineage. Old scope-probe synthetic records,
    repair freshness and transport failures cannot vote on availability.
    A 2xx in the late CONTROL sample resets the low-availability verdict.
    """
    scope = str(source_tournament_id), str(source_season_id)
    observations: dict[str, dict[str, EndpointManifest]] = {}
    for record in records:
        key = record.key
        if (key.as_tuple()[:2] != scope or key.target_type != 'event'
                or key.freshness_key != 'final' or key.endpoint not in EVENT_PATHS
                or not record.raw_content_hash or not record.raw_blob_key):
            continue
        real_404 = (record.status == ManifestStatus.NOT_SUPPORTED
                    and record.http_status == 404)
        real_2xx = record.is_terminal and record.http_status is not None and 200 <= record.http_status < 300
        if real_404 or real_2xx:
            observations.setdefault(key.endpoint, {})[key.target_id] = record
    controls = tuple(dict.fromkeys(str(target) for target in control_match_ids))
    report = {}
    for endpoint, observed in sorted(observations.items()):
        count_404 = sum(record.http_status == 404 for record in observed.values())
        count = len(observed)
        threshold = count >= 20 and count_404 * 100 >= count * 95
        outcomes = {target: observed[target].http_status if target in observed else None
                    for target in controls}
        reset = any(status is not None and 200 <= status < 300
                    for status in outcomes.values())
        report[endpoint] = {
            'observed_matches': count,
            'real_404_matches': count_404,
            'threshold_met': threshold,
            'low_availability': threshold and not reset,
            'mixed_availability': count_404 > 0 and count_404 < count,
            'control_http_status': outcomes,
            'control_reset': threshold and reset,
        }
    return report


def _has_replayable_raw(raw_store: RawPayloadStore, spec: EndpointSpec) -> bool:
    try:
        _, raw = raw_store.load_bytes(spec.raw_target)
    except RawPayloadNotFound:
        return False
    return 200 <= raw.http_status < 300 and raw.http_status != 204


def apply_endpoint_exclusions(
    specs: Iterable[EndpointSpec],
    excluded: Iterable[str],
    *,
    raw_store: RawPayloadStore,
) -> list[EndpointSpec]:
    """Mark ``excluded`` endpoints unsupported: the engine records
    ``not_supported`` for them without touching the source.

    A spec that already holds a usable (2xx, non-204) raw payload — e.g. a
    nonterminal ``DeferredMaterialization`` whose Bronze MERGE was interrupted
    — is left supported so the engine replays and materializes the saved
    evidence instead of overwriting it with a synthetic ``not_supported``.
    """
    names = frozenset(excluded)
    return [
        replace(
            spec,
            supported=False,
            unsupported_reason=(
                f"scope probe: source does not publish {spec.key.endpoint} "
                "(every sampled match answered 404)"
            ),
        )
        if spec.key.endpoint in names and not _has_replayable_raw(raw_store, spec)
        else spec
        for spec in specs
    ]


def ingest_prefetched_records(
    runtime: CaptureRuntime,
    *,
    specs: Mapping[tuple[str, str], EndpointSpec],
    records: Mapping[str, Mapping[str, object]],
) -> list[CaptureResult]:
    """Persist exact already-captured records through the canonical engine.

    This is intended for zero-paid direct captures and tests. A paid browser
    path must call ``authorize_request`` before moving bytes and then call
    ``ingest_prefetched`` with provider-path accounting; after-the-fact budget
    authorization is intentionally impossible.
    """
    results: list[CaptureResult] = []
    for value in records.values():
        target_id = str(
            value.get('match_id')
            or value.get('player_id')
            or value.get('target_id')
            or ''
        )
        endpoint = str(value.get('endpoint') or '')
        spec = specs.get((target_id, endpoint))
        if spec is None:
            continue
        existing = runtime.manifest_store.get(spec.key)
        if existing is not None and existing.is_terminal:
            results.append(CaptureResult(manifest=existing, cache_hit=True))
            continue
        body = value.get('body')
        if isinstance(body, str):
            body = body.encode('utf-8')
        if not isinstance(body, bytes):
            continue
        response = HttpPayload(
            status_code=int(value.get('status') or 0),
            body=body,
            headers=dict(value.get('headers') or {}),
            provider_bytes=0,
        )
        if spec.paid_proxy:
            raise ValueError(
                'paid prefetched record lacks preauthorization/provider meter'
            )
        results.append(
            runtime.engine.ingest_prefetched(
                spec, response, authorization=None
            )
        )
    return results


def replay_event_specs(
    runtime: CaptureRuntime,
    specs: Sequence[EndpointSpec],
) -> list[CaptureResult]:
    # Legacy A2 rows are replayable only at their exact saved keys. No new
    # unsupported record is inferred for another match or endpoint.
    replay_specs = []
    for spec in specs:
        existing = runtime.manifest_store.get(spec.key)
        if (existing is not None and existing.status == ManifestStatus.NOT_SUPPORTED
                and existing.http_status is None and not existing.raw_content_hash
                and not existing.raw_blob_key
                and (existing.error_message or '').startswith('scope probe:')
                and not _has_replayable_raw(runtime.raw_store, spec)):
            spec = replace(spec, supported=False,
                           unsupported_reason=existing.error_message)
        replay_specs.append(spec)
    return runtime.engine.capture_many(replay_specs, offline=True, force_replay=True)


def replay_player_specs(
    runtime: CaptureRuntime,
    specs: Sequence[EndpointSpec],
) -> list[CaptureResult]:
    return runtime.engine.capture_many(specs, offline=True, force_replay=True)


_NO_MISMATCH = object()


def materialize_player_datasets(
    scraper,
    results: Iterable[CaptureResult],
    *,
    league: str,
    season: str,
    rejected: Optional[list] = None,
):
    """Build player Bronze frames with canonical source/raw lineage.

    The helper is intentionally write-free. A CLI/DAG/backfill consumer may
    atomically MERGE both returned frames and only then call
    :func:`finalize_materialized_results`. This preserves raw-first replay when
    either Iceberg write fails.

    With ``rejected`` (#1352) a record whose rows name another player is
    appended there as ``(result, message)`` and skipped instead of failing the
    whole league.
    """
    import pandas as pd

    entity_types = {
        'player_profile': 'player_profile',
        'player_season_stats': 'player_season_stats',
    }
    rows_by_dataset = {name: [] for name in entity_types}
    for result in results:
        unknown = set(result.datasets) - set(entity_types)
        if unknown:
            raise ValueError(
                f'unexpected player capture datasets: {sorted(unknown)!r}'
            )
        key = result.manifest.key
        if rejected is not None:
            mismatch = next(
                (
                    row.get('player_id')
                    for dataset in result.datasets.values()
                    for row in dataset.rows
                    if row.get('player_id') is None
                    or str(row.get('player_id')) != key.target_id
                ),
                _NO_MISMATCH,
            )
            if mismatch is not _NO_MISMATCH:
                rejected.append((
                    result,
                    f'player row target mismatch: {mismatch!r} != '
                    f'{key.target_id!r}',
                ))
                continue
        for name, dataset in result.datasets.items():
            raw_hash = (
                result.raw.content_hash
                if result.raw is not None
                else result.manifest.raw_content_hash
            )
            raw_blob = (
                result.raw.blob_key
                if result.raw is not None
                else result.manifest.raw_blob_key
            )
            if not raw_hash or not raw_blob:
                raise ValueError(
                    f'normalized player dataset {name!r} lacks raw lineage'
                )
            for row in dataset.rows:
                player_id = row.get('player_id')
                if player_id is None or str(player_id) != key.target_id:
                    raise ValueError(
                        f'player row target mismatch: {player_id!r} != '
                        f'{key.target_id!r}'
                    )
                enriched = dict(row)
                enriched.update({
                    'source_tournament_id': key.source_tournament_id,
                    'source_season_id': key.source_season_id,
                    'raw_content_hash': raw_hash,
                    'raw_blob_key': raw_blob,
                })
                rows_by_dataset[name].append(enriched)

    empty_columns = {
        'player_profile': [
            'player_id', 'source_tournament_id', 'source_season_id',
            'raw_content_hash', 'raw_blob_key', 'league', 'season',
        ],
        'player_season_stats': [
            'player_id', 'unique_tournament_id', 'sofascore_season_id',
            'source_tournament_id', 'source_season_id',
            'raw_content_hash', 'raw_blob_key', 'league', 'season',
        ],
    }
    frames = {}
    for name, entity_type in entity_types.items():
        rows = rows_by_dataset[name]
        frame = (
            pd.DataFrame(rows)
            if rows
            else pd.DataFrame(columns=empty_columns[name])
        )
        if not frame.empty:
            frame['league'] = str(league)
            frame['season'] = str(season)
            frame = scraper._add_metadata(frame, entity_type)
        frames[name] = frame
    return frames


def materialized_terminal_manifest(record):
    """Return the terminal record a successful normalized commit may publish."""

    if not (
        record.status == ManifestStatus.RETRYABLE_FAILURE
        and record.error_type == 'DeferredMaterialization'
        and record.raw_content_hash
        and record.raw_blob_key
        and record.row_count > 0
    ):
        return record
    return replace(
        record,
        status=ManifestStatus.SUCCESS,
        error_type=None,
        error_message=None,
        parsed_at=record.parsed_at or utc_now_iso(),
        updated_at=utc_now_iso(),
    )


def finalize_materialized_results(
    runtime: CaptureRuntime,
    results: Iterable[CaptureResult],
) -> None:
    """Commit success only after every related Bronze MERGE has succeeded."""
    for result in results:
        record = materialized_terminal_manifest(result.manifest)
        if record is result.manifest:
            continue
        runtime.manifest_store.upsert(record)


def promote_repaired_results(
    runtime: CaptureRuntime,
    results: Iterable[CaptureResult],
    *,
    canonical_freshness_key: str = 'final',
) -> tuple[EndpointManifest, ...]:
    """Publish successful ``repair-*`` lineage at the canonical manifest key.

    Repair capture deliberately uses a unique freshness key so an existing
    terminal canonical row cannot suppress the new request.  Callers invoke
    this only after every related Bronze MERGE has succeeded.  The immutable
    blob is reused, while a canonical target pointer is written before the
    manifest's atomic natural-key MERGE so offline replay keeps working.
    Repeating the promotion writes the same lineage and is idempotent.
    """

    canonical = str(canonical_freshness_key).strip()
    if not canonical or canonical.startswith('repair-'):
        raise ValueError('canonical freshness key must be non-repair and non-empty')
    promoted: list[EndpointManifest] = []
    for result in results:
        repaired = runtime.manifest_store.get(result.manifest.key)
        if repaired is None or not repaired.is_terminal:
            raise ValueError(
                'repair promotion requires a committed terminal repair manifest: '
                + result.manifest.key.stable_id()
            )
        if (
            repaired.raw_content_hash != result.manifest.raw_content_hash
            or repaired.raw_blob_key != result.manifest.raw_blob_key
        ):
            raise ValueError('committed repair lineage differs from capture result')
        if not repaired.key.freshness_key.startswith('repair-'):
            continue
        canonical_key = replace(repaired.key, freshness_key=canonical)
        raw = result.raw
        if repaired.raw_content_hash or repaired.raw_blob_key:
            if raw is None:
                _body, raw = runtime.raw_store.load_bytes(
                    PayloadTarget(**repaired.key.__dict__)
                )
            else:
                _body = runtime.raw_store.load_record(raw)
            canonical_raw = runtime.raw_store.store_bytes(
                PayloadTarget(**canonical_key.__dict__),
                _body,
                request_url=raw.request_url,
                http_status=raw.http_status,
                response_headers=raw.response_headers,
                fetched_at=raw.fetched_at,
                fetcher_version=raw.fetcher_version,
            )
            if (
                canonical_raw.content_hash != repaired.raw_content_hash
                or canonical_raw.blob_key != repaired.raw_blob_key
            ):
                raise ValueError('repair raw lineage changed during promotion')
        promoted_record = replace(
            repaired,
            key=canonical_key,
            # Keep the repair observation timestamp. Re-promoting the same
            # successful result must not create a logically newer record.
            updated_at=repaired.updated_at,
        )
        runtime.manifest_store.upsert(promoted_record)
        promoted.append(promoted_record)
    return tuple(promoted)


__all__ = [
    'CaptureRuntime',
    'EVENT_PATHS',
    'PLAYER_PATHS',
    'PLAYER_TARGET_TYPES',
    'build_capture_runtime',
    'build_event_spec',
    'build_player_spec',
    'endpoint_resume_plan',
    'finalize_materialized_results',
    'ingest_prefetched_records',
    'materialized_terminal_manifest',
    'materialize_player_datasets',
    'promote_repaired_results',
    'replay_event_specs',
    'replay_player_specs',
]
