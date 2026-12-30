"""Publish heatmaps after the parent match commit, without undoing that commit."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, replace
from datetime import datetime, timezone
from hashlib import sha256
from typing import Any

from scrapers.fotmob.heatmaps import (
    AssetMetadata,
    FetchOrigin,
    HEATMAP_IDENTITY_RESOLVER_VERSION,
    HeatmapObservation,
    HeatmapOutcome,
    aggregate_heatmap_report,
    build_heatmap_reference,
    classify_heatmap_fetch,
    extract_heatmap_reference,
    observation_from_parse,
    parse_heatmap,
    resolve_heatmap_players,
)
from scrapers.fotmob.match_refresh import match_time
from scrapers.fotmob.planner import BudgetExceeded, RunMode
from scrapers.fotmob.raw_store import RawStoreError
from scrapers.fotmob.repository import (
    PARSER_VERSION,
    SUCCESS_STATES,
    ManifestStatus,
    TableRows,
    deterministic_target_batch_id,
    utc_now,
)
from scrapers.fotmob.transport import FetchResult


def _fetch_heatmap(
    service: Any, reference: Any, *, late: bool, single_attempt: bool, cutoff_at: Any
) -> FetchResult:
    """Reserve retry capacity and account for transport work exactly once."""
    service._raise_if_cancelled()
    if service.ledger.direct_bytes >= service.ledger.budget.max_direct_bytes:
        raise BudgetExceeded("heatmap byte budget exhausted")
    max_attempts = (
        1 if single_attempt else max(1, int(getattr(service.transport, "max_attempts", 1)))
    )
    if service.ledger.remaining_requests < max_attempts:
        raise BudgetExceeded("remaining request budget cannot cover heatmap retries")
    late_requests = service._late_match_requests + service._late_heatmap_requests
    if late and 9 * (late_requests + max_attempts) > (
        service.ledger.requests - late_requests
    ):
        raise BudgetExceeded("late heatmap quota deferred target")
    before = service.transport.snapshot_stats()

    def before_attempt() -> None:
        service._raise_if_cancelled()
        if cutoff_at is not None and utc_now() >= cutoff_at:
            raise RuntimeError("FotMob match refresh cutoff reached")

    try:
        kwargs = {"max_attempts": 1} if single_attempt else {}
        if cutoff_at is not None:
            kwargs["before_attempt"] = before_attempt
        fetch = service.transport.fetch_json(reference.target.canonical_url, **kwargs)
    except Exception:
        after = service.transport.snapshot_stats()
        attempts = max(0, after.attempts - before.attempts)
        service._late_heatmap_requests += attempts if late else 0
        service.ledger.account_fetch(
            attempts=attempts,
            direct_bytes=max(0, after.direct_bytes - before.direct_bytes),
            proxy_bytes=max(0, after.proxy_bytes - before.proxy_bytes),
        )
        raise
    service._late_heatmap_requests += fetch.attempts if late else 0
    try:
        service._account(fetch)
    except BudgetExceeded as exc:
        # The raw response already exists: publish it before stopping further work.
        service._heatmap_budget_error = str(exc)
    return fetch


def _defer(operation: Any, deferred: list[str], match_id: int, reason: str) -> None:
    diagnostic = f"match {match_id}: heatmap {reason[:300]}"
    deferred.append(diagnostic)
    operation.metadata.setdefault("heatmap_diagnostics", []).append(diagnostic)


def _fetch_observation(
    service: Any,
    match_id: int,
    reference: Any,
    fetch: FetchResult,
    outcome: HeatmapOutcome,
) -> HeatmapObservation:
    """Attach body provenance only when there are bytes whose hash can be checked."""
    provenance = {}
    if isinstance(fetch.body, bytes) and fetch.content_hash:
        verified = sha256(fetch.body).hexdigest() == fetch.content_hash
        provenance = {
            "content_hash": fetch.content_hash,
            "hash_verified": verified,
        }
        if verified:
            provenance["fetch_origin"] = (
                FetchOrigin.REPLAY
                if service.mode == RunMode.REPLAY or fetch.stale or fetch.attempts == 0
                else FetchOrigin.NETWORK
            )
    return HeatmapObservation(
        service.run_id,
        match_id,
        outcome,
        True,
        target_key=reference.target.target_key,
        attempted=True,
        **provenance,
    )


def _commit_outcome(
    service: Any,
    match: Any,
    match_id: int,
    fetch: FetchResult,
    operation: Any,
    paths: list[str],
    outcome: HeatmapOutcome,
    detail: str,
    *,
    decoded: Any = None,
) -> None:
    """Publish a row-free manifest and expose failures without changing parent counts."""
    detail = detail[:300]
    message = f"match {match_id}: heatmap {outcome.value}: {detail}"
    if outcome == HeatmapOutcome.RESOURCE_UNAVAILABLE:
        status = ManifestStatus.NOT_AVAILABLE
    elif outcome in (HeatmapOutcome.UNEXPECTED_FORMAT, HeatmapOutcome.PARSE_FAILED):
        status = ManifestStatus.SCHEMA_DRIFT
        operation.errors.append(message)
    else:
        status = ManifestStatus.RETRYABLE_FAILURE
        operation.retryable.append(message)
    capabilities = {"heatmap_outcome": outcome.value, "error_detail": detail}
    if decoded is not None:
        capabilities["decoded"] = decoded
    paths.extend(
        service._commit_for_fetch(
            fetch,
            target_type="heatmap",
            status=status,
            competition_id=match["competition_id"],
            source_season_key=match["source_season_key"],
            entity_id=str(match_id),
            capabilities=capabilities,
            error_code=outcome.value,
            error=detail,
        )
    )


def parse_manifest_capabilities(row: Mapping[str, Any] | None) -> dict[str, Any]:
    """Decode ``capabilities_json`` from a manifest view without raising."""
    if not isinstance(row, Mapping):
        return {}
    raw = row.get("capabilities_json")
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        if isinstance(parsed, Mapping):
            return dict(parsed)
    return {}


def classify_terminal_heatmap_manifest(
    row: Mapping[str, Any] | None,
    *,
    parent_content_hash: str | None = None,
) -> str | None:
    """Return a skip-worthy terminal heatmap outcome, or ``None`` if retryable/incomplete."""
    if not isinstance(row, Mapping):
        return None
    status = str(row.get("status") or "").strip().lower()
    error_code = str(row.get("error_code") or "").strip().lower()
    caps = parse_manifest_capabilities(row)
    if (
        status == ManifestStatus.NOT_AVAILABLE.value
        and error_code == HeatmapOutcome.RESOURCE_UNAVAILABLE.value
    ):
        return HeatmapOutcome.RESOURCE_UNAVAILABLE.value
    if (
        parent_content_hash is not None
        and parent_content_hash.strip()
        and status == ManifestStatus.NOT_AVAILABLE.value
        and error_code == HeatmapOutcome.URL_MISSING.value
        and str(caps.get("parent_content_hash") or "").strip()
        == parent_content_hash.strip()
    ):
        return HeatmapOutcome.URL_MISSING.value
    if status in SUCCESS_STATES:
        content_hash = str(row.get("content_hash") or "").strip()
        raw_uri = str(row.get("raw_uri") or "").strip()
        target_key = str(row.get("target_key") or "").strip()
        if not (content_hash and raw_uri and target_key):
            return None
        outcome = str(caps.get("heatmap_outcome") or "").strip().lower()
        if outcome in (HeatmapOutcome.SUCCESS.value, HeatmapOutcome.NOT_APPLICABLE.value):
            return outcome
        return HeatmapOutcome.SUCCESS.value
    return None


def _has_matching_identity(
    service: Any,
    match_id: int,
    heatmap_batch_id: str,
    parent_content_hash: str | None,
) -> bool:
    if not heatmap_batch_id or not parent_content_hash:
        return False
    identity = service.repository.latest_entity_success("heatmap_identity", match_id)
    if identity is None:
        return False
    caps = parse_manifest_capabilities(identity)
    return (
        caps.get("heatmap_batch_id") == heatmap_batch_id
        and caps.get("parent_content_hash") == parent_content_hash
        and caps.get("resolver_version") == HEATMAP_IDENTITY_RESOLVER_VERSION
    )


def _commit_heatmap_identity(
    service: Any,
    match: Mapping[str, Any],
    match_id: int,
    parent_fetch: FetchResult,
    heatmap_fetch: FetchResult,
    reference: Any,
    parsed: Any,
    metadata: AssetMetadata,
    timestamp: Any,
    operation: Any,
    paths: list[str],
    deferred: list[str],
) -> bool:
    """Resolve and commit ``fotmob_heatmap_player_identities`` for a parsed heatmap."""
    if not parent_fetch.content_hash or not parent_fetch.raw_uri:
        _defer(operation, deferred, match_id, "identity parent.raw_provenance.missing")
        return False
    try:
        heatmap_batch_id = deterministic_target_batch_id(
            reference.target.target_key, heatmap_fetch.content_hash, PARSER_VERSION
        )
        identity_rows = resolve_heatmap_players(
            parent_fetch.data,
            match_id,
            parsed.player_keys,
            metadata,
            heatmap_batch_id=heatmap_batch_id,
            parent_content_hash=parent_fetch.content_hash,
            parent_raw_uri=parent_fetch.raw_uri,
        )
        identity_dicts = []
        for identity in identity_rows:
            row = asdict(identity)
            row["match_status"] = identity.match_status.value
            row["identity_status"] = identity.identity_status.value
            row["_observed_at"] = timestamp
            identity_dicts.append(row)
        identity_observation = sha256(
            json.dumps(
                [
                    HEATMAP_IDENTITY_RESOLVER_VERSION,
                    parent_fetch.content_hash,
                    heatmap_batch_id,
                ],
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
        identity_target_key = sha256(
            f"heatmap-identity:{reference.target.target_key}".encode("utf-8")
        ).hexdigest()
        identity_fetch = replace(heatmap_fetch, target_key=identity_target_key)
        paths.extend(
            service._commit_for_fetch(
                identity_fetch,
                target_type="heatmap_identity",
                competition_id=match["competition_id"],
                source_season_key=match["source_season_key"],
                entity_id=str(match_id),
                datasets=(
                    TableRows(
                        "fotmob_heatmap_player_identities",
                        identity_dicts,
                        "heatmap_player_identities",
                    ),
                ),
                expected_counts={
                    "heatmap_player_identities": len(identity_dicts),
                },
                observation_id=identity_observation,
                capabilities={
                    "heatmap_target_key": reference.target.target_key,
                    "heatmap_batch_id": heatmap_batch_id,
                    "parent_content_hash": parent_fetch.content_hash,
                    "resolver_version": HEATMAP_IDENTITY_RESOLVER_VERSION,
                },
            )
        )
        return True
    except Exception as exc:
        operation.record_exception(
            f"match {match_id}: heatmap identity processing failed: "
            f"{type(exc).__name__}: {exc}",
            exc,
        )
        return False


def sync_match_heatmap(
    service: Any,
    match: Any,
    parent_fetch: FetchResult,
    operation: Any,
    *,
    late: bool,
    single_attempt: bool,
    cutoff_at: Any,
    observations: list,
    deferred: list[str],
    replay_heatmap: bool = False,
    record_url_missing: bool = False,
) -> list[str]:
    """Commit the child asset independently of an already successful parent match."""
    paths: list[str] = []
    match_id = None
    reference = None
    has_url = False
    try:
        match_id = int(match["match_id"])
        result = extract_heatmap_reference(parent_fetch.data, match_id)
        if result.outcome == HeatmapOutcome.URL_MISSING:
            observations.append(
                HeatmapObservation(service.run_id, match_id, HeatmapOutcome.URL_MISSING, False)
            )
            had_prior_heatmap = (
                service.repository.latest_entity_success("heatmap", match_id) is not None
            )
            if had_prior_heatmap or record_url_missing:
                # Keep the existing invalidation contract on parent target_key
                # when a prior heatmap succeeded; for first-time collector
                # tombstones, use a dedicated target_key so latest_success on
                # the parent matchDetails target_key is never shadowed.
                if had_prior_heatmap:
                    commit_fetch = parent_fetch
                else:
                    url_missing_key = sha256(
                        f"heatmap-url-missing:{parent_fetch.target_key}".encode("utf-8")
                    ).hexdigest()
                    commit_fetch = replace(parent_fetch, target_key=url_missing_key)
                capabilities: dict[str, Any] = {
                    "heatmap_outcome": HeatmapOutcome.URL_MISSING.value,
                    "parent_target_key": parent_fetch.target_key,
                }
                if parent_fetch.content_hash:
                    capabilities["parent_content_hash"] = parent_fetch.content_hash
                paths.extend(
                    service._commit_for_fetch(
                        commit_fetch,
                        target_type="heatmap",
                        status=ManifestStatus.NOT_AVAILABLE,
                        competition_id=match["competition_id"],
                        source_season_key=match["source_season_key"],
                        entity_id=str(match_id),
                        error_code=HeatmapOutcome.URL_MISSING.value,
                        capabilities=capabilities,
                    )
                )
            return paths

        if result.outcome == HeatmapOutcome.UNEXPECTED_FORMAT:
            payload = parent_fetch.data
            content = payload.get("content") if isinstance(payload, dict) else None
            url = content.get("heatmapUrl") if isinstance(content, dict) else None
            has_url = isinstance(url, str) and bool(url)
            observations.append(
                HeatmapObservation(
                    service.run_id, match_id, HeatmapOutcome.UNEXPECTED_FORMAT, has_url
                )
            )
            _commit_outcome(
                service, match, match_id, parent_fetch, operation, paths,
                HeatmapOutcome.UNEXPECTED_FORMAT, "invalid parent heatmap reference",
            )
            return paths

        reference = result.reference
        has_url = True
        try:
            if replay_heatmap or service.mode == RunMode.REPLAY:
                fetch = service._fetch(reference.target.canonical_url, replay=True)
            else:
                fetch = _fetch_heatmap(
                    service, reference, late=late, single_attempt=single_attempt,
                    cutoff_at=cutoff_at,
                )
        except Exception as exc:
            observations.append(
                HeatmapObservation(
                    service.run_id, match_id, HeatmapOutcome.UNKNOWN, True,
                    target_key=reference.target.target_key, attempted=False,
                )
            )
            _defer(operation, deferred, match_id, f"{type(exc).__name__}: {exc}")
            return paths

        budget_error = getattr(service, "_heatmap_budget_error", None)
        if budget_error:
            service._heatmap_budget_error = None
            _defer(operation, deferred, match_id, budget_error)

        classification = classify_heatmap_fetch(fetch)
        if not classification.parse_body:
            outcome = classification.outcome
            if outcome not in (
                HeatmapOutcome.RESOURCE_UNAVAILABLE,
                HeatmapOutcome.UNEXPECTED_FORMAT,
                HeatmapOutcome.UNKNOWN,
            ):
                outcome = HeatmapOutcome.UNKNOWN
            observations.append(_fetch_observation(service, match_id, reference, fetch, outcome))
            _commit_outcome(
                service, match, match_id, fetch, operation, paths, outcome,
                str(fetch.error or f"heatmap fetch classified as {outcome.value}"),
            )
            return paths

        observed_at = fetch.source_observed_at or fetch.validated_at or fetch.fetched_at
        if (
            not isinstance(fetch.body, bytes)
            or not fetch.content_hash
            or not fetch.raw_uri
            or not observed_at
        ):
            observations.append(
                _fetch_observation(service, match_id, reference, fetch, HeatmapOutcome.UNKNOWN)
            )
            _commit_outcome(
                service, match, match_id, fetch, operation, paths, HeatmapOutcome.UNKNOWN,
                "missing heatmap body or raw provenance",
            )
            return paths

        metadata = AssetMetadata(
            reference=reference,
            observed_at=observed_at,
            content_hash=fetch.content_hash,
            raw_uri=fetch.raw_uri,
            competition_id=match["competition_id"],
            source_season_key=match["source_season_key"],
            http_last_modified=fetch.last_modified,
        )
        parsed = parse_heatmap(fetch.body, metadata)
        origin = (
            FetchOrigin.REPLAY
            if replay_heatmap or service.mode == RunMode.REPLAY or fetch.attempts == 0
            else FetchOrigin.NETWORK
        )
        observations.append(observation_from_parse(service.run_id, metadata, parsed, origin))
        if parsed.outcome in (HeatmapOutcome.SUCCESS, HeatmapOutcome.NOT_APPLICABLE):
            asset_row = asdict(parsed.asset)
            point_rows = [asdict(point) for point in parsed.points]
            asset_row["outcome"] = parsed.outcome.value
            timestamp = match_time(observed_at)
            asset_row["_observed_at"] = timestamp
            for row in point_rows:
                row["_observed_at"] = timestamp
            paths.extend(
                service._commit_for_fetch(
                    fetch,
                    target_type="heatmap",
                    competition_id=match["competition_id"],
                    source_season_key=match["source_season_key"],
                    entity_id=str(match_id),
                    datasets=(
                        TableRows("fotmob_heatmap_assets", [asset_row], "heatmap_assets"),
                        TableRows("fotmob_heatmap_points", point_rows, "heatmap_points"),
                    ),
                    expected_counts={"heatmap_assets": 1, "heatmap_points": len(point_rows)},
                    capabilities={
                        "heatmap_outcome": parsed.outcome.value,
                        "view_box": asset_row.get("view_box"),
                        "source_last_modified": asset_row.get(
                            "source_last_modified", fetch.last_modified
                        ),
                        "player_count": asset_row.get("player_count"),
                        "circle_count": asset_row.get("circle_count"),
                        "heatmap_url": reference.heatmap_url,
                    },
                )
            )
            _commit_heatmap_identity(
                service,
                match,
                match_id,
                parent_fetch,
                fetch,
                reference,
                parsed,
                metadata,
                timestamp,
                operation,
                paths,
                deferred,
            )
        else:
            _commit_outcome(
                service, match, match_id, fetch, operation, paths, parsed.outcome,
                f"heatmap parser returned {parsed.outcome.value}", decoded=parsed.decoded,
            )
    except Exception as exc:
        operation.record_exception(
            f"match {match_id}: heatmap processing failed: {type(exc).__name__}: {exc}",
            exc,
        )
        for index, observation in enumerate(observations):
            if (
                match_id is not None
                and getattr(observation, "match_id", None) == match_id
                and observation.outcome in (HeatmapOutcome.SUCCESS, HeatmapOutcome.NOT_APPLICABLE)
            ):
                observations[index] = replace(
                    observation, outcome=HeatmapOutcome.UNKNOWN, decoded=False, typed_rows=0,
                )
        if match_id is not None and not any(
            getattr(observation, "match_id", None) == match_id for observation in observations
        ):
            observations.append(
                HeatmapObservation(
                    service.run_id, match_id, HeatmapOutcome.UNKNOWN, has_url,
                    target_key=reference.target.target_key if reference is not None else None,
                )
            )
    return paths


def _load_parent_offline(service: Any, match_id: int) -> FetchResult | None:
    """Load the saved parent ``matchDetails`` payload strictly offline (0 HTTP)."""
    try:
        fetch = service._fetch("matchDetails", {"matchId": str(match_id)}, replay=True)
    except RawStoreError:
        return None
    if (
        not fetch.ok
        or not isinstance(fetch.data, Mapping)
        or not fetch.content_hash
        or not fetch.raw_uri
    ):
        return None
    return fetch


def _repair_heatmap_identity_offline(
    service: Any,
    match: Mapping[str, Any],
    match_id: int,
    terminal_row: Mapping[str, Any],
    parent_fetch: FetchResult,
    operation: Any,
    paths: list[str],
    deferred: list[str],
) -> bool:
    """Populate ``fotmob_heatmap_player_identities`` offline from saved raw blobs."""
    caps = parse_manifest_capabilities(terminal_row)
    ref_result = extract_heatmap_reference(parent_fetch.data, match_id)
    reference = ref_result.reference
    if reference is None:
        source_url = caps.get("heatmap_url") or caps.get("canonical_url")
        if not isinstance(source_url, str) or not source_url.strip():
            _defer(operation, deferred, match_id, "identity repair missing heatmap reference")
            return False
        try:
            reference = build_heatmap_reference(match_id, source_url)
        except ValueError as exc:
            _defer(operation, deferred, match_id, f"identity repair invalid reference: {exc}")
            return False

    target_key = str(terminal_row.get("target_key") or "").strip()
    if target_key != reference.target.target_key:
        source_url = caps.get("heatmap_url") or caps.get("canonical_url")
        if isinstance(source_url, str) and source_url.strip():
            try:
                reference = build_heatmap_reference(match_id, source_url)
            except ValueError:
                pass
    if target_key != reference.target.target_key:
        _defer(operation, deferred, match_id, "identity repair target_key mismatch")
        return False

    try:
        heatmap_fetch = service.transport.replay_target_key(
            target_key, observation=terminal_row
        )
    except RawStoreError as exc:
        _defer(operation, deferred, match_id, f"identity repair raw missing: {exc}")
        return False

    observed_at = (
        heatmap_fetch.source_observed_at
        or heatmap_fetch.validated_at
        or heatmap_fetch.fetched_at
    )
    if (
        not isinstance(heatmap_fetch.body, bytes)
        or not heatmap_fetch.content_hash
        or not heatmap_fetch.raw_uri
        or not observed_at
    ):
        _defer(operation, deferred, match_id, "identity repair heatmap provenance missing")
        return False

    metadata = AssetMetadata(
        reference=reference,
        observed_at=observed_at,
        content_hash=heatmap_fetch.content_hash,
        raw_uri=heatmap_fetch.raw_uri,
        competition_id=match["competition_id"],
        source_season_key=match["source_season_key"],
        http_last_modified=heatmap_fetch.last_modified,
    )
    parsed = parse_heatmap(heatmap_fetch.body, metadata)
    if parsed.outcome not in (HeatmapOutcome.SUCCESS, HeatmapOutcome.NOT_APPLICABLE):
        _defer(
            operation,
            deferred,
            match_id,
            f"identity repair parse returned {parsed.outcome.value}",
        )
        return False

    timestamp = match_time(observed_at)
    return _commit_heatmap_identity(
        service,
        match,
        match_id,
        parent_fetch,
        heatmap_fetch,
        reference,
        parsed,
        metadata,
        timestamp,
        operation,
        paths,
        deferred,
    )


def backfill_match_heatmaps(
    service: Any,
    matches: Sequence[Mapping[str, Any]],
    *,
    operation: Any = None,
    limit: int | None = None,
    identity_only: bool = False,
    replay_only: bool = False,
    skip_terminal: bool = True,
    record_url_missing: bool = False,
    capture_terminal_outcomes: bool = False,
) -> Any:
    """Backfill historical heatmaps or repair missing player identities bounded by budget.

    Parent ``matchDetails`` payloads are always loaded strictly offline from raw storage
    (0 HTTP requests). Proven terminal outcomes (``success``, ``not_applicable``,
    ``resource_unavailable``, and matching-parent ``url_missing``) are skipped when
    ``skip_terminal=True`` unless an existing asset still needs offline
    ``fotmob_heatmap_player_identities`` repair.
    """
    if operation is None:
        from scrapers.fotmob.service import OperationResult

        operation = OperationResult(
            "heatmaps",
            attempted=len(matches) if limit is None else min(len(matches), max(0, int(limit))),
        )

    deduped: list[Mapping[str, Any]] = []
    seen_match_ids: set[int] = set()
    for match in matches:
        match_id = int(match["match_id"])
        if match_id in seen_match_ids:
            continue
        seen_match_ids.add(match_id)
        deduped.append(match)
    selected = deduped if limit is None else deduped[: max(0, int(limit))]
    operation.attempted = len(selected)
    observations: list[HeatmapObservation] = []
    deferred: list[str] = []
    summary = {
        "skipped_terminal_success": 0,
        "skipped_terminal_unavailable": 0,
        "identity_repaired": 0,
        "identity_only_skipped": 0,
        "parent_raw_missing": 0,
        "recorded_url_missing": 0,
    }
    max_attempts = max(1, int(getattr(service.transport, "max_attempts", 1)))
    raw_deadline = getattr(service, "deadline_at", None)
    if isinstance(raw_deadline, datetime) and raw_deadline.tzinfo is not None:
        deadline: datetime | None = raw_deadline.astimezone(timezone.utc).replace(
            tzinfo=None
        )
    else:
        deadline = raw_deadline if isinstance(raw_deadline, datetime) else None

    terminal_outcomes: dict[int, str] = {}
    deferred_deadline: list[int] = []
    deferred_budget: list[int] = []
    typed_asset_writes = 0

    def defer_remaining_by_deadline(start_idx: int) -> None:
        for rest in selected[start_idx:]:
            mid = int(rest["match_id"])
            if mid not in terminal_outcomes:
                deferred_deadline.append(mid)
                terminal_outcomes[mid] = "deferred"
        operation.metadata["deferred_reason"] = "deadline"
        operation.metadata["deferred_by_deadline"] = len(deferred_deadline)

    def defer_remaining_by_budget(start_idx: int) -> None:
        for rest in selected[start_idx:]:
            mid = int(rest["match_id"])
            if mid not in terminal_outcomes:
                deferred_budget.append(mid)
                terminal_outcomes[mid] = "deferred"
        operation.metadata["deferred_reason"] = "budget_exhausted"
        operation.metadata["deferred_by_budget"] = len(deferred_budget)

    for idx, match in enumerate(selected):
        if deadline is not None and utc_now() >= deadline:
            defer_remaining_by_deadline(idx)
            break

        try:
            service._raise_if_cancelled()
        except Exception as exc:
            if deadline is not None and str(exc) == "FotMob ingestion deadline reached":
                defer_remaining_by_deadline(idx)
            else:
                operation.metadata["deferred_reason"] = str(exc)
            break

        if not identity_only and not replay_only and service.mode != RunMode.REPLAY:
            if getattr(service.transport, "stop_reason", None) == "ban":
                operation.metadata["deferred_reason"] = "ban"
                break

        match_id = int(match["match_id"])
        terminal_row = (
            service.repository.latest_entity_terminal("heatmap", match_id)
            if skip_terminal or identity_only
            else None
        )
        parent_manifest = (
            service.repository.latest_entity_success("match", match_id)
            if terminal_row is not None
            else None
        )
        parent_hash_hint = (
            str(parent_manifest.get("content_hash") or "").strip()
            if parent_manifest is not None
            else None
        )
        terminal_kind = classify_terminal_heatmap_manifest(
            terminal_row, parent_content_hash=parent_hash_hint
        )

        if skip_terminal and terminal_kind in (
            HeatmapOutcome.RESOURCE_UNAVAILABLE.value,
            HeatmapOutcome.URL_MISSING.value,
        ):
            summary["skipped_terminal_unavailable"] += 1
            operation.skipped += 1
            operation.not_available += 1
            terminal_outcomes[match_id] = "not_available"
            continue

        if terminal_kind in (HeatmapOutcome.SUCCESS.value, HeatmapOutcome.NOT_APPLICABLE.value):
            assert terminal_row is not None
            heatmap_batch_id = str(terminal_row.get("batch_id") or "").strip()
            if not heatmap_batch_id:
                heatmap_batch_id = deterministic_target_batch_id(
                    str(terminal_row["target_key"]),
                    str(terminal_row["content_hash"]),
                    PARSER_VERSION,
                )
            if parent_hash_hint and _has_matching_identity(
                service, match_id, heatmap_batch_id, parent_hash_hint
            ):
                summary["skipped_terminal_success"] += 1
                operation.skipped += 1
                terminal_outcomes[match_id] = "success"
                continue

            parent_fetch = _load_parent_offline(service, match_id)
            if parent_fetch is None:
                summary["parent_raw_missing"] += 1
                _defer(operation, deferred, match_id, "parent raw missing for identity check")
                observations.append(
                    HeatmapObservation(service.run_id, match_id, HeatmapOutcome.UNKNOWN, False)
                )
                terminal_outcomes[match_id] = "missing_parent_raw"
                continue

            if _has_matching_identity(
                service, match_id, heatmap_batch_id, parent_fetch.content_hash
            ):
                summary["skipped_terminal_success"] += 1
                operation.skipped += 1
                terminal_outcomes[match_id] = "success"
                continue

            paths: list[str] = []
            repaired = _repair_heatmap_identity_offline(
                service,
                match,
                match_id,
                terminal_row,
                parent_fetch,
                operation,
                paths,
                deferred,
            )
            operation.tables.extend(paths)
            if repaired:
                summary["identity_repaired"] += 1
                operation.succeeded += 1
                terminal_outcomes[match_id] = "success"
            else:
                terminal_outcomes[match_id] = "identity_repair_failed"
            continue

        if identity_only:
            summary["identity_only_skipped"] += 1
            operation.skipped += 1
            terminal_outcomes[match_id] = "skipped"
            continue

        if not replay_only and service.mode != RunMode.REPLAY:
            if (
                service.ledger.direct_bytes >= service.ledger.budget.max_direct_bytes
                or service.ledger.remaining_requests < max_attempts
            ):
                defer_remaining_by_budget(idx)
                break

        parent_fetch = _load_parent_offline(service, match_id)
        if parent_fetch is None:
            summary["parent_raw_missing"] += 1
            _defer(operation, deferred, match_id, "parent raw missing for heatmap backfill")
            observations.append(
                HeatmapObservation(service.run_id, match_id, HeatmapOutcome.UNKNOWN, False)
            )
            terminal_outcomes[match_id] = "missing_parent_raw"
            continue

        before_obs = len(observations)
        before_deferred = len(deferred)
        paths = sync_match_heatmap(
            service,
            match,
            parent_fetch,
            operation,
            late=False,
            single_attempt=False,
            cutoff_at=deadline,
            observations=observations,
            deferred=deferred,
            replay_heatmap=replay_only,
            record_url_missing=record_url_missing,
        )
        operation.tables.extend(paths)
        new_deferred = deferred[before_deferred:]
        latest_obs = observations[-1] if len(observations) > before_obs else None
        cutoff_hit = any(
            "FotMob match refresh cutoff reached" in msg for msg in new_deferred
        ) or (
            deadline is not None
            and utc_now() >= deadline
            and latest_obs is not None
            and latest_obs.outcome == HeatmapOutcome.UNKNOWN
            and not latest_obs.attempted
        )
        if cutoff_hit:
            if latest_obs is not None and not latest_obs.attempted:
                observations.pop()
            defer_remaining_by_deadline(idx)
            break

        budget_hit = (
            not replay_only
            and service.mode != RunMode.REPLAY
            and any(
                "BudgetExceeded" in msg or "budget" in msg.lower()
                for msg in new_deferred
            )
        )
        if (
            budget_hit
            and latest_obs is not None
            and latest_obs.outcome == HeatmapOutcome.UNKNOWN
            and not latest_obs.attempted
        ):
            observations.pop()
            defer_remaining_by_budget(idx)
            break

        if latest_obs is not None:
            if latest_obs.outcome in (HeatmapOutcome.SUCCESS, HeatmapOutcome.NOT_APPLICABLE):
                operation.succeeded += 1
                typed_asset_writes += 1
                terminal_outcomes[match_id] = "success"
            elif latest_obs.outcome == HeatmapOutcome.RESOURCE_UNAVAILABLE:
                operation.not_available += 1
                terminal_outcomes[match_id] = "not_available"
            elif latest_obs.outcome == HeatmapOutcome.URL_MISSING:
                if record_url_missing:
                    operation.not_available += 1
                    summary["recorded_url_missing"] += 1
                    terminal_outcomes[match_id] = "not_available"
                else:
                    operation.skipped += 1
                    terminal_outcomes[match_id] = "url_missing"
            else:
                terminal_outcomes[match_id] = latest_obs.outcome.value
        else:
            terminal_outcomes[match_id] = "unknown"

        if not replay_only and service.mode != RunMode.REPLAY:
            if budget_hit:
                defer_remaining_by_budget(idx + 1)
                break
            if getattr(service.transport, "stop_reason", None) == "ban":
                operation.metadata["deferred_reason"] = "ban"
                break

    report = aggregate_heatmap_report(observations)
    operation.metadata["heatmap_report"] = report
    operation.metadata["backfill_summary"] = summary
    operation.metadata["typed_asset_writes"] = typed_asset_writes
    operation.counts["heatmap_typed_rows"] = int(report.get("typed_rows", 0))
    if deferred:
        operation.metadata["heatmap_deferred"] = list(dict.fromkeys(deferred))
    if capture_terminal_outcomes:
        operation.metadata["terminal_outcomes"] = [
            {
                "match_id": int(m["match_id"]),
                "status": terminal_outcomes.get(int(m["match_id"]), "error"),
            }
            for m in selected
        ]
    return operation
