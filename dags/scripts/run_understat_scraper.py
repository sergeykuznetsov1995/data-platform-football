#!/usr/bin/env python3
"""Run one production Understat league-season scope.

The Airflow DAG maps this process once per exact scope.  A successful
data-bearing attempt replaces all seven Bronze partitions with one shared
``_batch_id``.  A write-started manifest marker closes the legacy first-publish
crash window; the batch becomes visible only after the physical fence passes
and a terminal manifest row is appended.  Failures before that marker stay in
the task result/log and cannot supersede a previously published generation.
Expected source absence for a future season is represented by
``not_published``/``upstream_pending`` and is never confused with a published
empty partition.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
import uuid
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Optional

import pandas as pd


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


MIN_REPLACE_RATIO = 0.9
PARSER_VERSION = "understat-native-v1"
REPLACE_GUARD_MARKER = "UNDERSTAT_REPLACE_GUARD"
PHYSICAL_FENCE_MARKER = "UNDERSTAT_PHYSICAL_BATCH_FENCE"


class PhysicalBatchFenceError(RuntimeError):
    """Seven written partitions do not match the proposed manifest batch."""


class LegacyCutoverBlocked(ValueError):
    """An empty v2 probe would hide a data-bearing legacy Bronze scope."""


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ingest one exact Understat league-season scope",
        epilog="One-time journal initialization: run with --bootstrap-manifest alone.",
    )
    parser.add_argument(
        "--mode",
        choices=("current", "backfill", "closed_check"),
        required=True,
        help=(
            "Current rolling ingestion, manifest-resumable closed history, or "
            "the weekly closed-season league-hash check (#1431)"
        ),
    )
    parser.add_argument("--league", required=True, help="Canonical platform league")
    parser.add_argument(
        "--season-slug",
        required=True,
        help="Canonical four-digit season slug, for example 2526",
    )
    parser.add_argument(
        "--source-season-id",
        required=True,
        type=int,
        help="Understat season start year, for example 2025",
    )
    parser.add_argument(
        "--source-discovered",
        choices=("true", "false"),
        required=True,
        help=(
            "Whether getStatData advertised this exact scope. An empty "
            "advertised scope is a failure; only an undiscovered calendar "
            "probe may terminate as not_published."
        ),
    )
    parser.add_argument(
        "--output",
        required=True,
        help="JSON result destination; - emits stdout only for Airflow XCom",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Logical scheduler run identifier (defaults to Airflow context)",
    )
    parser.add_argument(
        "--reparse",
        action="store_true",
        help="Bypass persistent source payload cache; DQ guards stay enabled",
    )
    parser.add_argument(
        "--force-replace",
        action="store_true",
        help=(
            "Explicitly bypass only the 90%% partition-size guard. Contract, "
            "natural-key and physical batch checks remain mandatory."
        ),
    )
    return parser


def _close_owned_resource(resource: Any, *, clean_exit: bool) -> None:
    closer = getattr(resource, "close", None)
    if not callable(closer):
        return
    if clean_exit:
        closer()
        return
    try:
        closer()
    except Exception:
        logger.warning("Failed to close Understat resource during unwind", exc_info=True)


def _atomic_write_json(path: str | Path, payload: Mapping[str, Any]) -> None:
    target = Path(path)
    if target.exists() and target.is_dir():
        raise IsADirectoryError(f"Output path is a directory: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_raw = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=target.parent
    )
    temporary = Path(temporary_raw)
    fd_open = True
    replaced = False
    try:
        handle = os.fdopen(fd, "w", encoding="utf-8")
        fd_open = False
        with handle:
            json.dump(
                payload,
                handle,
                ensure_ascii=False,
                sort_keys=True,
                default=str,
                allow_nan=False,
            )
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        replaced = True
    finally:
        if fd_open:
            try:
                os.close(fd)
            except OSError:
                pass
        if not replaced:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


def _result_payload(
    attempt: Any,
    *,
    tables: Optional[Mapping[str, str]] = None,
    errors: Optional[list[str]] = None,
    http_counts: Optional[Mapping[str, Optional[int]]] = None,
) -> dict[str, Any]:
    serialized = attempt.to_dict()
    scope = serialized["scope"]
    counts = {
        key: (http_counts if http_counts is not None else serialized["quality"]).get(key)
        for key in ("request_count", "retry_count")
    }
    logger.info(
        "Understat HTTP totals: request_count=%s retry_count=%s",
        counts["request_count"], counts["retry_count"],
    )
    return {
        "status": serialized["status"],
        "league": scope["league"],
        "season": scope["season"],
        "source_league": scope["source_league"],
        "source_season_id": scope["source_season_id"],
        "batch_id": serialized["batch_id"],
        "entity_statuses": serialized["entity_statuses"],
        "row_counts": serialized["row_counts"],
        "natural_key_counts": serialized["natural_key_counts"],
        "payload_hashes": serialized["payload_hashes"],
        "tables": dict(tables or {}),
        "errors": list(errors or []),
        "scope_attempt": serialized,
        **counts,
    }


def _decorate_frames(
    frames: Mapping[str, Optional[pd.DataFrame]],
    *,
    batch_id: str,
) -> dict[str, Optional[pd.DataFrame]]:
    """Attach stable runner-owned metadata before DQ and writer metadata."""

    from scrapers.understat.contracts import TABLE_CONTRACT_BY_NAME

    decorated: dict[str, Optional[pd.DataFrame]] = {}
    for entity, value in frames.items():
        if value is None:
            decorated[entity] = None
            continue
        if not isinstance(value, pd.DataFrame):
            raise TypeError(f"{entity}: expected a pandas DataFrame, got {type(value)!r}")
        frame = value.copy()
        contract = TABLE_CONTRACT_BY_NAME.get(entity)
        frame["_entity_type"] = contract.result_key if contract else entity
        frame["_batch_id"] = batch_id
        decorated[entity] = frame
    return decorated


def _scraper_league_hashes(scraper: Any) -> dict[str, str]:
    """#1431: league fingerprints of the scope the scraper just parsed."""

    hashes = getattr(scraper, "last_league_hashes", None)
    return dict(hashes) if isinstance(hashes, dict) else {}


def _scraper_request_count(scraper: Any) -> Optional[int]:
    """#1431: source HTTP requests made by the scraper's client."""

    count = getattr(getattr(scraper, "client", None), "request_count", None)
    if isinstance(count, bool) or not isinstance(count, int):
        return None
    return count


def _scraper_retry_count(scraper: Any) -> Optional[int]:
    count = getattr(getattr(scraper, "client", None), "retry_count", None)
    return count if isinstance(count, int) and not isinstance(count, bool) else None


def _scraper_schema_warnings(
    scraper: Any, previous: Optional[list[dict[str, Any]]] = None,
) -> list[dict[str, Any]]:
    warnings = getattr(getattr(scraper, "source", None), "schema_warnings", None)
    result = list(previous or [])
    for warning in warnings if isinstance(warnings, list) else []:
        if warning not in result:
            result.append(warning)
    return result


def _add_counts(*counts: Optional[int]) -> Optional[int]:
    known = [count for count in counts if count is not None]
    return sum(known) if known else None


def _classify_exception(exc: BaseException) -> tuple[Any, int, str]:
    from scrapers.base.base_scraper import ReplaceGuardError
    from scrapers.base.trino_manager import TrinoError
    from scrapers.understat import (
        UnderstatPayloadError,
        UnderstatSchemaDrift,
    )
    from scrapers.understat.manifest import ManifestStatus

    if isinstance(exc, ReplaceGuardError):
        return (
            ManifestStatus.CONTRACT_FAILURE,
            3,
            f"{REPLACE_GUARD_MARKER}: {exc}",
        )
    if isinstance(exc, PhysicalBatchFenceError):
        return (
            ManifestStatus.CONTRACT_FAILURE,
            2,
            f"{PHYSICAL_FENCE_MARKER}: {exc}",
        )
    if isinstance(exc, (UnderstatSchemaDrift, UnderstatPayloadError)):
        return ManifestStatus.SCHEMA_DRIFT, 2, str(exc)
    from scrapers.understat.client import is_retryable_error

    cause = exc
    seen: set[int] = set()
    # The shared manager preserves the actual transport exception in __cause__.
    # Unwrap only this known storage wrapper, never a schema/DQ error.
    while isinstance(cause, TrinoError) and cause.__cause__ is not None:
        if id(cause) in seen:
            break
        seen.add(id(cause))
        cause = cause.__cause__
    if is_retryable_error(cause):
        return ManifestStatus.RETRYABLE_FAILURE, 1, str(exc)
    return ManifestStatus.CONTRACT_FAILURE, 2, str(exc)


def _append_failure_best_effort(repository: Any, attempt: Any) -> Optional[str]:
    if repository is None:
        return "manifest repository was not initialized"
    try:
        repository.append_attempt(attempt)
    except Exception as exc:  # the original failure remains the primary verdict
        logger.exception("Unable to append terminal Understat failure manifest")
        return f"manifest append failed: {exc}"
    return None


def _journal_failure_best_effort(repository: Any, attempt: Any) -> None:
    """Append a failed attempt to the failures journal (#1429).

    The journal is observability only: its outage must never change the
    runner verdict, exit code or JSON result, so errors are only logged.
    """
    if repository is None:
        return
    try:
        repository.append_failure(attempt)
    except Exception:
        logger.exception("Unable to journal the Understat failed attempt")


def _journal_early_failure(
    args: argparse.Namespace,
    exc: BaseException,
    *,
    repository: Any = None,
) -> None:
    """Journal a failure raised before ``run_scope`` built its attempt."""
    owns_repository = repository is None
    try:
        from scrapers.understat.catalog import LEAGUE_BY_CANONICAL
        from scrapers.understat.manifest import (
            CONTRACT_VERSION,
            ScopeKey,
            UnderstatManifestRepository,
        )
        from scrapers.understat.quality import build_failure_attempt

        definition = LEAGUE_BY_CANONICAL.get(args.league)
        scope = ScopeKey(
            league=args.league,
            season=args.season_slug,
            source_league=definition.source_league if definition else None,
            source_season_id=str(args.source_season_id),
        )
        if repository is None:
            repository = UnderstatManifestRepository.from_env()
        repository.validate_tables()
        latest = repository.latest_attempt(scope, contract_version=CONTRACT_VERSION)
        batch_id = str(uuid.uuid4())
        attempt = build_failure_attempt(
            scope=scope,
            status=_classify_exception(exc)[0],
            batch_id=batch_id,
            run_id=str(
                args.run_id
                or os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
                or f"manual__{batch_id}"
            ),
            mode=args.mode,
            parser_version=PARSER_VERSION,
            error_type=type(exc).__name__,
            error_message=str(exc),
            attempt_no=(latest.attempt_no + 1) if latest else 1,
        )
        _journal_failure_best_effort(repository, attempt)
    except Exception:
        logger.exception("Unable to build the Understat early failure journal row")
    finally:
        if owns_repository and repository is not None:
            _close_owned_resource(repository, clean_exit=False)


def run_scope(
    args: argparse.Namespace,
    *,
    scraper_factory: Any = None,
    repository: Any = None,
) -> tuple[dict[str, Any], int]:
    """Execute one exact scope; injectable dependencies keep tests hermetic."""

    from scrapers.understat.catalog import (
        LEAGUE_BY_CANONICAL,
        season_slug,
    )
    from scrapers.understat.manifest import UnderstatManifestRepository

    definition = LEAGUE_BY_CANONICAL.get(args.league)
    if definition is None:
        raise ValueError(f"Unsupported Understat league: {args.league!r}")
    expected_slug = season_slug(args.source_season_id)
    if args.season_slug != expected_slug:
        raise ValueError(
            "season/source mismatch: "
            f"{args.season_slug!r} != {expected_slug!r} for "
            f"{args.source_season_id}"
        )
    if args.mode == "backfill" and args.source_discovered != "true":
        raise ValueError(
            "backfill accepts only scopes advertised by getStatData"
        )

    owns_repository = repository is None
    if repository is None:
        repository = UnderstatManifestRepository.from_env()

    try:
        return _run_scope_body(
            args,
            definition=definition,
            scraper_factory=scraper_factory,
            repository=repository,
        )
    finally:
        if owns_repository:
            # Once _run_scope_body returns (or unwinds), publication/journaling
            # is already finalized; close() must never discard the verdict or
            # trigger duplicate _journal_early_failure in main().
            _close_owned_resource(repository, clean_exit=False)


def _run_scope_body(
    args: argparse.Namespace,
    *,
    definition: Any,
    scraper_factory: Any,
    repository: Any,
) -> tuple[dict[str, Any], int]:
    from scrapers.understat import UnderstatScraper
    from scrapers.understat.manifest import (
        CONTRACT_VERSION,
        UNDERSTAT_ENTITIES,
        ManifestStatus,
        ScopeAttempt,
        ScopeKey,
        new_attempt_id,
        utc_now_iso,
    )
    from scrapers.understat.coverage import coverage_exceptions_for_scope
    from scrapers.understat.quality import (
        build_failure_attempt,
        build_scope_attempt,
        match_quarantine_from_quality,
        validate_understat_scope,
    )

    batch_id = str(uuid.uuid4())
    run_id = str(
        args.run_id
        or os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
        or f"manual__{batch_id}"
    )
    scope = ScopeKey(
        league=args.league,
        season=args.season_slug,
        source_league=definition.source_league,
        source_season_id=str(args.source_season_id),
    )
    started_at = utc_now_iso()
    attempt_no = 1
    report = None
    proposed_attempt = None
    publication_started = False
    written_tables: dict[str, str] = {}
    # #1431: request accounting across the closed-check probe and full path.
    probe_request_count: Optional[int] = None
    probe_retry_count: Optional[int] = None
    probe_warnings: list[dict[str, Any]] = []
    active_scraper: Any = None

    if scraper_factory is None:
        scraper_factory = UnderstatScraper

    repository.validate_tables()

    try:
        latest = repository.latest_attempt(scope, contract_version=CONTRACT_VERSION)
        attempt_no = (latest.attempt_no + 1) if latest else 1
        if (
            args.mode == "backfill"
            and latest is not None
            and latest.status is ManifestStatus.COMPLETE
        ):
            # Planning and execution release/reacquire the shared pool. A
            # higher-priority current task may publish this exact closed scope
            # in between; never invalidate that commit with a redundant retry.
            # A transient verification outage must likewise leave the good
            # manifest untouched instead of appending a newer failure marker.
            try:
                already_complete = repository.verify_physical_batch(latest)
            except Exception as exc:
                logger.exception(
                    "Unable to verify already-complete Understat history scope"
                )
                verify_status, verify_exit, verify_message = _classify_exception(exc)
                failure = build_failure_attempt(
                    scope=scope,
                    status=verify_status,
                    batch_id=batch_id,
                    run_id=run_id,
                    mode=args.mode,
                    parser_version=PARSER_VERSION,
                    error_type=type(exc).__name__,
                    error_message=verify_message,
                    attempt_no=attempt_no,
                    started_at=started_at,
                )
                _journal_failure_best_effort(repository, failure)
                return _result_payload(
                    failure,
                    errors=[
                        "physical verification of the already-complete scope "
                        f"failed: {type(exc).__name__}: {exc}"
                    ],
                ), verify_exit
            if already_complete:
                logger.info(
                    "Understat history scope already complete; skipping: %s/%s",
                    scope.league,
                    scope.season,
                )
                return _result_payload(
                    latest, http_counts={"request_count": 0, "retry_count": 0}
                ), 0
        if args.mode == "closed_check":
            from scrapers.understat.closed_check import LEAGUE_HASH_ENTITIES

            baseline = repository.latest_complete(
                scope, contract_version=CONTRACT_VERSION
            )
            baseline_hashes = (
                dict((baseline.quality or {}).get("league_payload_hashes") or {})
                if baseline is not None
                else {}
            )
            if not baseline_hashes:
                logger.info(
                    "closed scope has no baseline: league=%s season=%s; "
                    "full re-ingest",
                    scope.league,
                    scope.season,
                )
            else:
                with scraper_factory(
                    leagues=[args.league],
                    seasons=[args.season_slug],
                ) as probe:
                    active_scraper = probe
                    snapshot = probe.league_snapshot(
                        args.league,
                        args.season_slug,
                        args.source_season_id,
                    )
                    probe_request_count = _scraper_request_count(probe)
                    probe_retry_count = _scraper_retry_count(probe)
                    probe_warnings = _scraper_schema_warnings(probe)
                    active_scraper = None
                changed = [
                    entity
                    for entity in LEAGUE_HASH_ENTITIES
                    if snapshot.get(entity) != baseline_hashes.get(entity)
                ]
                # The skip returns the last complete attempt only while it is
                # still the latest manifest row: any newer marker/failure must
                # be superseded by a fresh publication, not reported as fine.
                baseline_is_latest = (
                    latest is not None
                    and latest.status is ManifestStatus.COMPLETE
                    and latest.attempt_id == baseline.attempt_id
                )
                baseline_quarantine = match_quarantine_from_quality(
                    baseline.quality if baseline is not None else {}
                )
                waiting_game_ids = sorted(
                    game_id
                    for game_id, quarantine in baseline_quarantine.items()
                    if quarantine.state == "waiting_data"
                )
                waiting_quarantine = bool(waiting_game_ids)
                if (
                    not changed and baseline_is_latest
                    and not waiting_quarantine and not probe_warnings
                ):
                    try:
                        unchanged_verified = repository.verify_physical_batch(
                            baseline
                        )
                    except Exception as exc:
                        logger.exception(
                            "Unable to verify unchanged closed Understat scope"
                        )
                        verify_status, verify_exit, verify_message = _classify_exception(exc)
                        failure = build_failure_attempt(
                            scope=scope,
                            status=verify_status,
                            batch_id=batch_id,
                            run_id=run_id,
                            mode=args.mode,
                            parser_version=PARSER_VERSION,
                            error_type=type(exc).__name__,
                            error_message=verify_message,
                            attempt_no=attempt_no,
                            started_at=started_at,
                            league_payload_hashes=snapshot,
                            request_count=probe_request_count,
                            retry_count=probe_retry_count,
                        )
                        _journal_failure_best_effort(repository, failure)
                        return _result_payload(
                            failure,
                            errors=[
                                "physical verification of the unchanged closed "
                                f"scope failed: {type(exc).__name__}: {exc}"
                            ],
                        ), verify_exit
                    if unchanged_verified:
                        logger.info(
                            "closed scope unchanged: league=%s season=%s hashes=%s",
                            scope.league,
                            scope.season,
                            snapshot,
                        )
                        payload = _result_payload(
                            baseline, http_counts={
                                "request_count": probe_request_count,
                                "retry_count": probe_retry_count,
                            },
                        )
                        payload["closed_check"] = {
                            "unchanged": True,
                            "hashes": snapshot,
                            "request_count": probe_request_count,
                            "retry_count": probe_retry_count,
                        }
                        return payload, 0
                    logger.info(
                        "closed scope unchanged but its physical batch does not "
                        "verify: league=%s season=%s; full re-ingest",
                        scope.league,
                        scope.season,
                    )
                elif not changed and baseline_is_latest:
                    for game_id in waiting_game_ids:
                        logger.info(
                            "closed scope unchanged with waiting quarantine: "
                            "league=%s season=%s game_id=%s; full re-ingest",
                            scope.league,
                            scope.season,
                            game_id,
                        )
                else:
                    logger.info(
                        "closed scope changed (%s): league=%s season=%s; "
                        "full re-ingest",
                        ", ".join(changed) or "latest attempt is not complete",
                        scope.league,
                        scope.season,
                    )
        previous = repository.latest_data_attempt(
            scope,
            contract_version=CONTRACT_VERSION,
        )
        previous_counts = previous.row_counts if previous else {}

        service_mode = "history" if args.mode == "backfill" else "current"
        # History is intentionally source-refreshed on every non-complete run.
        # Pre-write failures are audit-only and do not supersede the publication
        # manifest, so manifest state cannot safely be used as a retry marker.
        # Refreshing each selected history scope also prevents a cached partial
        # HTTP-200 payload from trapping the self-draining DAG forever.
        # #1431: a changed closed scope is re-ingested on the current path.
        retry_refresh = args.mode in {"backfill", "closed_check"}
        current_path = args.mode in {"current", "closed_check"}
        with scraper_factory(
            leagues=[args.league],
            seasons=[args.season_slug],
        ) as scraper:
            active_scraper = scraper
            raw_frames = scraper.scrape_scope(
                args.league,
                args.season_slug,
                args.source_season_id,
                mode=service_mode,
                force_refresh=bool(args.reparse or retry_refresh),
            )
            frames = _decorate_frames(raw_frames, batch_id=batch_id)
            if (
                current_path
                and frames["understat_schedule"].empty
                and previous is None
            ):
                # This check deliberately runs before either empty-response
                # branch below and until a data-bearing v2 attempt exists.
                # Appending even a failure marker here would make every
                # manifest-fenced reader treat the legacy scope as cut over
                # and hide its rows.  LegacyCutoverBlocked is therefore
                # returned to the caller without appending a v2 attempt.
                try:
                    legacy_schedule_rows = repository.physical_scope_row_count(
                        UNDERSTAT_ENTITIES[0], scope
                    )
                except Exception as exc:
                    raise LegacyCutoverBlocked(
                        "unable to establish that the exact legacy physical "
                        "scope is empty; refusing the v2 cutover"
                    ) from exc
                if legacy_schedule_rows:
                    raise LegacyCutoverBlocked(
                        "empty current probe conflicts with the exact legacy "
                        f"physical scope ({legacy_schedule_rows} schedule row(s)); "
                        "refusing to create a v2 manifest attempt"
                    )
            if (
                current_path
                and args.source_discovered == "true"
                and frames["understat_schedule"].empty
            ):
                raise ValueError(
                    "source-discovered current scope returned an empty schedule; "
                    "treating it as a transient/contract failure, not not_published"
                )
            report = validate_understat_scope(
                frames,
                scope=scope,
                # A current season can continue across July; the catalog
                # routes closed scopes through closed_check.
                active=args.mode == "current",
                previous_row_counts=previous_counts,
                previous_quality=previous.quality if previous is not None else {},
                observed_at=datetime.fromisoformat(started_at),
                batch_id=batch_id,
                coverage_exceptions=coverage_exceptions_for_scope(scope),
                schema_warnings=_scraper_schema_warnings(scraper, probe_warnings),
                retry_count=_add_counts(probe_retry_count, _scraper_retry_count(scraper)),
                league_payload_hashes=_scraper_league_hashes(scraper),
                request_count=_add_counts(
                    probe_request_count, _scraper_request_count(scraper)
                ),
            )
            note_quality = getattr(scraper, "note_quality", None)
            if callable(note_quality) and not report.passed:
                note_quality(args.league, args.source_season_id, report)
            proposed_attempt = build_scope_attempt(
                report,
                batch_id=batch_id,
                run_id=run_id,
                mode=args.mode,
                parser_version=PARSER_VERSION,
                attempt_no=attempt_no,
                started_at=started_at,
            )

            if not report.passed:
                # No physical partition was touched. Persisting this DQ
                # failure in the publication manifest would hide either
                # pre-v2 legacy rows or the last COMPLETE batch, so it goes
                # to the separate failures journal (#1429); the task
                # result/log stays unchanged.
                message = proposed_attempt.error_message or report.status.value
                _journal_failure_best_effort(
                    repository,
                    replace(
                        proposed_attempt,
                        status=ManifestStatus.DQ_FAILURE,
                        completed_at=utc_now_iso(),
                        quality={
                            **proposed_attempt.quality,
                            "site_result_known": True,
                        },
                    ),
                )
                return _result_payload(proposed_attempt, errors=[message]), 2

            if report.status is ManifestStatus.COMPLETE:
                entities_to_write = UNDERSTAT_ENTITIES
            elif report.status is ManifestStatus.UPSTREAM_PENDING:
                entities_to_write = (UNDERSTAT_ENTITIES[0],)
            else:
                entities_to_write = ()

            if entities_to_write:
                # A previous successful publication cannot certify this write.
                # Clear readiness before even the IN_PROGRESS marker can persist.
                if callable(note_quality):
                    note_quality(args.league, args.source_season_id, report,
                                 publication_ready=False)
                # Fence the exact scope before the first non-transactional
                # table replacement. If the worker is killed mid-loop, this
                # marker remains the latest attempt and every native consumer
                # fails closed instead of treating a partial first migration
                # as legacy pre-manifest data.
                write_started = ScopeAttempt(
                    scope=scope,
                    status=ManifestStatus.IN_PROGRESS,
                    batch_id=batch_id,
                    run_id=run_id,
                    attempt_id=new_attempt_id(),
                    attempt_no=attempt_no,
                    mode=args.mode,
                    parser_version=PARSER_VERSION,
                    contract_version=CONTRACT_VERSION,
                    entity_statuses={
                        entity: ManifestStatus.IN_PROGRESS
                        for entity in UNDERSTAT_ENTITIES
                    },
                    row_counts={entity: 0 for entity in UNDERSTAT_ENTITIES},
                    natural_key_counts={
                        entity: 0 for entity in UNDERSTAT_ENTITIES
                    },
                    payload_hashes={entity: "" for entity in UNDERSTAT_ENTITIES},
                    quality={
                        "phase": "bronze_write_started",
                        "planned_row_counts": dict(report.row_counts),
                    },
                    started_at=started_at,
                    # Keep the marker ordered before the terminal row, whose
                    # completion time is captured after extraction/DQ.
                    completed_at=started_at,
                )
                repository.append_attempt(write_started)
                publication_started = True

            for entity in entities_to_write:
                frame = frames[entity]
                if frame is None or frame.empty:
                    raise ValueError(
                        f"{entity}: terminal {report.status.value} cannot write empty data"
                    )
                written_tables[entity] = scraper.save_to_iceberg(
                    df=frame,
                    table_name=entity,
                    partition_cols=["league", "season"],
                    replace_partitions=["league", "season"],
                    min_replace_ratio=(
                        None if args.force_replace else MIN_REPLACE_RATIO
                    ),
                    batch_id=batch_id,
                )

        if report.status is ManifestStatus.COMPLETE and not repository.verify_physical_batch(
            proposed_attempt
        ):
            raise PhysicalBatchFenceError(
                "one or more Bronze partitions have the wrong row count or batch_id"
            )

        # The report is built before the non-transactional writes, but the
        # terminal manifest timestamp must describe the actual publication
        # completion (including the physical fence), not DQ completion.
        proposed_attempt = replace(proposed_attempt, completed_at=utc_now_iso())
        repository.append_attempt(proposed_attempt)
        confirm_cache = getattr(active_scraper, "confirm_cache", None)
        if report.status is ManifestStatus.COMPLETE and callable(confirm_cache):
            confirm_cache()
        if callable(note_quality):
            note_quality(args.league, args.source_season_id, report)
        if args.mode == "backfill" and report.status is not ManifestStatus.COMPLETE:
            message = (
                "closed history scope did not publish completely: "
                f"{report.status.value}"
            )
            return _result_payload(
                proposed_attempt,
                tables=written_tables,
                errors=[message],
            ), 2
        return _result_payload(proposed_attempt, tables=written_tables), 0

    except Exception as exc:
        status, exit_code, message = _classify_exception(exc)
        logger.exception(
            "Understat scope failed: league=%s season=%s status=%s",
            scope.league,
            scope.season,
            status.value,
        )
        failure_kwargs: dict[str, Any] = {}
        if report is not None:
            failure_kwargs.update(
                row_counts=report.row_counts,
                natural_key_counts=report.natural_key_counts,
                payload_hashes=report.payload_hashes,
                site_result_game_ids=report.site_result_game_ids,
            )
        failure_kwargs.update(
            schema_warnings=_scraper_schema_warnings(active_scraper, probe_warnings),
            retry_count=_add_counts(probe_retry_count, _scraper_retry_count(active_scraper)),
            league_payload_hashes=_scraper_league_hashes(active_scraper),
            request_count=_add_counts(
                probe_request_count, _scraper_request_count(active_scraper)
            ),
        )
        failure = build_failure_attempt(
            scope=scope,
            status=status,
            batch_id=batch_id,
            run_id=run_id,
            mode=args.mode,
            parser_version=PARSER_VERSION,
            error_type=type(exc).__name__,
            error_message=message,
            attempt_no=attempt_no,
            started_at=started_at,
            **failure_kwargs,
        )
        # Only a failure after the write-started fence may supersede an older
        # COMPLETE generation: at that point one or more physical partitions
        # may have changed. Pre-write extraction/DQ/HTTP failures remain in
        # the task result/log and leave both legacy fallback and the last
        # COMPLETE publication visible.
        append_error = None
        if publication_started:
            append_error = _append_failure_best_effort(repository, failure)
        # Every failure, before or after the fence, is journaled (#1429).
        _journal_failure_best_effort(repository, failure)
        errors = [message]
        if append_error:
            errors.append(append_error)
        return _result_payload(
            failure,
            tables=written_tables,
            errors=errors,
        ), exit_code


def main(argv: Optional[list[str]] = None) -> int:
    arguments = sys.argv[1:] if argv is None else argv
    if arguments == ["--bootstrap-manifest"]:
        from scrapers.understat.manifest import UnderstatManifestRepository

        repo = UnderstatManifestRepository.from_env()
        clean_exit = False
        try:
            repo.bootstrap()
            clean_exit = True
        finally:
            _close_owned_resource(repo, clean_exit=clean_exit)
        return 0
    if arguments == ["--enrich-matches"]:
        try:
            from scrapers.understat import UnderstatClient
            from scrapers.understat.enrichment import run_enrichment
            from scrapers.understat.manifest import UnderstatManifestRepository

            with UnderstatClient(cache_dir=os.getenv(
                "UNDERSTAT_CACHE_DIR", str(Path.home() / "soccerdata/data/UnderstatNative")
            )) as client:
                repo = UnderstatManifestRepository.from_env()
                try:
                    result = run_enrichment(client, repo)
                finally:
                    _close_owned_resource(repo, clean_exit=False)
        except Exception as exc:
            logger.warning("Optional Understat HTML step failed", exc_info=True)
            result = {"status": "deferred", "error": str(exc)}
        sys.stderr.flush()
        print(json.dumps(result, ensure_ascii=False, allow_nan=False), flush=True)
        return 0
    args = _argument_parser().parse_args(arguments)
    try:
        result, exit_code = run_scope(args)
    except Exception as exc:
        # Argument/scope validation can fail before a ScopeAttempt exists.
        status, exit_code, message = _classify_exception(exc)
        result = {
            "status": status.value,
            "league": str(getattr(args, "league", "")),
            "season": str(getattr(args, "season_slug", "")),
            "source_season_id": str(getattr(args, "source_season_id", "")),
            "errors": [message],
        }
        logger.exception("Understat runner could not initialize the requested scope")
        _journal_early_failure(args, exc)
    if args.output != "-":
        try:
            _atomic_write_json(args.output, result)
        except Exception as exc:
            logger.exception("Unable to write Understat output file %s", args.output)
            errors = list(result.get("errors") or [])
            errors.append(f"output write failed: {type(exc).__name__}: {exc}")
            result = {**result, "errors": errors}
            if exit_code == 0:
                exit_code = 2
    sys.stderr.flush()
    print(
        json.dumps(
            result, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
        ),
        flush=True,
    )
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
