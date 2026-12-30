"""One bounded journal-led history chunk, using the normal service contracts."""
from __future__ import annotations

import logging
import os
from pathlib import Path
import sys
import time
from datetime import datetime, timezone

from . import history_state as state
from .parsers import CATALOG_AND_STAGE_FEED_PARSER_VERSIONS
from .repository import STAGE_XG_FEED_POLICY

logger = logging.getLogger(__name__)


def inventory(catalog, repository, *, today, refresh: bool = False, now=None):
    uses_pyiceberg = getattr(repository, "uses_pyiceberg", False) is True
    cov_kwargs = {"now": now} if (uses_pyiceberg and now is not None) else {}
    if refresh:
        try:
            coverage = repository.history_coverage(refresh=True, **cov_kwargs)
        except TypeError:
            coverage = repository.history_coverage()
    else:
        coverage = repository.history_coverage(**cov_kwargs)
    scopes = state.queue(catalog, today=today)
    for item in scopes:
        season = item["season"]
        row = coverage.get(
            (season.scope.competition_id, season.scope.season_id),
            dict(schedule_ready=False, closeable=0, closed=0, unknown_stages=0, closed_day=0),
        ).copy()
        checked = row.get("checked_stage_ids", ())
        missing = set(season.stage_ids) - set(row.get("stage_ids", ())) - set(checked)
        row["unknown_stages"] += len(missing) or int(not season.stage_ids)
        if missing:
            row["schedule_ready"] = False
        item["coverage"] = row
    return scopes


def _clean_sync_result(result) -> bool:
    attempted = getattr(result, "attempted", None)
    return (
        type(attempted) is int
        and attempted > 0
        and not getattr(result, "errors", None)
        and not getattr(result, "retryable", None)
        and not getattr(result, "terminal", None)
    )


def _scope_coverage_closed(cov) -> bool:
    return bool(
        cov.get("schedule_ready")
        and not cov.get("unknown_stages")
        and not cov.get("deferred_stages")
        and cov.get("closeable", 0) > 0
        and cov.get("closed", 0) >= cov["closeable"]
    )


def final_feeds(repository, season, *, moment) -> bool:
    snapshot = repository.latest_stage_feed_snapshot(
        season.scope.competition_id, season.scope.season_id,
    )
    if (not snapshot
            or snapshot.get("parser_version") not in CATALOG_AND_STAGE_FEED_PARSER_VERSIONS
            or snapshot.get("feed_policy") != STAGE_XG_FEED_POLICY or not season.stage_ids):
        return False
    checks = snapshot.get("feed_checks", {})
    for sid in season.stage_ids:
        check = checks.get(str(sid), {})
        try:
            checked = datetime.fromisoformat(check.get("checked_at", ""))
        except (TypeError, ValueError):
            return False
        if (check.get("final") is not True or checked.tzinfo is None or checked > moment
                or not all(f"{sid}:{suffix}" in snapshot.get("feed_states", {}) for suffix in
                           ("team:xg-teamstats:summary", "player:xg-stats:summary"))):
            return False
    return True


def run_chunk(*, catalog, repository, checkpoint, service_cls, enabled,
              current_running, consume, collect_traffic=None, now=None, owns=None,
              prefer=None, include_profiles: bool = True):
    """Scan deferred/closed scopes without source calls; run one due scope.

    Leases remember scheduling only. Neither an empty due query nor a green
    result can mark a scope complete. Every new chunk reselects from Bronze.
    ``owns(key)`` is re-read before every reservation, so a worker leaves at
    a scope boundary once its share changes (#1481). ``prefer(key)`` orders
    eligible scopes so a worker drains its own shard before stealing unleased
    work from other shards.
    """
    if not enabled():
        return {"reason": "disabled", "attempted": 0}
    if current_running():
        return {"reason": "current_running", "attempted": 0}
    clock = now if callable(now) else lambda: now or datetime.now(timezone.utc)
    moment = clock()
    uses_pyiceberg = getattr(repository, "uses_pyiceberg", False) is True
    now_kwargs = {"now": moment} if uses_pyiceberg else {}
    roster_binder = (
        getattr(repository, "bind_history_roster_cache", None)
        if uses_pyiceberg and isinstance(checkpoint, state.HistoryState)
        else None
    )
    if callable(roster_binder):
        roster_binder(checkpoint, now=lambda: clock().timestamp())
    try:
        return _run_chunk_with_repository(
            catalog=catalog,
            repository=repository,
            checkpoint=checkpoint,
            service_cls=service_cls,
            enabled=enabled,
            current_running=current_running,
            consume=consume,
            collect_traffic=collect_traffic,
            clock=clock,
            moment=moment,
            now_kwargs=now_kwargs,
            owns=owns,
            prefer=prefer,
            include_profiles=bool(include_profiles),
        )
    finally:
        if callable(roster_binder):
            roster_binder(None)


def _source_circuit_open_until(now_ts: float) -> float | None:
    path = os.environ.get("WHOSCORED_SOURCE_CIRCUIT_PATH", "").strip()
    if not path or not Path(path).exists():
        return None
    try:
        from .source_circuit import SharedSourceCircuit

        snap = SharedSourceCircuit(path, clock=lambda: now_ts).snapshot()
    except Exception:
        return None
    if snap.state == "open" and snap.not_before and snap.not_before > now_ts:
        return float(snap.not_before)
    return None


def _run_chunk_with_repository(
    *,
    catalog,
    repository,
    checkpoint,
    service_cls,
    enabled,
    current_running,
    consume,
    collect_traffic,
    clock,
    moment,
    now_kwargs,
    owns,
    prefer=None,
    include_profiles: bool = True,
):
    scopes = inventory(catalog, repository, today=moment.date(), **now_kwargs)
    gate = state.first_wave_ready(scopes)
    eligible = [s for s in scopes if s["wave"] == 1 or (gate and s["wave"] == 2)]
    # Missing schedules and wave-1 gate blockers first: a scope after ever-busy
    # current seasons is never reached, and one keeps the wave gate shut (#2140).
    # Within each priority tier, prefer the worker's own shard before stealing
    # unleased work from idle/busy sibling shards.
    eligible.sort(
        key=lambda s: (
            bool(
                s["coverage"]["schedule_ready"]
                and not (s["wave"] == 1 and s["coverage"]["unknown_stages"])
            ),
            0 if (prefer is None or prefer(s["key"])) else 1,
        )
    )
    while eligible:
        mine = [s for s in eligible if owns is None or owns(s["key"])]
        if not mine:
            break
        reservation = checkpoint.reserve(mine, now=clock().timestamp())
        if reservation is None:
            break
        item, token = reservation
        eligible = [s for s in eligible if s["key"] != item["key"]]
        season = item["season"]
        league, slug = season.scope.competition_id, season.scope.season_id
        started = time.monotonic()
        failed, did_work, attempted = True, False, 0
        refresh_deferred = schedule_due = match_completed = preview_batch_clean = False
        try:
            if current_running() or not enabled():
                failed = False
                return {"reason": "current_running_or_disabled", "attempted": 0}
            schedule_due = not item["coverage"]["schedule_ready"]
            matches, players, previews, feeds_due = [], [], [], False
            if not schedule_due:
                matches = repository.list_match_candidates(
                    league, slug, limit=1, lane="history", **now_kwargs,
                )
                if include_profiles:
                    players = repository.list_profile_candidates(
                        scopes=[season.scope], limit=state.CHUNK_SIZE, once=True, **now_kwargs,
                    )
                    # Keep the repository's priority before sorting for sync_profiles.
                    players = sorted(list(dict.fromkeys(
                        player_id for player_id in players
                        if type(player_id) is int and player_id > 0
                    ))[:state.CHUNK_SIZE])
                if item["wave"] == 1:
                    previews = repository.list_preview_candidates(
                        league, slug, limit=state.CHUNK_SIZE, historical=True, **now_kwargs,
                    )
                ended = (season.end is not None and season.end < moment.date()) or season.is_active is False
                feeds_due = ended and not final_feeds(repository, season, moment=moment)
                feeds_allowed = getattr(checkpoint, "feeds_due_allowed", None)
                if (
                    feeds_due
                    and callable(feeds_allowed)
                    and not feeds_allowed(item["key"], now=clock().timestamp())
                ):
                    feeds_due = False
            refresh_deferred = (not schedule_due and not (matches or players or previews or feeds_due)
                                and item["coverage"].get("deferred_stages", 0) > 0
                                and checkpoint.deferred_refresh_due(
                                    item["key"], token, now=clock().timestamp(),
                                ))
            schedule_due = schedule_due or refresh_deferred
            if not (schedule_due or matches or players or previews or feeds_due):
                failed = False
                continue
            if feeds_due and not (schedule_due or matches or players or previews):
                open_until = _source_circuit_open_until(clock().timestamp())
                if open_until is not None:
                    defer_feeds = getattr(checkpoint, "defer_feeds", None)
                    if callable(defer_feeds):
                        defer_feeds(
                            item["key"],
                            token,
                            now=clock().timestamp(),
                            until=open_until,
                        )
                    failed = False
                    continue
            with service_cls(season, catalog=catalog, repository=repository) as service:
                try:
                    service.probe_egress()
                    if refresh_deferred and not checkpoint.reserve_deferred_refresh(
                            item["key"], token, now=clock().timestamp()):
                        failed = False
                        continue
                    if schedule_due:
                        consume(service.sync_schedule())
                        did_work = True
                    else:
                        # Previews have an independent backlog, so a successful
                        # match cannot hide a preview failure on the next run.
                        # Each chunk touches at most 25 distinct match pages.
                        if matches:
                            probe = (item["coverage"]["closed"] == 0
                                     and item["coverage"]["unknown_stages"] > 0)
                            result = service.sync_matches(
                                limit=1 if probe else state.CHUNK_SIZE, lane="history",
                            )
                            consume(result)
                            attempted = result.attempted
                            did_work = True
                            metadata = getattr(result, "metadata", None) or {}
                            backlog = metadata.get("match_candidates")
                            match_completed = (
                                not probe
                                and _clean_sync_result(result)
                                and isinstance(backlog, dict)
                                and backlog.get("remaining") == 0
                            )
                        elif previews:
                            preview_result = service.sync_previews(
                                match_ids=[p["game_id"] for p in previews], historical=True,
                            )
                            consume(preview_result)
                            did_work = True
                            preview_batch_clean = _clean_sync_result(preview_result)
                        if players:
                            consume(service.sync_profiles(
                                player_ids=players, limit=state.CHUNK_SIZE,
                                candidate_scopes=[season],
                            ))
                            did_work = True
                        if feeds_due:
                            result = service.sync_stage_feeds()
                            consume(result)
                            meta = getattr(result, "metadata", None) or {}
                            checked_feeds = result.skipped == 0 and bool(
                                meta.get("stage_xg_checked")
                            )
                            if checked_feeds:
                                clear_feeds = getattr(
                                    checkpoint, "clear_feeds_redirect", None
                                )
                                if callable(clear_feeds):
                                    clear_feeds(item["key"], token)
                            elif meta.get("stage_xg_redirected") or meta.get(
                                "stage_xg_shrink_retained"
                            ):
                                defer_feeds = getattr(checkpoint, "defer_feeds", None)
                                if callable(defer_feeds):
                                    defer_feeds(
                                        item["key"],
                                        token,
                                        now=clock().timestamp(),
                                        redirected=True,
                                    )
                            elif meta.get("stage_xg_deferred") or result.skipped:
                                now_ts = clock().timestamp()
                                open_until = _source_circuit_open_until(now_ts)
                                if open_until is not None:
                                    defer_feeds = getattr(checkpoint, "defer_feeds", None)
                                    if callable(defer_feeds):
                                        defer_feeds(
                                            item["key"],
                                            token,
                                            now=now_ts,
                                            until=open_until,
                                        )
                            # A re-commit of retained/absent stages checks nothing new;
                            # counting it as work re-selects the scope every 30 s.
                            did_work = did_work or checked_feeds
                finally:
                    if collect_traffic is not None:
                        if sys.exc_info()[0] is not None:
                            try:
                                collect_traffic(service, season.scope)
                            except Exception:
                                logger.warning(
                                    "WhoScored history traffic collection failed during unwind for %s",
                                    item["key"],
                                    exc_info=True,
                                )
                        else:
                            collect_traffic(service, season.scope)
            if not did_work:
                failed = False
                continue
            refreshed = inventory(catalog, repository, today=moment.date(), **now_kwargs)
            legacy_deleted = {}
            cleaner = getattr(repository, "cleanup_legacy_scope_matches", None)
            if callable(cleaner) and (match_completed or preview_batch_clean):
                has_legacy_fn = getattr(repository, "has_physical_legacy_rows", None)
                has_legacy = (
                    has_legacy_fn(league, slug) is not False
                    if callable(has_legacy_fn)
                    else True
                )
                if has_legacy:
                    should_clean = False
                    if match_completed:
                        refreshed_cov = next(
                            (s["coverage"] for s in refreshed if s["key"] == item["key"]),
                            {},
                        )
                        if not _scope_coverage_closed(refreshed_cov):
                            refreshed = inventory(
                                catalog, repository, today=moment.date(), refresh=True, **now_kwargs,
                            )
                            refreshed_cov = next(
                                (s["coverage"] for s in refreshed if s["key"] == item["key"]),
                                {},
                            )
                        should_clean = _scope_coverage_closed(refreshed_cov)
                    elif preview_batch_clean:
                        should_clean = (
                            len(previews) < state.CHUNK_SIZE
                            or not repository.list_preview_candidates(
                                league, slug, limit=1, historical=True, **now_kwargs,
                            )
                        )
                    if should_clean:
                        cleaned = cleaner(league=league, season=slug)
                        if isinstance(cleaned, dict):
                            legacy_deleted = cleaned
            failed = False
            summary = {"scope": item["key"], "wave": item["wave"], "attempted": attempted,
                       "did_work": did_work, "duration_seconds": time.monotonic() - started,
                       "pace": state.pace(refreshed, parked=checkpoint.parked(now=clock().timestamp()))}
            if legacy_deleted:
                summary["legacy_deleted"] = legacy_deleted
            return summary
        finally:
            release_kwargs = dict(
                now=clock().timestamp(),
                failed=failed,
                idle=not did_work or schedule_due,
                duration=time.monotonic() - started,
            )
            if sys.exc_info()[0] is not None:
                try:
                    checkpoint.release(item["key"], token, **release_kwargs)
                except Exception:
                    logger.warning(
                        "WhoScored history lease release failed during unwind for %s",
                        item["key"],
                        exc_info=True,
                    )
            else:
                checkpoint.release(item["key"], token, **release_kwargs)
    return {"reason": "idle", "attempted": 0,
            "pace": state.pace(scopes, parked=checkpoint.parked(now=clock().timestamp()))}
