"""Bounded post-match maturity recheck policy for delayed SofaScore/Opta data (#2768).

SofaScore publishes rich Opta match payloads (``statistics`` incl. xG and
``Physical``, ``shotmap``, and player ratings/stats inside ``lineups``) hours
after full time for many leagues — often 12-48 h after kickoff.  Initial
refresh must still close matches within the 24 h SLA (Milestone 1, #1370).

This module implements a pure, zero-schema-change second-stage policy:
  - A finished match qualifies for ONE bounded post-maturity recheck once
    ``now >= start_timestamp + maturity_hours`` (default 48 h) when its
    canonical ``final`` manifest row for ``statistics`` or ``shotmap`` was
    stamped ``not_supported`` (HTTP 404) BEFORE maturity
    (``updated_at < start_timestamp + maturity_hours``).
  - Per-endpoint ``low_availability`` (``>= 20`` mature matches in the scope
    with ``>= 95%`` HTTP 404, matching ``scope_endpoint_availability``) skips
    genuinely unsupported leagues/endpoints without burning proxy budget.
  - Once rechecked at ``>= start_timestamp + maturity_hours`` (whether upgraded
    ``404 -> 200`` or confirmed ``404 -> not_supported``), promoting the repair
    record advances canonical ``final`` ``updated_at`` past maturity, so the
    match is never selected again (zero infinite retries).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Collection, Iterable, Mapping, Optional


LATE_RECHECK_ENDPOINTS: tuple[str, ...] = ("statistics", "shotmap")
DEFAULT_MATURITY_HOURS = 48
DEFAULT_LOOKBACK_DAYS = 14
DEFAULT_LOW_AVAILABILITY_MIN_MATCHES = 20
DEFAULT_LOW_AVAILABILITY_PCT = 95


@dataclass(frozen=True)
class LateRecheckScheduleRow:
    league: str
    season: str
    source_tournament_id: int
    source_season_id: int
    match_id: str
    start_timestamp: float


@dataclass(frozen=True)
class LateRecheckManifestRow:
    source_tournament_id: int
    source_season_id: int
    match_id: str
    endpoint: str
    status: str
    http_status: Optional[int]
    updated_at_ts: float


@dataclass(frozen=True)
class LateRecheckScopeCandidate:
    league: str
    season: str
    source_tournament_id: int
    source_season_id: int
    match_ids: tuple[str, ...]
    has_endpoint_success: bool
    newest_start_ts: float
    trigger_endpoints: Mapping[str, int]


def parse_iso_timestamp(value: Any) -> Optional[float]:
    """Parse an ISO-8601 string, datetime, or epoch number into UTC epoch seconds."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        fval = float(value)
        return fval if fval == fval and abs(fval) != float("inf") else None
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).timestamp()
    text = str(value).strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).timestamp()


def _match_sort_key(match_id: str) -> tuple[int, str]:
    return (int(match_id), match_id) if match_id.isdigit() else (0, match_id)


def select_late_postmatch_candidates(
    schedule_rows: Iterable[LateRecheckScheduleRow],
    manifest_rows: Iterable[LateRecheckManifestRow],
    *,
    now_ts: float,
    maturity_hours: int = DEFAULT_MATURITY_HOURS,
    lookback_days: Optional[int] = DEFAULT_LOOKBACK_DAYS,
    low_availability_min_matches: int = DEFAULT_LOW_AVAILABILITY_MIN_MATCHES,
    low_availability_pct: int = DEFAULT_LOW_AVAILABILITY_PCT,
    max_matches_per_scope: Optional[int] = None,
    excluded_matches: Collection[tuple[int, int, str]] = (),
) -> list[LateRecheckScopeCandidate]:
    """Select scopes and match IDs eligible for one bounded post-maturity recheck."""
    if maturity_hours <= 0:
        raise ValueError("maturity_hours must be positive")
    if lookback_days is not None and lookback_days <= 0:
        raise ValueError("lookback_days must be positive or None")
    if max_matches_per_scope is not None and max_matches_per_scope <= 0:
        raise ValueError("max_matches_per_scope must be positive or None")

    maturity_s = float(maturity_hours) * 3600.0
    lookback_cutoff = (
        float(now_ts) - float(lookback_days) * 86400.0
        if lookback_days is not None
        else None
    )

    # Deduplicate finished schedule rows by (tid, sid, match_id).
    sched_by_key: dict[tuple[int, int, str], LateRecheckScheduleRow] = {}
    for row in schedule_rows:
        key = (int(row.source_tournament_id), int(row.source_season_id), str(row.match_id))
        prev = sched_by_key.get(key)
        if prev is None or row.start_timestamp > prev.start_timestamp:
            sched_by_key[key] = row

    if not sched_by_key:
        return []

    # Deduplicate canonical final manifest rows keeping the latest updated_at_ts.
    allowed_endpoints = frozenset(LATE_RECHECK_ENDPOINTS)
    latest_manifest: dict[tuple[int, int, str, str], LateRecheckManifestRow] = {}
    for mrow in manifest_rows:
        if mrow.endpoint not in allowed_endpoints:
            continue
        mkey = (
            int(mrow.source_tournament_id),
            int(mrow.source_season_id),
            str(mrow.match_id),
            str(mrow.endpoint),
        )
        prev = latest_manifest.get(mkey)
        if prev is None or mrow.updated_at_ts >= prev.updated_at_ts:
            latest_manifest[mkey] = mrow

    # Measure per-(scope, endpoint) success and mature 404 ratios.
    # Matches scope_endpoint_availability: >= 20 mature matches & >= 95% 404 => skip.
    ep_ok_count: dict[tuple[int, int, str], int] = defaultdict(int)
    ep_mature_total: dict[tuple[int, int, str], int] = defaultdict(int)
    ep_mature_404: dict[tuple[int, int, str], int] = defaultdict(int)

    for (tid, sid, mid), srow in sched_by_key.items():
        mature_at = srow.start_timestamp + maturity_s
        for ep in LATE_RECHECK_ENDPOINTS:
            mrow = latest_manifest.get((tid, sid, mid, ep))
            if mrow is None:
                continue
            is_ok = mrow.status == "success"
            is_404 = mrow.status == "not_supported" and mrow.http_status == 404
            if is_ok:
                ep_ok_count[(tid, sid, ep)] += 1
            if mrow.updated_at_ts >= mature_at and (is_ok or is_404):
                ep_mature_total[(tid, sid, ep)] += 1
                if is_404:
                    ep_mature_404[(tid, sid, ep)] += 1

    low_availability: set[tuple[int, int, str]] = set()
    for ep_key, total in ep_mature_total.items():
        if (
            total >= low_availability_min_matches
            and ep_mature_404[ep_key] * 100 >= total * low_availability_pct
        ):
            low_availability.add(ep_key)

    # Select mature matches that were stamped 404 before start_timestamp + maturity_s.
    excluded_set = frozenset(
        (int(tid), int(sid), str(mid)) for tid, sid, mid in excluded_matches
    )
    scope_matches: dict[tuple[int, int], list[tuple[float, str, tuple[str, ...]]]] = defaultdict(list)
    scope_meta: dict[tuple[int, int], tuple[str, str]] = {}

    for (tid, sid, mid), srow in sched_by_key.items():
        if (tid, sid, mid) in excluded_set:
            continue
        start_ts = float(srow.start_timestamp)
        mature_at = start_ts + maturity_s
        if float(now_ts) < mature_at:
            continue
        if lookback_cutoff is not None and start_ts < lookback_cutoff:
            continue

        triggered: list[str] = []
        for ep in LATE_RECHECK_ENDPOINTS:
            if (tid, sid, ep) in low_availability:
                continue
            mrow = latest_manifest.get((tid, sid, mid, ep))
            if mrow is None:
                continue
            if (
                mrow.status == "not_supported"
                and mrow.http_status == 404
                and mrow.updated_at_ts < mature_at
            ):
                triggered.append(ep)

        if triggered:
            scope_key = (tid, sid)
            scope_meta[scope_key] = (srow.league, srow.season)
            scope_matches[scope_key].append((start_ts, mid, tuple(triggered)))

    candidates: list[LateRecheckScopeCandidate] = []
    for (tid, sid), entries in scope_matches.items():
        # Most recent matches first; deterministic match_id tie-break.
        entries.sort(key=lambda item: (-item[0], _match_sort_key(item[1])))
        if max_matches_per_scope is not None:
            entries = entries[:max_matches_per_scope]
        trigger_counts: dict[str, int] = defaultdict(int)
        for _start_ts, _mid, eps in entries:
            for ep in eps:
                trigger_counts[ep] += 1
        has_success = any(
            ep_ok_count[(tid, sid, ep)] > 0 for ep in LATE_RECHECK_ENDPOINTS
        )
        league, season = scope_meta[(tid, sid)]
        candidates.append(
            LateRecheckScopeCandidate(
                league=league,
                season=season,
                source_tournament_id=tid,
                source_season_id=sid,
                match_ids=tuple(mid for _st, mid, _eps in entries),
                has_endpoint_success=has_success,
                newest_start_ts=entries[0][0],
                trigger_endpoints=dict(sorted(trigger_counts.items())),
            )
        )

    # Proven Opta scopes first, then most recent matches first, deterministic tie-break.
    candidates.sort(
        key=lambda item: (
            not item.has_endpoint_success,
            -item.newest_start_ts,
            item.source_tournament_id,
            item.source_season_id,
        )
    )
    return candidates


__all__ = [
    "DEFAULT_LOOKBACK_DAYS",
    "DEFAULT_LOW_AVAILABILITY_MIN_MATCHES",
    "DEFAULT_LOW_AVAILABILITY_PCT",
    "DEFAULT_MATURITY_HOURS",
    "LATE_RECHECK_ENDPOINTS",
    "LateRecheckManifestRow",
    "LateRecheckScheduleRow",
    "LateRecheckScopeCandidate",
    "parse_iso_timestamp",
    "select_late_postmatch_candidates",
]
