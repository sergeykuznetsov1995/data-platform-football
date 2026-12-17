"""Pure, offline FotMob historical heatmap coverage reconciliation (#2368).

Builds a versioned coverage report from an independent denominator of included
finished matches (never derived from already-written heatmap rows), split by
competition/season, year-month, and explicit outcomes. Unexplained ``unknown``
matches are never counted as collected, and no hardcoded availability cutoff
date (such as March 2026) is assumed.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any


COVERAGE_SCHEMA_VERSION = "fotmob-heatmap-coverage-v1"
PROVEN_UNAVAILABLE_HTTP_STATUSES = frozenset({204, 404})


class CoverageOutcome(str, Enum):
    SUCCESS = "success"
    NOT_APPLICABLE = "not_applicable"
    SOURCE_UNAVAILABLE = "source_unavailable"
    URL_MISSING = "url_missing"
    PARENT_UNAVAILABLE = "parent_unavailable"
    PENDING_BACKFILL = "pending_backfill"
    UNKNOWN = "unknown"


ALL_OUTCOMES: tuple[str, ...] = tuple(outcome.value for outcome in CoverageOutcome)


@dataclass(frozen=True)
class MatchCoverageInput:
    """One included finished match from the independent Bronze denominator."""

    competition_id: int
    competition_name: str
    source_season_key: str
    match_id: int
    utc_time: str | None
    has_parent_payload: bool
    parent_manifest_status: str | None = None
    has_heatmap_url: bool = False
    asset_outcome: str | None = None
    asset_player_count: int | None = None
    asset_circle_count: int | None = None
    asset_content_hash: str | None = None
    asset_raw_uri: str | None = None
    points_count: int = 0
    heatmap_manifest_status: str | None = None
    heatmap_manifest_error_code: str | None = None
    heatmap_manifest_http_status: int | None = None
    heatmap_manifest_content_hash: str | None = None
    heatmap_manifest_raw_uri: str | None = None
    identity_rows_count: int = 0


@dataclass(frozen=True)
class MatchCoverageDecision:
    """Deterministic classification for one denominator match."""

    outcome: CoverageOutcome
    identity_complete: bool
    reason: str


def _non_empty(value: str | None) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_identity_complete(item: MatchCoverageInput) -> bool:
    if item.asset_player_count is not None:
        if item.asset_player_count == 0:
            return item.identity_rows_count == 0
        return item.identity_rows_count >= item.asset_player_count
    return item.identity_rows_count > 0


def classify_match_coverage(item: MatchCoverageInput) -> MatchCoverageDecision:
    """Classify one denominator match strictly from verified Bronze evidence."""
    asset_outcome = (
        item.asset_outcome.strip().lower()
        if isinstance(item.asset_outcome, str) and item.asset_outcome.strip()
        else None
    )
    valid_asset_prov = _non_empty(item.asset_content_hash) and _non_empty(item.asset_raw_uri)

    if asset_outcome == "success":
        if (
            valid_asset_prov
            and item.asset_circle_count is not None
            and item.asset_circle_count > 0
            and item.points_count == item.asset_circle_count
        ):
            return MatchCoverageDecision(
                outcome=CoverageOutcome.SUCCESS,
                identity_complete=_is_identity_complete(item),
                reason="verified_asset_and_points",
            )
        return MatchCoverageDecision(
            outcome=CoverageOutcome.UNKNOWN,
            identity_complete=False,
            reason="asset_points_or_provenance_mismatch",
        )

    if asset_outcome == "not_applicable":
        if (
            valid_asset_prov
            and (item.asset_circle_count or 0) == 0
            and item.points_count == 0
        ):
            return MatchCoverageDecision(
                outcome=CoverageOutcome.NOT_APPLICABLE,
                identity_complete=_is_identity_complete(item),
                reason="verified_empty_heatmap",
            )
        return MatchCoverageDecision(
            outcome=CoverageOutcome.UNKNOWN,
            identity_complete=False,
            reason="not_applicable_invariant_mismatch",
        )

    if asset_outcome is not None:
        return MatchCoverageDecision(
            outcome=CoverageOutcome.UNKNOWN,
            identity_complete=False,
            reason=f"unexpected_asset_outcome:{asset_outcome}",
        )

    hm_status = (item.heatmap_manifest_status or "").strip().lower()
    hm_error = (item.heatmap_manifest_error_code or "").strip().lower()
    if hm_status == "not_available" and hm_error == "resource_unavailable":
        has_proof = (
            item.heatmap_manifest_http_status in PROVEN_UNAVAILABLE_HTTP_STATUSES
            or (
                _non_empty(item.heatmap_manifest_content_hash)
                and _non_empty(item.heatmap_manifest_raw_uri)
            )
        )
        if has_proof:
            return MatchCoverageDecision(
                outcome=CoverageOutcome.SOURCE_UNAVAILABLE,
                identity_complete=False,
                reason="proven_source_unavailable",
            )
        return MatchCoverageDecision(
            outcome=CoverageOutcome.UNKNOWN,
            identity_complete=False,
            reason="unproven_resource_unavailable",
        )

    parent_status = (item.parent_manifest_status or "").strip().lower()
    if not item.has_parent_payload:
        if parent_status == "not_available":
            return MatchCoverageDecision(
                outcome=CoverageOutcome.PARENT_UNAVAILABLE,
                identity_complete=False,
                reason="parent_not_available",
            )
        return MatchCoverageDecision(
            outcome=CoverageOutcome.UNKNOWN,
            identity_complete=False,
            reason="parent_payload_missing",
        )

    if not item.has_heatmap_url:
        return MatchCoverageDecision(
            outcome=CoverageOutcome.URL_MISSING,
            identity_complete=False,
            reason="parent_url_missing",
        )

    if hm_status == "schema_drift" and hm_error == "parse_failed":
        return MatchCoverageDecision(
            outcome=CoverageOutcome.UNKNOWN,
            identity_complete=False,
            reason="heatmap_parse_failed",
        )

    return MatchCoverageDecision(
        outcome=CoverageOutcome.PENDING_BACKFILL,
        identity_complete=False,
        reason="heatmap_url_present_uncollected",
    )


def _empty_bucket() -> dict[str, Any]:
    return {
        "denominator_matches": 0,
        "applicable_with_url": 0,
        "collected_matches": 0,
        "identity_complete_matches": 0,
        "identity_missing_matches": 0,
        "outcomes": {name: 0 for name in ALL_OUTCOMES},
    }


def _year_month(utc_time: str | None) -> str:
    if isinstance(utc_time, str) and len(utc_time) >= 7:
        return utc_time[:7]
    return "unknown"


def _add_to_bucket(
    bucket: dict[str, Any],
    item: MatchCoverageInput,
    decision: MatchCoverageDecision,
) -> None:
    bucket["denominator_matches"] += 1
    if item.has_heatmap_url or item.asset_outcome is not None:
        bucket["applicable_with_url"] += 1
    bucket["outcomes"][decision.outcome.value] += 1
    if decision.outcome in (CoverageOutcome.SUCCESS, CoverageOutcome.NOT_APPLICABLE):
        bucket["collected_matches"] += 1
        if decision.identity_complete:
            bucket["identity_complete_matches"] += 1
        else:
            bucket["identity_missing_matches"] += 1


def _finalize_bucket(bucket: dict[str, Any]) -> dict[str, Any]:
    with_url = bucket["applicable_with_url"]
    collected = bucket["collected_matches"]
    pct = round(100.0 * collected / with_url, 2) if with_url > 0 else 0.0
    return {
        **bucket,
        "coverage_pct_of_with_url": pct,
        "unexplained_unknown": bucket["outcomes"][CoverageOutcome.UNKNOWN.value],
    }


def build_coverage_report(
    items: Iterable[MatchCoverageInput],
    *,
    generated_at: str,
    git_sha: str,
    trino_user: str,
    query_ids: Sequence[str] = (),
) -> dict[str, Any]:
    """Build the versioned reconciliation report from independent denominator rows."""
    seen_ids: set[int] = set()
    summary = _empty_bucket()
    by_ym: dict[str, dict[str, Any]] = defaultdict(_empty_bucket)
    by_comp_season: dict[tuple[int, str], dict[str, Any]] = {}
    comp_names: dict[int, str] = {}

    for item in items:
        match_id = int(item.match_id)
        if match_id <= 0:
            raise ValueError(f"match_id must be positive, got {item.match_id!r}")
        if match_id in seen_ids:
            raise ValueError(f"duplicate match_id in denominator: {match_id}")
        seen_ids.add(match_id)

        decision = classify_match_coverage(item)
        _add_to_bucket(summary, item, decision)
        _add_to_bucket(by_ym[_year_month(item.utc_time)], item, decision)

        comp_id = int(item.competition_id)
        comp_names.setdefault(comp_id, item.competition_name)
        cs_key = (comp_id, str(item.source_season_key))
        if cs_key not in by_comp_season:
            by_comp_season[cs_key] = _empty_bucket()
        _add_to_bucket(by_comp_season[cs_key], item, decision)

    final_summary = _finalize_bucket(summary)
    ym_rows = [
        {"year_month": ym, **_finalize_bucket(bucket)}
        for ym, bucket in sorted(by_ym.items())
    ]
    cs_rows = [
        {
            "competition_id": comp_id,
            "competition_name": comp_names.get(comp_id, ""),
            "source_season_key": season_key,
            **_finalize_bucket(bucket),
        }
        for (comp_id, season_key), bucket in sorted(by_comp_season.items())
    ]

    return {
        "schema_version": COVERAGE_SCHEMA_VERSION,
        "generated_at": str(generated_at),
        "git_sha": str(git_sha),
        "trino_user": str(trino_user),
        "query_ids": list(query_ids),
        "summary": final_summary,
        "backfill_queue_summary": {
            "pending_backfill_matches": final_summary["outcomes"][
                CoverageOutcome.PENDING_BACKFILL.value
            ],
            "identity_missing_matches": final_summary["identity_missing_matches"],
            "unexplained_unknown_matches": final_summary["unexplained_unknown"],
        },
        "by_year_month": ym_rows,
        "by_competition_season": cs_rows,
    }


def build_backfill_queues(
    items: Iterable[MatchCoverageInput],
) -> dict[str, list[dict[str, Any]]]:
    """Return deterministic match queues for HTTP backfill and offline identity repair."""
    pending_backfill: list[dict[str, Any]] = []
    identity_repair: list[dict[str, Any]] = []
    seen_ids: set[int] = set()

    for item in items:
        match_id = int(item.match_id)
        if match_id <= 0:
            raise ValueError(f"match_id must be positive, got {item.match_id!r}")
        if match_id in seen_ids:
            raise ValueError(f"duplicate match_id in denominator: {match_id}")
        seen_ids.add(match_id)

        decision = classify_match_coverage(item)
        entry = {
            "competition_id": int(item.competition_id),
            "source_season_key": str(item.source_season_key),
            "match_id": match_id,
            "utc_time": item.utc_time,
        }
        if decision.outcome == CoverageOutcome.PENDING_BACKFILL:
            pending_backfill.append(entry)
        elif (
            decision.outcome in (CoverageOutcome.SUCCESS, CoverageOutcome.NOT_APPLICABLE)
            and not decision.identity_complete
        ):
            identity_repair.append(entry)

    sort_key = lambda row: (row["utc_time"] or "", row["competition_id"], row["match_id"])
    pending_backfill.sort(key=sort_key)
    identity_repair.sort(key=sort_key)
    return {
        "pending_backfill": pending_backfill,
        "identity_repair": identity_repair,
    }
