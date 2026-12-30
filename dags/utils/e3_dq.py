"""
DQ check builders for E3 — Silver tables & Bronze schedule->events gate.

Legacy Gold E3 checks (``fct_event``, ``fct_shot``, ``fct_shot_audit``,
``fct_lineup``) and ``silver.xref_*`` references were retired in #2903.
Legacy pre-charter SofaScore Silver checks were retired in #2827; legacy
pre-charter WhoScored Silver checks were retired in #2854.
"""

from __future__ import annotations

import logging
from typing import Any, List

from utils.data_quality import (
    CHECK,
    Check,
    CheckResult,
    _get_conn,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Sanctioned known-missing game_ids — WhoScored events backfill (#895)
# ---------------------------------------------------------------------------
WHOSCORED_KNOWN_MISSING_GAME_IDS: frozenset = frozenset(
    {
        # FRA-Ligue 1 1920 — COVID cancellation (21)
        1376707,
        1376716,
        1376717,
        1376718,
        1376719,
        1376720,
        1376721,
        1376722,
        1376723,
        1376724,
        1376725,
        1376726,
        1376727,
        1376728,
        1376729,
        1376730,
        1376731,
        1376732,
        1376733,
        1376734,
        1376735,
        # FRA-Ligue 1 1617 — abandoned (2)
        1076372,
        1351262,
        # Played fixtures with no matchCentreData from WhoScored (26)
        1376255,  # ENG 1920 (1)
        1549586,
        1549627,
        1549733,  # ENG 2122 (3)
        1559829,  # ESP 2122 (1)
        1558343,
        1558457,
        1558484,
        1558514,
        1558548,  # FRA 2122 (5)
        1643925,  # FRA 2223 (1)
        1741059,  # FRA 2324 (1)
        1643097,
        1643214,  # GER 2223 (2)
        1575817,
        1575876,
        1575881,
        1575889,
        1575891,
        1575896,  # ITA 2122 (6)
        1651493,
        1651573,
        1651673,
        1651695,
        1651772,
        1651789,  # ITA 2223 (6)
    }
)

assert len(WHOSCORED_KNOWN_MISSING_GAME_IDS) == 49, (
    "WHOSCORED_KNOWN_MISSING_GAME_IDS must have exactly 49 entries — "
    f"got {len(WHOSCORED_KNOWN_MISSING_GAME_IDS)}"
)


def _safe_predicate_value(value: str) -> str:
    """Single-quote-escape a value for a Trino predicate."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"predicate value must be non-empty str, got {value!r}")
    if any(ch in value for ch in ("\x00", "\n", "\r", ";")):
        raise ValueError(f"predicate value contains forbidden chars: {value!r}")
    if "--" in value or "/*" in value or "*/" in value:
        raise ValueError(f"predicate value contains SQL comment marker: {value!r}")
    return value.replace("'", "''")


def _build_understat_team_match_checks() -> List[Check]:
    """DQ for ``iceberg.silver.understat_team_match`` (T6.2 / #91)."""
    table = "iceberg.silver.understat_team_match"
    return [
        CHECK.no_duplicates(
            table,
            pk=["match_id", "team_id_canonical"],
            severity="ERROR",
        ),
        CHECK.no_nulls(
            table,
            cols=["match_id", "team_id_canonical", "team_id", "league", "season"],
            severity="ERROR",
        ),
        CHECK.no_nulls(
            table,
            cols=["xg", "xg_against"],
            severity="ERROR",
        ),
        CHECK.row_count(
            table,
            min_rows=760,
            where="league = 'ENG-Premier League' AND season = '2425'",
            severity="ERROR",
        ),
        CHECK.freshness(
            table,
            ts_col="_bronze_ingested_at",
            max_age_hours=48,
            severity="ERROR",
        ),
    ]


def build_silver_e3_checks() -> List[Check]:
    """Return DQ checks for Silver E3 tables."""
    return _build_understat_team_match_checks()


def build_all_e3_checks() -> List[Check]:
    """Return E3 DQ checks (Silver-only after Gold retirement in #2903)."""
    return build_silver_e3_checks()


def _run_completeness(name: str, sql: str) -> CheckResult:
    """Execute a schedule->events completeness query and diff vs the floor."""
    conn = _get_conn()
    try:
        cur = conn.cursor()
        try:
            cur.execute(sql)
            rows = cur.fetchall()
        finally:
            cur.close()

        missing = {int(r[0]) for r in rows if r and r[0] is not None}
        sanctioned = missing & WHOSCORED_KNOWN_MISSING_GAME_IDS
        unsanctioned = sorted(missing - WHOSCORED_KNOWN_MISSING_GAME_IDS)
        passed = not unsanctioned

        details = (
            f"{len(missing)} scheduled fixture(s) missing events "
            f"({len(sanctioned)} sanctioned, {len(unsanctioned)} unsanctioned)"
        )
        if unsanctioned:
            preview = ", ".join(str(g) for g in unsanctioned[:20])
            more = (
                "" if len(unsanctioned) <= 20 else f" (+{len(unsanctioned) - 20} more)"
            )
            details += (
                f" — UNSANCTIONED missing game_id(s): {preview}{more}. "
                "Re-scrape the fixture(s); if legitimately unavailable, add to "
                "utils.e3_dq.WHOSCORED_KNOWN_MISSING_GAME_IDS + "
                "docs/decisions/whoscored-events-backfill-known-missing.md."
            )
        return CheckResult(
            name=name,
            kind="completeness",
            severity="ERROR",
            passed=passed,
            details=details,
            value={
                "missing_total": len(missing),
                "sanctioned": len(sanctioned),
                "unsanctioned": len(unsanctioned),
                "unsanctioned_ids": unsanctioned[:50],
            },
        )
    except Exception as e:
        logger.exception("completeness check raised")
        return CheckResult(
            name=name,
            kind="completeness",
            severity="ERROR",
            passed=False,
            error=str(e),
        )
    finally:
        conn.close()


def completeness_check_events() -> CheckResult:
    """Schedule->events completeness gate for ``bronze.whoscored_events``."""
    name = "completeness[bronze.whoscored_schedule→events]"
    sql = (
        "SELECT s.game_id "
        "FROM iceberg.bronze.whoscored_schedule_current s "
        "LEFT JOIN (SELECT DISTINCT league, season, game_id "
        "           FROM iceberg.bronze.whoscored_events_current) e "
        "  ON e.league = s.league AND e.season = s.season "
        " AND e.game_id = s.game_id "
        "WHERE e.game_id IS NULL AND s.game_id IS NOT NULL "
        "AND (s.status = 6 OR (s.status = 1 "
        " AND s.home_score IS NOT NULL AND s.away_score IS NOT NULL "
        " AND s.date <= CAST(CURRENT_TIMESTAMP - INTERVAL '3' HOUR AS TIMESTAMP))) "
        "AND NOT EXISTS (SELECT 1 FROM iceberg.bronze.whoscored_match_ingest_manifest m "
        " WHERE m.league = s.league AND m.season = s.season "
        " AND m.game_id = CAST(s.game_id AS BIGINT) AND m.state = 'success' "
        " AND m.batch_id LIKE 'ws2-%' "
        " AND json_extract_scalar(json_parse(m.dataset_statuses_json), '$.events') "
        "     IN ('empty', 'not_available'))"
    )
    return _run_completeness(name, sql)


def completeness_check_events_per_season(
    season: str,
    league: str = "ENG-Premier League",
) -> CheckResult:
    """Per-season variant of :func:`completeness_check_events`."""
    name = (
        "completeness[bronze.whoscored_schedule→events "
        f"season={season} league={league}]"
    )
    safe_season = _safe_predicate_value(season)
    safe_league = _safe_predicate_value(league)
    sql = (
        "SELECT s.game_id "
        "FROM iceberg.bronze.whoscored_schedule_current s "
        "LEFT JOIN (SELECT DISTINCT league, season, game_id "
        "           FROM iceberg.bronze.whoscored_events_current) e "
        "  ON e.league = s.league AND e.season = s.season "
        " AND e.game_id = s.game_id "
        "WHERE e.game_id IS NULL AND s.game_id IS NOT NULL "
        "AND (s.status = 6 OR (s.status = 1 "
        " AND s.home_score IS NOT NULL AND s.away_score IS NOT NULL "
        " AND s.date <= CAST(CURRENT_TIMESTAMP - INTERVAL '3' HOUR AS TIMESTAMP))) "
        "AND NOT EXISTS (SELECT 1 FROM iceberg.bronze.whoscored_match_ingest_manifest m "
        " WHERE m.league = s.league AND m.season = s.season "
        " AND m.game_id = CAST(s.game_id AS BIGINT) AND m.state = 'success' "
        " AND m.batch_id LIKE 'ws2-%' "
        " AND json_extract_scalar(json_parse(m.dataset_statuses_json), '$.events') "
        "     IN ('empty', 'not_available')) "
        f"AND s.season = '{safe_season}' AND s.league = '{safe_league}'"
    )
    return _run_completeness(name, sql)


def append_completeness_check_to_report(report: Any) -> None:
    """Append :func:`completeness_check_events` result to a ``RunReport``."""
    result = completeness_check_events()
    report.results.append(result)
    if result.passed:
        logger.info(f"  OK   {result.name} — {result.details}")
    else:
        logger.error(f"  FAIL {result.name} — {result.details or result.error}")


__all__ = [
    "WHOSCORED_KNOWN_MISSING_GAME_IDS",
    "build_silver_e3_checks",
    "build_all_e3_checks",
    "completeness_check_events",
    "completeness_check_events_per_season",
    "append_completeness_check_to_report",
]
