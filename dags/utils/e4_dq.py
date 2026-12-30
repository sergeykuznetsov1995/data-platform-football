"""
DQ check builders for E4 — Narrow Facts (Odds / Ratings)
========================================================

Universal builder helpers for Iteration **E4** Silver / Gold tables:

Silver
------
* ``iceberg.silver.matchhistory_match_odds``   — football-data.co.uk
  pre-match + closing odds (~47K rows; PK on bookmaker+market+
  closing_flag deduplicates the wide-schema upstream).
  (Legacy ``silver.sofascore_player_ratings`` build/DQ retired in #2827.)

Gold
----
* ``iceberg.gold.fct_match_odds``     — passthrough from silver.matchhistory_match_odds.
* ``iceberg.gold.fct_match_rating``   — passthrough from silver.sofascore_player_ratings.

(``fct_goal`` / ``fct_card`` / ``fct_substitution`` builders were removed in
#448 — the tables are superseded by ``gold.fct_match_timeline``, whose DQ
lives in ``utils.gold_tasks``.)

Pattern mirrors :mod:`utils.e3_dq` — pure :class:`Check` builder
functions using the universal :mod:`utils.data_quality` primitives. The
DAG ``dag_transform_e4`` (E4.6) imports :func:`build_all_e4_checks` for
the ``validate_e4`` callable.

Severity policy
---------------
ERROR (raise → AirflowException) is reserved for:

* row_count below threshold (volume regression),
* PK no_duplicates (when canonical IDs are NOT NULL),
* no_nulls on critical canonical / source / version columns,
* value_range violations (minute, odds, rating bounds),
* canonical_completeness (R0.4 schema-versioning contract),
* DoD: closing-odds coverage <50% (severity-when-ok escalation).

WARNING (Telegram, no raise) for:

* freshness,
* ref_integrity to dim_match / dim_player / dim_team (Phase B bridging
  not yet rolled out — see TODOs below),
* source-ENUM presence (smoke catches new source values),
* secondary metrics (bridge un-bridged ratio, low-cardinality buckets).

Open TODOs (E4 Phase 1.5 cutover and beyond)
--------------------------------------------
* ref_integrity to ``iceberg.gold.dim_match`` for
  fct_match_odds/fct_match_rating is **WARNING** until
  Phase B bridging via xref_match adds non-FBref source coverage. See
  ``MEDALLION_REDESIGN_ROADMAP.md`` E4.6.
* ref_integrity to ``iceberg.gold.dim_player`` for fct_match_rating is
  **WARNING** because the Sofascore→canonical resolver is orphan-tolerant
  (E4 Phase 1.5 backfill will tighten to ERROR).
* DoD coverage closing odds — once we hit ≥80% closing flag rate on
  full-backfill (currently smoke ~47K rows), promote to ERROR.
* sofascore row_count threshold currently set to 50 (smoke). After full
  backfill (~9K rows/season × N seasons), bump to season-floor.

Naming conventions
------------------
Every Check carries an explicit ``severity`` (we never trust the
factory default, mirroring e3_dq.py). Source-ENUM presence checks use
``name='source_enum_<value>'`` so the Telegram digest can group them.
"""

from __future__ import annotations

import logging
from typing import List

from utils.data_quality import (
    CHECK,
    Check,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Source ENUM literals (frozen for E4 wave-1)
# ---------------------------------------------------------------------------
# Keep these in sync with the SQL CASE/literal expressions in
#   dags/sql/silver/matchhistory_match_odds.sql
#   dags/sql/gold/fct_match_odds.sql (odds_source — passthrough)
#   dags/sql/gold/fct_match_rating.sql (rating_source — passthrough)
SILVER_ODDS_SOURCES: List[str] = ['matchhistory']
SILVER_RATING_SOURCES: List[str] = ['sofascore']


# ---------------------------------------------------------------------------
# Silver — matchhistory_match_odds
# ---------------------------------------------------------------------------

def _build_silver_matchhistory_match_odds_checks() -> List[Check]:
    """DQ for ``iceberg.silver.matchhistory_match_odds`` (E4.3).

    PK = (match_id_canonical, bookmaker_code, market, closing_flag).
    The wide football-data.co.uk schema unpivots into one row per
    (match × bookmaker × market × pre/closing), so closing_flag is
    part of the PK (the SAME bookmaker quotes pre-match AND closing
    for the same market).

    DoD (roadmap)
    -------------
    Closing-odds coverage ≥80%: among all rows, the share with
    ``closing_flag = TRUE`` should be ≥80% across the matched corpus.
    Implemented as row_count guard with absolute floor — actual coverage
    ratio promoted to ERROR/WARNING via two thresholds. After full
    backfill, switch to a coverage primitive if data_quality adds one.
    """
    table = 'iceberg.silver.matchhistory_match_odds'
    return [
        # Volume floor — 47K observed on multi-season corpus; min 30K
        # covers partial backfill.
        CHECK.row_count(table, min_rows=30_000, severity='ERROR'),

        # PK uniqueness (ERROR — match_id_canonical IS NOT NULL is a
        # hard contract here, no orphan mode).
        CHECK.no_duplicates(
            table,
            pk=['match_id_canonical', 'bookmaker_code', 'market', 'closing_flag'],
            severity='ERROR',
        ),

        # NULL guards — critical contract columns (ERROR).
        CHECK.no_nulls(
            table,
            cols=['match_id_canonical', 'bookmaker_code', 'market',
                  'closing_flag', 'source', 'source_version',
                  'league', 'season'],
            severity='ERROR',
        ),

        # source ENUM presence (matchhistory only at this layer).
        CHECK.row_count(
            table=table, min_rows=1,
            where="source = 'matchhistory'",
            severity='WARNING',
            name='odds_source_enum_matchhistory',
        ),

        # DoD: closing-odds coverage. We bound the ABSOLUTE count of
        # closing_flag=TRUE rows; with 30K floor and 80% target, that
        # gives a ≥24K floor on closing rows. Two-tier severity by
        # splitting into ERROR (50% floor = 15K) and WARNING (80% = 24K).
        CHECK.row_count(
            table=table, min_rows=15_000,
            where='closing_flag = TRUE',
            severity='ERROR',
            name='dod_closing_odds_coverage_50pct',
        ),
        CHECK.row_count(
            table=table, min_rows=24_000,
            where='closing_flag = TRUE',
            severity='WARNING',
            name='dod_closing_odds_coverage_80pct',
        ),

        # Freshness.
        CHECK.freshness(
            table=table, ts_col='_ingested_at',
            max_age_hours=14 * 24,
            severity='WARNING',
        ),
    ]


def build_silver_e4_checks() -> List[Check]:
    """Return DQ checks for Silver E4 tables.

    Composition: ``matchhistory_match_odds``.
    (``match_cards`` / ``match_substitutions`` were folded into Gold #382;
    legacy ``sofascore_player_ratings`` was retired in #2827; legacy Gold E4
    facts were retired in #2903.)
    """
    return _build_silver_matchhistory_match_odds_checks()


def build_all_e4_checks() -> List[Check]:
    """Return E4 DQ checks (Silver-only after Gold retirement in #2903)."""
    return build_silver_e4_checks()


__all__ = [
    'SILVER_ODDS_SOURCES',
    'SILVER_RATING_SOURCES',
    'build_silver_e4_checks',
    'build_all_e4_checks',
]
