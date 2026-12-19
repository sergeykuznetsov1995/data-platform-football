"""Offline unit tests for ``dags/sql/silver/fbref_competition_seasons.sql.j2`` (#2715)."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
import sys

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _fbref_silver_sql import (  # noqa: E402
    DEFAULT_RUN_ID,
    T0,
    assert_charter_compliant,
    assert_matches_core_schema,
    run_fbref_sql,
    scope_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_competition_seasons'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_filters_control_run_id_eligible_male_and_dedups_canonical():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                # Canonical row (older exported_at) vs newer alias -> canonical wins
                scope_row(
                    source_competition_id='9',
                    source_season_id='2025-2026',
                    scope_kind='alias',
                    competition_name='Alias League Name',
                    exported_at=T0 + timedelta(hours=2),
                    scope_hash='hash-alias',
                ),
                scope_row(
                    source_competition_id='9',
                    source_season_id='2025-2026',
                    scope_kind='canonical',
                    competition_name='Premier League',
                    exported_at=T0,
                    scope_hash='hash-canon',
                ),
                # Youth single-year season with legacy_league missing -> fallback chain
                scope_row(
                    source_competition_id='852',
                    source_season_id='2025',
                    canonical_season_id='2025',
                    legacy_league=None,
                    competition_name='Premier League 2',
                    season_label='2025',
                    legacy_season=2025,
                    exported_at=T0,
                ),
                # Missing competition_name and legacy_league -> FBREF-<id> fallback
                scope_row(
                    source_competition_id='42',
                    source_season_id='2025-2026',
                    legacy_league=' ',
                    competition_name=None,
                    exported_at=T0,
                ),
                # Excluded: eligible_male = False
                scope_row(
                    source_competition_id='189',
                    source_season_id='2025-2026',
                    eligible_male=False,
                ),
                # Excluded: wrong control_run_id
                scope_row(
                    source_competition_id='12',
                    source_season_id='2025-2026',
                    control_run_id='99999999-9999-9999-9999-999999999999',
                ),
                # Excluded: non-fbref source
                scope_row(
                    source='other',
                    source_competition_id='13',
                    source_season_id='2025-2026',
                ),
            ],
        },
    )
    assert len(rows) == 3
    by_key = {(r['source_competition_id'], r['source_season_id']): r for r in rows}

    pl = by_key[('9', '2025-2026')]
    assert pl['league'] == 'ENG-Premier League'
    assert pl['season'] == '2526'
    assert pl['competition_name'] == 'Premier League'
    assert pl['scope_hash'] == 'hash-canon'
    assert pl['is_youth_by_name'] is False
    assert pl['control_run_id'] == DEFAULT_RUN_ID
    assert pl['_bronze_batch_id'] == DEFAULT_RUN_ID
    assert pl['_bronze_ingested_at'] == T0
    assert pl['_bronze_source'] == 'fbref'

    pl2 = by_key[('852', '2025')]
    assert pl2['league'] == 'Premier League 2'
    assert pl2['season'] == '2025'
    assert pl2['is_youth_by_name'] is True

    fb = by_key[('42', '2025-2026')]
    assert fb['league'] == 'FBREF-42'
    assert fb['is_youth_by_name'] is False
