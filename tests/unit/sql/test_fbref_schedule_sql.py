"""Offline unit tests for ``dags/sql/silver/fbref_schedule.sql.j2`` (#2714)."""

from __future__ import annotations

from datetime import date, timedelta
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
    render_fbref_sql,
    run_fbref_sql,
    schedule_row,
    scope_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_schedule'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_latest_batch_per_competition_season_anti_2097_and_future_fixtures():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='99', eligible_male=False),
            ],
            'fbref_schedule': [
                # Stale batch for (9, 2025-2026) — includes an extra row that must NOT bloat output (#2097)
                schedule_row(
                    match_url='/en/matches/stale001/Old',
                    home='Stale Team',
                    away='Other Team',
                    _batch_id='b-old',
                    _ingested_at=T0,
                ),
                # Latest batch: played match with shootout score + comma attendance + float wk
                schedule_row(
                    match_url='/en/matches/abcd1234/Played',
                    date='2025-08-16',
                    wk='1.0',
                    score='(4) 1–1 (5)',
                    attendance='60,123',
                    **{'match report': 'Match Report'},
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Latest batch: future match without match_url / match_id
                schedule_row(
                    match_url=None,
                    date='2026-05-24',
                    time='16:00',
                    wk='38',
                    round='Premier League',
                    home='Arsenal',
                    away='Liverpool',
                    score=None,
                    attendance=None,
                    **{'match report': ''},
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Spacer row in FBref HTML table (all empty) -> filtered out
                schedule_row(
                    match_url=None,
                    date=None,
                    time=None,
                    wk=None,
                    round=None,
                    home='',
                    away=None,
                    score=None,
                    **{'match report': ''},
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Ineligible female competition -> filtered out
                schedule_row(
                    source_competition_id='99',
                    match_url='/en/matches/fem00001/Fem',
                ),
            ],
        },
    )
    assert len(rows) == 2
    assert all(r['_bronze_batch_id'] == 'b-new' for r in rows)

    by_key = {r['schedule_row_key']: r for r in rows}
    played = by_key['abcd1234']
    assert played['match_id'] == 'abcd1234'
    assert played['match_date'] == date(2025, 8, 16)
    assert played['gameweek'] == 1
    assert played['wk_raw'] == '1.0'
    assert played['home_goals'] == 1
    assert played['away_goals'] == 1
    assert played['score_raw'] == '(4) 1–1 (5)'
    assert played['attendance'] == 60123
    assert played['attendance_raw'] == '60,123'
    assert played['has_match_report'] is True

    future_key = '2026-05-24|16:00|Arsenal|Liverpool|38|Premier League'
    future = by_key[future_key]
    assert future['match_id'] is None
    assert future['home_goals'] is None
    assert future['away_goals'] is None
    assert future['has_match_report'] is False


def test_season_slugs_double_predicate():
    rows_2526, _, sql_2526 = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='20', source_season_id='2025'),
            ],
            'fbref_schedule': [
                schedule_row(
                    match_url='/en/matches/a2526001/A',
                    source_competition_id='9',
                    source_season_id='2025-2026',
                    season=2025,
                ),
                schedule_row(
                    match_url='/en/matches/b2025001/B',
                    source_competition_id='20',
                    source_season_id='2025',
                    season=2025,
                ),
            ],
        },
        season_slugs=['2526'],
    )
    assert '.season IN (2025)' in sql_2526
    assert [(r['match_id'], r['season']) for r in rows_2526] == [('a2526001', '2526')]

    rows_2025, _, sql_2025 = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='20', source_season_id='2025'),
            ],
            'fbref_schedule': [
                schedule_row(
                    match_url='/en/matches/a2526001/A',
                    source_competition_id='9',
                    source_season_id='2025-2026',
                    season=2025,
                ),
                schedule_row(
                    match_url='/en/matches/b2025001/B',
                    source_competition_id='20',
                    source_season_id='2025',
                    season=2025,
                ),
            ],
        },
        season_slugs=['2025'],
    )
    assert '.season IN (2025)' in sql_2025
    assert [(r['match_id'], r['season']) for r in rows_2025] == [('b2025001', '2025')]

    assert '.season IN (2020, 2021)' in render_fbref_sql(
        TABLE, control_run_id=DEFAULT_RUN_ID, season_slugs=['2021']
    )
