"""Offline unit tests for ``dags/sql/silver/fbref_matches.sql.j2`` (#2714)."""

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
    availability_row,
    match_meta_row,
    officials_row,
    render_fbref_sql,
    run_fbref_sql,
    schedule_row,
    scope_row,
    team_stats_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_matches'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_scope_control_run_eligible_male_legacy_and_dedup():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(scope_kind='canonical', legacy_league='ENG-PL'),
                scope_row(
                    scope_kind='alias',
                    legacy_league='ENG-PL-ALIAS',
                    exported_at=T0 + timedelta(hours=1),
                ),
                scope_row(source_competition_id='99', eligible_male=False),
                scope_row(
                    source_competition_id='88',
                    control_run_id='99999999-9999-9999-9999-999999999999',
                ),
            ],
            'fbref_match_team_stats': [
                team_stats_row(match_id='m_keep'),
                team_stats_row(match_id='m_fem', source_competition_id='99'),
                team_stats_row(match_id='m_other_run', source_competition_id='88'),
                team_stats_row(match_id='m_legacy_null', source_competition_id=None),
                team_stats_row(match_id='m_legacy_blank', source_season_id='  '),
            ],
        },
    )
    assert [r['match_id'] for r in rows] == ['m_keep']
    assert rows[0]['league'] == 'ENG-Premier League'


def test_season_slugs_double_predicate_disambiguates_2526_and_2025():
    rows_all, _, sql_all = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(
                    source_competition_id='20',
                    source_season_id='2025',
                    legacy_league='BRA-Serie A',
                    competition_name='Brasileirao',
                ),
            ],
            'fbref_match_team_stats': [
                team_stats_row(
                    match_id='m_split',
                    source_competition_id='9',
                    source_season_id='2025-2026',
                    season=2025,
                ),
                team_stats_row(
                    match_id='m_single',
                    source_competition_id='20',
                    source_season_id='2025',
                    season=2025,
                    league='BRA-Serie A',
                ),
            ],
        },
    )
    assert '.season IN (' not in sql_all
    assert {(r['match_id'], r['season']) for r in rows_all} == {
        ('m_split', '2526'),
        ('m_single', '2025'),
    }

    rows_2526, _, sql_2526 = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='20', source_season_id='2025'),
            ],
            'fbref_match_team_stats': [
                team_stats_row(
                    match_id='m_split',
                    source_competition_id='9',
                    source_season_id='2025-2026',
                    season=2025,
                ),
                team_stats_row(
                    match_id='m_single',
                    source_competition_id='20',
                    source_season_id='2025',
                    season=2025,
                ),
            ],
        },
        season_slugs=['2526'],
    )
    assert '.season IN (2025)' in sql_2526
    assert [(r['match_id'], r['season']) for r in rows_2526] == [('m_split', '2526')]

    rows_2025, _, sql_2025 = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='20', source_season_id='2025'),
            ],
            'fbref_match_team_stats': [
                team_stats_row(
                    match_id='m_split',
                    source_competition_id='9',
                    source_season_id='2025-2026',
                    season=2025,
                ),
                team_stats_row(
                    match_id='m_single',
                    source_competition_id='20',
                    source_season_id='2025',
                    season=2025,
                ),
            ],
        },
        season_slugs=['2025'],
    )
    assert '.season IN (2025)' in sql_2025
    assert [(r['match_id'], r['season']) for r in rows_2025] == [('m_single', '2025')]

    sql_2021 = render_fbref_sql(
        TABLE, control_run_id=DEFAULT_RUN_ID, season_slugs=['2021']
    )
    assert '.season IN (2020, 2021)' in sql_2021


def test_spine_priority_availability_shootout_and_latest_schedule_batch():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(
                    source_competition_id='852',
                    source_season_id='2025-2026',
                    legacy_league='ENG-PL2',
                    competition_name='Premier League 2',
                ),
            ],
            # aabb0001: in team_stats + match_meta + officials + schedule + availability
            # aabb0002: only in dataset_availability
            # aabb0003: only in match_meta (youth tournament)
            'fbref_match_team_stats': [
                team_stats_row(
                    match_id='aabb0001',
                    home_team='Arsenal MTS',
                    away_team='Chelsea MTS',
                    _batch_id='b-mts',
                ),
            ],
            'fbref_match_meta': [
                match_meta_row(
                    match_id='aabb0001',
                    home_team='Arsenal Meta',
                    away_team='Chelsea Meta',
                    venue='Emirates Meta',
                    home_goals=3,
                    away_goals=2,
                    attendance=60500,
                    _batch_id='b-mm-win',
                    _ingested_at=T0 + timedelta(minutes=10),
                ),
                match_meta_row(
                    match_id='aabb0003',
                    source_competition_id='852',
                    league='ENG-PL2',
                    home_team='Arsenal U21',
                    away_team='Chelsea U21',
                    home_goals=None,
                    away_goals=None,
                    attendance=None,
                    _batch_id='b-mm-youth',
                ),
            ],
            'fbref_match_officials': [
                officials_row(match_id='aabb0001', referee='Ref Officials'),
            ],
            'fbref_dataset_availability': [
                availability_row(match_id='aabb0001', dataset='lineups', availability='available'),
                availability_row(match_id='aabb0001', dataset='match_events', availability='empty'),
                availability_row(match_id='aabb0001', dataset='match_player_stats', availability='available'),
                availability_row(match_id='aabb0001', dataset='match_keeper_stats', availability='restricted'),
                availability_row(match_id='aabb0001', dataset='match_meta', availability='available'),
                availability_row(
                    match_id='aabb0002',
                    dataset='lineups',
                    availability='available',
                    _batch_id='b-da-only',
                ),
            ],
            'fbref_schedule': [
                # Stale batch for comp 9 must be ignored (anti-#2097)
                schedule_row(
                    match_url='/en/matches/aabb0001/Old',
                    home='Arsenal Old',
                    venue='Old Venue',
                    referee='Old Ref',
                    score='0–0',
                    notes='stale note',
                    _batch_id='b-sch-old',
                    _ingested_at=T0,
                ),
                # Latest batch for comp 9
                schedule_row(
                    match_url='/en/matches/aabb0001/New',
                    home='Arsenal Sch',
                    away='Chelsea Sch',
                    venue='Schedule Venue',
                    referee='Schedule Ref',
                    score='(4) 1–1 (5)',
                    wk='bad-wk',
                    date='not-a-date',
                    attendance='bad-att',
                    notes='latest note',
                    _batch_id='b-sch-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Shootout score fallback when match_meta has NULL goals (aabb0003)
                schedule_row(
                    source_competition_id='852',
                    league='ENG-PL2',
                    match_url='/en/matches/aabb0003/Youth',
                    date='2025-09-01',
                    wk='3.0',
                    score='(4) 1–1 (5)',
                    attendance='1,234',
                    _batch_id='b-sch-y',
                ),
            ],
        },
    )
    by_id = {r['match_id']: r for r in rows}
    assert set(by_id) == {'aabb0001', 'aabb0002', 'aabb0003'}

    b = by_id['aabb0001']
    # Priority: match_meta > match_team_stats > schedule
    assert b['home_team'] == 'Arsenal Meta'
    assert b['away_team'] == 'Chelsea Meta'
    assert b['venue'] == 'Emirates Meta'
    assert b['referee'] == 'Ref Officials'
    assert b['home_goals'] == 3
    assert b['away_goals'] == 2
    assert b['attendance'] == 60500
    assert b['notes'] == 'latest note'
    assert b['gameweek'] is None and b['wk_raw'] == 'bad-wk'
    assert b['match_date'] is None
    assert b['attendance_raw'] == 'bad-att'
    assert b['score_raw'] == '(4) 1–1 (5)'
    assert b['is_completed'] is True
    assert b['is_youth_by_name'] is False
    assert b['has_match_meta'] is True
    assert b['has_lineups'] is True
    assert b['has_events'] is False
    assert b['has_player_stats'] is True
    assert b['has_keeper_stats'] is False
    assert b['events_availability'] == 'empty'
    assert b['keeper_stats_availability'] == 'restricted'
    assert b['_bronze_batch_id'] == 'b-mm-win'

    y = by_id['aabb0003']
    assert y['is_youth_by_name'] is True
    assert y['match_date'] == date(2025, 9, 1)
    assert y['gameweek'] == 3
    assert y['home_goals'] == 1
    assert y['away_goals'] == 1
    assert y['attendance'] == 1234
    assert y['is_completed'] is True

    d = by_id['aabb0002']
    assert d['has_match_meta'] is False
    assert d['has_lineups'] is True
    assert d['is_completed'] is False
    assert d['_bronze_batch_id'] == 'b-da-only'
