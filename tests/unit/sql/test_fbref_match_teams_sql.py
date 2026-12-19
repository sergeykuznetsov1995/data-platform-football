"""Offline unit tests for ``dags/sql/silver/fbref_match_teams.sql.j2`` (#2714)."""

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
    lineup_row,
    manager_row,
    match_meta_row,
    render_fbref_sql,
    run_fbref_sql,
    scope_row,
    team_stats_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_match_teams'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_scope_and_season_slugs_double_predicate():
    rows_2526, _, sql_2526 = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='20', source_season_id='2025'),
                scope_row(source_competition_id='99', eligible_male=False),
            ],
            'fbref_match_team_stats': [
                team_stats_row(match_id='m2526', source_competition_id='9', source_season_id='2025-2026', season=2025),
                team_stats_row(match_id='m2025', source_competition_id='20', source_season_id='2025', season=2025),
                team_stats_row(match_id='mfem', source_competition_id='99', source_season_id='2025-2026', season=2025),
            ],
        },
        season_slugs=['2526'],
    )
    assert '.season IN (2025)' in sql_2526
    assert {(r['match_id'], r['team_side'], r['season']) for r in rows_2526} == {
        ('m2526', 'home', '2526'),
        ('m2526', 'away', '2526'),
    }

    sql_2021 = render_fbref_sql(TABLE, control_run_id=DEFAULT_RUN_ID, season_slugs=['2021'])
    assert '.season IN (2020, 2021)' in sql_2021


def test_two_rows_per_match_managers_formation_and_priority():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [scope_row()],
            'fbref_match_team_stats': [
                team_stats_row(
                    match_id='abcd1234',
                    home_team='Arsenal',
                    away_team='Chelsea',
                    home_possession=60,
                    away_possession=40,
                    home_shots=14,
                    away_shots=7,
                ),
            ],
            'fbref_match_meta': [
                match_meta_row(
                    match_id='abcd1234',
                    home_team='Arsenal FC',
                    away_team='Chelsea FC',
                    home_goals=2,
                    away_goals=0,
                    home_xg=2.1,
                    away_xg=0.6,
                ),
            ],
            'fbref_match_managers': [
                manager_row(
                    match_id='abcd1234',
                    side='home',
                    manager_name='Old Coach',
                    _ingested_at=T0,
                ),
                manager_row(
                    match_id='abcd1234',
                    side='home',
                    manager_name='Mikel Arteta',
                    manager_fbref_id='mgr_h',
                    _ingested_at=T0 + timedelta(minutes=5),
                ),
                manager_row(
                    match_id='abcd1234',
                    side='away',
                    team='Chelsea',
                    manager_name='Enzo Maresca',
                    manager_fbref_id='mgr_a',
                ),
                # Non-spine match manager must NOT appear
                manager_row(match_id='orphan99', side='home'),
            ],
            'fbref_lineups': [
                lineup_row(
                    match_id='abcd1234',
                    team='Arsenal',
                    player='Player 1',
                    player_id='p1',
                    formation='4-2-3-1',
                ),
                lineup_row(
                    match_id='abcd1234',
                    team='Chelsea FC',
                    player='Player 2',
                    player_id='p2',
                    formation='3-4-3',
                ),
            ],
        },
    )
    assert len(rows) == 2
    by_side = {r['team_side']: r for r in rows}

    home = by_side['home']
    assert home['team'] == 'Arsenal FC'
    assert home['team_id'] == '18bb7c10'
    assert home['manager_name'] == 'Mikel Arteta'
    assert home['manager_fbref_id'] == 'mgr_h'
    assert home['formation'] == '4-2-3-1'
    assert home['goals'] == 2
    assert home['xg'] == pytest.approx(2.1)
    assert home['possession_pct'] == 60
    assert home['shots'] == 14

    away = by_side['away']
    assert away['team'] == 'Chelsea FC'
    assert away['manager_name'] == 'Enzo Maresca'
    assert away['formation'] == '3-4-3'
    assert away['goals'] == 0
    assert away['possession_pct'] == 40
