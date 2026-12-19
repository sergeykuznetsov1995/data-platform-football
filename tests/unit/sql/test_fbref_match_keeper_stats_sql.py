"""Offline unit tests for ``dags/sql/silver/fbref_match_keeper_stats.sql.j2`` (#2714)."""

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
    keeper_stats_row,
    render_fbref_sql,
    run_fbref_sql,
    scope_row,
    team_stats_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_match_keeper_stats'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_spine_fencing_dedup_and_shot_stopping_columns():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [scope_row()],
            'fbref_match_team_stats': [team_stats_row(match_id='abcd1234')],
            'fbref_match_keeper_stats': [
                keeper_stats_row(
                    match_id='abcd1234',
                    player='David Raya',
                    player_id='98ea5115',
                    **{
                        'shot stopping_saves': 2,
                        '_batch_id': 'b-old',
                        '_ingested_at': T0,
                    },
                ),
                keeper_stats_row(
                    match_id='abcd1234',
                    player='David Raya',
                    player_id='98ea5115',
                    **{
                        'shot stopping_sota': 5,
                        'shot stopping_ga': 1,
                        'shot stopping_saves': 4,
                        'shot stopping_save%': 80.0,
                        '_batch_id': 'b-new',
                        '_ingested_at': T0 + timedelta(minutes=5),
                    },
                ),
                keeper_stats_row(
                    match_id='abcd1234',
                    player='Reserve GK',
                    player_id=None,
                    nation='bad',
                    age='bad',
                    team_side='AWAY',
                ),
                keeper_stats_row(match_id='orphan99', player='Ghost', player_id='g1'),
            ],
        },
    )
    assert len(rows) == 2
    by_key = {r['player_key']: r for r in rows}

    raya = by_key['98ea5115']
    assert raya['_bronze_batch_id'] == 'b-new'
    assert raya['nation_code'] == 'ESP'
    assert raya['age_years'] == 30 and raya['age_days'] == 10
    assert raya['shots_on_target_against'] == 5
    assert raya['goals_against'] == 1
    assert raya['saves'] == 4
    assert raya['save_pct'] == pytest.approx(80.0)

    res = by_key['name:Reserve GK']
    assert res['team_side'] == 'away'
    assert res['nation_code'] is None and res['nation_raw'] == 'bad'
    assert res['age_years'] is None and res['age_days'] is None and res['age_raw'] == 'bad'


def test_season_slugs_double_predicate():
    rows, _, sql = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='20', source_season_id='2025'),
            ],
            'fbref_match_team_stats': [
                team_stats_row(match_id='m1', source_competition_id='9', source_season_id='2025-2026', season=2025),
                team_stats_row(match_id='m2', source_competition_id='20', source_season_id='2025', season=2025),
            ],
            'fbref_match_keeper_stats': [
                keeper_stats_row(match_id='m1', source_competition_id='9', source_season_id='2025-2026', season=2025),
                keeper_stats_row(match_id='m2', source_competition_id='20', source_season_id='2025', season=2025),
            ],
        },
        season_slugs=['2025'],
    )
    assert '.season IN (2025)' in sql
    assert [(r['match_id'], r['season']) for r in rows] == [('m2', '2025')]
    assert '.season IN (2020, 2021)' in render_fbref_sql(
        TABLE, control_run_id=DEFAULT_RUN_ID, season_slugs=['2021']
    )
