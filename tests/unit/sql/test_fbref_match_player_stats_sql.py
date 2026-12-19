"""Offline unit tests for ``dags/sql/silver/fbref_match_player_stats.sql.j2`` (#2714)."""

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
    player_stats_row,
    render_fbref_sql,
    run_fbref_sql,
    scope_row,
    team_stats_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_match_player_stats'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_spine_fencing_reserved_columns_and_conform():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [scope_row()],
            'fbref_match_team_stats': [team_stats_row(match_id='abcd1234')],
            'fbref_match_player_stats': [
                player_stats_row(
                    match_id='abcd1234',
                    player='Bukayo Saka',
                    player_id='bc7dc64d',
                    gls=1,
                    _batch_id='b-old',
                    _ingested_at=T0,
                ),
                player_stats_row(
                    match_id='abcd1234',
                    player='Bukayo Saka',
                    player_id='bc7dc64d',
                    gls=2,
                    pkwon=1.0,
                    pkcon=0.0,
                    off=3,
                    int=2,
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(minutes=5),
                ),
                # Partial age (years only) & unparseable nation -> NULL with *_raw kept
                player_stats_row(
                    match_id='abcd1234',
                    player='No Id Player',
                    player_id=None,
                    nation='bad',
                    age='21',
                    team_side='AWAY',
                ),
                # Invalid age -> NULL years/days with age_raw kept
                player_stats_row(
                    match_id='abcd1234',
                    player='Invalid Age',
                    player_id='p_bad',
                    age='??',
                ),
                # Orphan match -> fenced out
                player_stats_row(match_id='orphan99', player='Ghost', player_id='g1'),
            ],
        },
    )
    assert len(rows) == 3
    by_key = {r['player_key']: r for r in rows}

    saka = by_key['bc7dc64d']
    assert saka['_bronze_batch_id'] == 'b-new'
    assert saka['goals'] == 2
    assert saka['shirt_number'] == 7
    assert saka['nation_code'] == 'ENG'
    assert saka['nation_raw'] == 'eng ENG'
    assert saka['age_years'] == 24
    assert saka['age_days'] == 105
    assert saka['age_raw'] == '24-105'
    assert saka['offsides'] == 3
    assert saka['interceptions'] == 2
    assert saka['penalties_won'] == 1
    assert saka['parser_contract_version'] == 'match-v3'

    noid = by_key['name:No Id Player']
    assert noid['team_side'] == 'away'
    assert noid['nation_code'] is None and noid['nation_raw'] == 'bad'
    assert noid['age_years'] == 21 and noid['age_days'] is None and noid['age_raw'] == '21'

    bad = by_key['p_bad']
    assert bad['age_years'] is None and bad['age_days'] is None and bad['age_raw'] == '??'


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
            'fbref_match_player_stats': [
                player_stats_row(match_id='m1', source_competition_id='9', source_season_id='2025-2026', season=2025),
                player_stats_row(match_id='m2', source_competition_id='20', source_season_id='2025', season=2025),
            ],
        },
        season_slugs=['2526'],
    )
    assert '.season IN (2025)' in sql
    assert [(r['match_id'], r['season']) for r in rows] == [('m1', '2526')]
    assert '.season IN (2020, 2021)' in render_fbref_sql(
        TABLE, control_run_id=DEFAULT_RUN_ID, season_slugs=['2021']
    )
