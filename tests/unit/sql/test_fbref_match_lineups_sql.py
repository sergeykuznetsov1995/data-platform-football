"""Offline unit tests for ``dags/sql/silver/fbref_match_lineups.sql.j2`` (#2714)."""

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
    render_fbref_sql,
    run_fbref_sql,
    scope_row,
    team_stats_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_match_lineups'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_spine_fencing_dedup_player_key_and_try_cast():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [scope_row()],
            'fbref_match_team_stats': [team_stats_row(match_id='abcd1234')],
            'fbref_lineups': [
                lineup_row(
                    match_id='abcd1234',
                    player='Bukayo Saka',
                    player_id='bc7dc64d',
                    number='7',
                    _batch_id='b-old',
                    _ingested_at=T0,
                ),
                lineup_row(
                    match_id='abcd1234',
                    player='Bukayo Saka',
                    player_id='bc7dc64d',
                    number='7',
                    formation='4-2-3-1',
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(minutes=10),
                ),
                # Missing player_id -> 'name:' fallback + unparseable shirt number -> NULL + raw kept
                lineup_row(
                    match_id='abcd1234',
                    player='Academy Player',
                    player_id=None,
                    number='N/A',
                    is_starter=False,
                ),
                # Orphan match not in match_spine -> fenced out
                lineup_row(match_id='orphan99', player='Ghost', player_id='g1'),
            ],
        },
    )
    assert len(rows) == 2
    by_key = {r['player_key']: r for r in rows}

    assert by_key['bc7dc64d']['_bronze_batch_id'] == 'b-new'
    assert by_key['bc7dc64d']['shirt_number'] == 7
    assert by_key['bc7dc64d']['shirt_number_raw'] == '7'
    assert by_key['bc7dc64d']['formation'] == '4-2-3-1'

    fb = by_key['name:Academy Player']
    assert fb['player_id'] is None
    assert fb['shirt_number'] is None
    assert fb['shirt_number_raw'] == 'N/A'
    assert fb['is_starter'] is False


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
            'fbref_lineups': [
                lineup_row(match_id='m1', source_competition_id='9', source_season_id='2025-2026', season=2025),
                lineup_row(match_id='m2', source_competition_id='20', source_season_id='2025', season=2025),
            ],
        },
        season_slugs=['2025'],
    )
    assert '.season IN (2025)' in sql
    assert [(r['match_id'], r['season']) for r in rows] == [('m2', '2025')]
    assert '.season IN (2020, 2021)' in render_fbref_sql(
        TABLE, control_run_id=DEFAULT_RUN_ID, season_slugs=['2021']
    )
