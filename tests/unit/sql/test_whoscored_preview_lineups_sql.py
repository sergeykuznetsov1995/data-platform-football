"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_preview_lineups.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_preview_lineups'


def _row(**over):
    base = {
        'league': 'ENG-Premier League',
        'season': '2526',
        'game_id': 2000001,
        'side': 'home',
        'player_id': 201,
        'game': 'Future-Match',
        'team': 'Arsenal',
        'player': 'Saka',
        'position': 'AMR',
        'formation': '4-3-3',
        'rating': 7.45,
        'source_path': 'home.players[0]',
        'source_raw_json': '{"playerId": 201}',
    }
    return h.stamp_bronze(base, gen_col='_preview_batch_id', gen_batch_id='wsp2-1', **over)


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    keep_1 = _row(league='ENG-Premier League', season='2526', game_id=1)
    keep_2 = _row(league='ITA-Serie A', season='2526', game_id=2)
    drop = _row(league='ITA-Serie A', season='2425', game_id=3)
    legacy = _row(league='ENG-Premier League', season='2526', game_id=4, _preview_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'ITA-Serie A' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_preview_lineups_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [1, 2]


def test_renames_side_filter_and_dedup():
    r_old = _row(rating=7.1, _ingested_at=h.T0)
    r_new = _row(rating=7.8, _ingested_at=h.T1, _preview_batch_id='wsp2-2')
    r_bad_side = _row(side='', player_id=202)
    r_null_side = _row(side=None, player_id=203)

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_preview_lineups_current': [r_old, r_new, r_bad_side, r_null_side]},
    )
    assert len(rows) == 1
    assert rows[0]['player_position'] == 'AMR'
    assert rows[0]['expected_rating'] == 7.8
    assert rows[0]['_bronze_batch_id'] == 'wsp2-2'
    assert rows[0]['source_raw_json'] == '{"playerId": 201}'
