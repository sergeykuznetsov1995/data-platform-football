"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_team_match_stats.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_team_match_stats'


def _rows(**over):
    return [
        h.stamp_bronze(r, gen_col='_game_batch_id', gen_batch_id='ws2-1', **over)
        for r in h.parsed_match_1946345().team_match_stats.rows
    ]


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    base = _rows()[0]
    keep_1 = base
    keep_2 = dict(base, league='FRA-Ligue 1', season='2526', game_id=2)
    drop = dict(base, league='FRA-Ligue 1', season='2425', game_id=3)
    legacy = dict(base, game_id=4, _game_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'FRA-Ligue 1' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_team_match_stats_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [2, 1946345]


def test_minutes_with_stats_shot_zones_whitespace_subcat_and_tiebreak():
    real_rows = _rows()
    sample = real_rows[0]

    ws_subcat = dict(
        sample, game_id=8001, side='home', category='possession', subcategory='   ',
        stat='non_numeric', minute=None, numeric_value=55.0,
    )
    tie_a = dict(
        sample, game_id=8002, side='away', category='shotsTotal', subcategory=None,
        stat='10', minute=10, numeric_value=1.0, source_path='a.shots',
        _ingested_at=h.T1, _game_batch_id='ws2-tie', _batch_id='b-tie',
    )
    tie_b = dict(
        sample, game_id=8002, side='away', category='shotsTotal', subcategory=None,
        stat='10', minute=10, numeric_value=3.0, source_path='z.shots',
        _ingested_at=h.T1, _game_batch_id='ws2-tie', _batch_id='b-tie',
    )
    bad_side = dict(sample, game_id=8003, side='')

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_team_match_stats_current': [*real_rows, ws_subcat, tie_a, tie_b, bad_side]},
    )
    assert len(rows) == len(real_rows) + 2

    # Real fixture minutesWithStats must recover minute from stat (never -1)
    mws = [r for r in rows if r['game_id'] == 1946345 and r['category'] == 'minutesWithStats']
    assert len(mws) == 186
    assert all(r['minute'] >= 0 for r in mws)

    # Real fixture shotZones must distinguish count vs goalCount via metric
    sz = [r for r in rows if r['game_id'] == 1946345 and r['category'] == 'shotZones']
    assert len(sz) == 46
    assert any(r['metric'].endswith('.goalCount') for r in sz)
    assert any(r['metric'].endswith('.count') for r in sz)

    # Whitespace subcategory treated as NULL -> metric is plain category; non-numeric stat -> minute=-1
    r_ws = next(r for r in rows if r['game_id'] == 8001)
    assert r_ws['metric'] == 'possession'
    assert r_ws['minute'] == -1

    # source_path DESC tiebreaker
    r_tie = next(r for r in rows if r['game_id'] == 8002)
    assert r_tie['source_path'] == 'z.shots'
    assert r_tie['numeric_value'] == 3.0
