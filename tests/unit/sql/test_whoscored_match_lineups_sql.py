"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_match_lineups.sql.j2`` (#2862)."""

from __future__ import annotations

import math
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_match_lineups'


def _rows(**over):
    return [
        h.stamp_bronze(r, gen_col='_game_batch_id', gen_batch_id='ws2-1', **over)
        for r in h.parsed_match_1946345().lineups.rows
    ]


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    base = _rows()[0]
    keep_1 = base
    keep_2 = dict(base, league='ITA-Serie A', season='2526', game_id=2)
    drop = dict(base, league='ITA-Serie A', season='2425', game_id=3)
    legacy = dict(base, game_id=4, _game_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'ITA-Serie A' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_lineups_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [2, 1946345]


def test_double_to_bigint_edge_cases_and_real_fixture():
    real_rows = _rows()
    template = real_rows[0]
    edge_rows = [
        dict(template, player_id=9001, shirt_no=10.0, minutes_played=90.0, subbed_in_expanded_minute=0.0, subbed_out_expanded_minute=90.0, age=27.0),
        dict(template, player_id=9002, shirt_no=12.5, minutes_played=float('nan'), subbed_in_expanded_minute=float('inf'), subbed_out_expanded_minute=float('-inf'), age=9223372036854775808.0),
        dict(template, player_id=9003, age=-9223372036854775808.0, minutes_played=1e30),
    ]

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_lineups_current': [*real_rows, *edge_rows]},
    )
    assert len(rows) == len(real_rows) + 3
    by_pid = {r['player_id']: r for r in rows}

    r1 = by_pid[9001]
    assert (r1['shirt_no'], r1['minutes_played'], r1['age']) == (10, 90, 27)
    assert (r1['shirt_no_raw'], r1['minutes_played_raw'], r1['age_raw']) == (10.0, 90.0, 27.0)

    r2 = by_pid[9002]
    assert r2['shirt_no'] is None and r2['shirt_no_raw'] == 12.5
    assert r2['minutes_played'] is None and math.isnan(r2['minutes_played_raw'])
    assert r2['subbed_in_expanded_minute'] is None and r2['subbed_in_expanded_minute_raw'] == float('inf')
    assert r2['subbed_out_expanded_minute'] is None and r2['subbed_out_expanded_minute_raw'] == float('-inf')
    assert r2['age'] is None and r2['age_raw'] == 9223372036854775808.0

    r3 = by_pid[9003]
    assert r3['age'] == -9223372036854775808
    assert r3['minutes_played'] is None and r3['minutes_played_raw'] == 1e30
