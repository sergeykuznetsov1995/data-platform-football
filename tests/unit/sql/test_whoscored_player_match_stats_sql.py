"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_player_match_stats.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_player_match_stats'


def _rows(**over):
    return [
        h.stamp_bronze(r, gen_col='_game_batch_id', gen_batch_id='ws2-1', **over)
        for r in h.parsed_match_1946345().player_match_stats.rows
    ]


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    base = _rows()[0]
    keep_1 = base
    keep_2 = dict(base, league='ESP-LaLiga', season='2526', game_id=2)
    drop = dict(base, league='ESP-LaLiga', season='2425', game_id=3)
    legacy = dict(base, game_id=4, _game_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'ESP-LaLiga' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_player_match_stats_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [2, 1946345]


def test_real_fixture_filtering_and_source_path_tiebreak():
    real_rows = _rows()
    sample = real_rows[0]
    bad_empty_cat = dict(sample, category='', player_id=9001)
    bad_null_min = dict(sample, minute=None, player_id=9002)

    tie_a = dict(
        sample, player_id=9003, category='passesTotal', minute=15,
        numeric_value=1.0, source_path='a.passesTotal.15',
        _ingested_at=h.T1, _game_batch_id='ws2-tie', _batch_id='b-tie',
    )
    tie_b = dict(
        sample, player_id=9003, category='passesTotal', minute=15,
        numeric_value=2.0, source_path='z.passesTotal.15',
        _ingested_at=h.T1, _game_batch_id='ws2-tie', _batch_id='b-tie',
    )

    rows, out_cols, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_player_match_stats_current': [*real_rows, bad_empty_cat, bad_null_min, tie_a, tie_b]},
    )
    col_names = [c[0] for c in out_cols]
    assert 'stat' not in col_names and 'value_json' not in col_names
    assert {'metric', 'minute', 'stat_filter'} <= set(col_names)
    assert len(rows) == len(real_rows) + 1

    winner = next(r for r in rows if r['player_id'] == 9003)
    assert winner['metric'] == 'passesTotal'
    assert winner['source_path'] == 'z.passesTotal.15'
    assert winner['numeric_value'] == 2.0
