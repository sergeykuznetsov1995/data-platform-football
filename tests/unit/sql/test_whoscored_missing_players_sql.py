"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_missing_players.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_missing_players'


def _row(**over):
    base = {
        'league': 'ENG-Premier League',
        'season': '2526',
        'game_id': 2000001,
        'player_id': 101,
        'game': 'Future-Match',
        'team': 'Arsenal',
        'player': 'Player A',
        'reason': 'Knee injury',
        'status': 'Out',
        'source_raw_json': '{"playerId": 101}',
    }
    return h.stamp_bronze(base, gen_col='_preview_batch_id', gen_batch_id='wsp2-1', **over)


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    keep_1 = _row(league='ENG-Premier League', season='2526', game_id=1)
    keep_2 = _row(league='DEU-Bundesliga', season='2526', game_id=2)
    drop = _row(league='DEU-Bundesliga', season='2425', game_id=3)
    legacy = _row(league='ENG-Premier League', season='2526', game_id=4, _preview_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'DEU-Bundesliga' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_missing_players_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [1, 2]


def test_keeps_all_statuses_reasons_and_dedups():
    r_out = _row(player_id=1, status='Out', reason='Hamstring', _ingested_at=h.T0)
    r_doubt = _row(player_id=2, status='Doubtful', reason='International duty')
    r_newer = _row(player_id=1, status='Suspended', reason='Red card', _ingested_at=h.T1, _preview_batch_id='wsp2-2')

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_missing_players_current': [r_out, r_doubt, r_newer]},
    )
    by_pid = {r['player_id']: r for r in rows}
    assert set(by_pid) == {1, 2}
    assert by_pid[1]['availability_status'] == 'Suspended'
    assert by_pid[1]['_bronze_batch_id'] == 'wsp2-2'
    assert by_pid[2]['availability_status'] == 'Doubtful'
    assert by_pid[2]['reason'] == 'International duty'
    assert by_pid[2]['source_raw_json'] == '{"playerId": 101}'
