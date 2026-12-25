"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_match_formations.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_match_formations'


def _rows(**over):
    return [
        h.stamp_bronze(r, gen_col='_game_batch_id', gen_batch_id='ws2-1', **over)
        for r in h.parsed_match_1946345().formations.rows
    ]


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    base = _rows()
    keep_1 = base[0]
    keep_2 = dict(base[0], league='ESP-LaLiga', season='2526', game_id=2)
    drop = dict(base[0], league='ESP-LaLiga', season='2425', game_id=3)
    legacy = dict(base[0], game_id=4, _game_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'ESP-LaLiga' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_formations_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [2, 1946345]


def test_real_fixture_json_arrays_and_dedup():
    real_rows = _rows()
    dup_newer = dict(real_rows[0], formation_name='4-2-3-1', _ingested_at=h.T1, _game_batch_id='ws2-2')
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_formations_current': [*real_rows, dup_newer]},
    )
    assert len(rows) == len(real_rows)
    target = next(
        r for r in rows
        if r['team_id'] == dup_newer['team_id'] and r['formation_index'] == dup_newer['formation_index']
    )
    assert target['formation_name'] == '4-2-3-1'
    assert target['player_ids_json'] is not None
    assert target['formation_slots_json'] is not None
    assert target['formation_positions_json'] is not None
    assert target['jersey_numbers_json'] is not None
    assert target['_bronze_batch_id'] == 'ws2-2'
