"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_match_substitutions.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_match_substitutions'


def _rows(**over):
    return [
        h.stamp_bronze(r, gen_col='_game_batch_id', gen_batch_id='ws2-1', **over)
        for r in h.parsed_match_1946345().substitutions.rows
    ]


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    base = _rows()[0]
    keep_1 = base
    keep_2 = dict(base, league='DEU-Bundesliga', season='2526', game_id=2)
    drop = dict(base, league='DEU-Bundesliga', season='2425', game_id=3)
    legacy = dict(base, game_id=4, _game_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'DEU-Bundesliga' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_substitutions_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [2, 1946345]


def test_action_filtering_and_real_fixture_dedup():
    real_rows = _rows()
    bad_empty = dict(real_rows[0], action='')
    bad_null = dict(real_rows[0], action=None)
    dup_newer = dict(real_rows[0], related_player_id=999999, _ingested_at=h.T1, _game_batch_id='ws2-2')

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_substitutions_current': [*real_rows, bad_empty, bad_null, dup_newer]},
    )
    assert len(rows) == len(real_rows)
    target = next(
        r for r in rows
        if r['player_id'] == dup_newer['player_id']
        and r['expanded_minute'] == dup_newer['expanded_minute']
        and r['action'] == dup_newer['action']
    )
    assert target['related_player_id'] == 999999
    assert target['_bronze_batch_id'] == 'ws2-2'
