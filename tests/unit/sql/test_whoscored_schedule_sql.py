"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_schedule.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_schedule'


def _row(**over):
    base = h.parsed_schedule_1958270()[0]
    return h.stamp_bronze(
        base,
        gen_col='_scope_batch_id',
        gen_batch_id='wss2-1',
        **over,
    )


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    r_keep_1 = _row(league='WS-1-1', season='2026', game_id=101, _scope_batch_id='wss2-1')
    r_keep_2 = _row(league='ENG-Premier League', season='2526', game_id=102, _scope_batch_id='wss2-2')
    r_drop_season = _row(league='ENG-Premier League', season='2425', game_id=103, _scope_batch_id='wss2-3')
    r_legacy = _row(league='WS-1-1', season='2026', game_id=104, _scope_batch_id=None)

    # Without parens around OR scope, AND _scope_batch_id IS NOT NULL would leak r_legacy!
    or_scope = "(league = 'WS-1-1' AND season IN ('2026')) OR (league = 'ENG-Premier League' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_schedule_current': [r_keep_1, r_keep_2, r_drop_season, r_legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [101, 102]


def test_real_fixture_renames_status_and_try_casts():
    future_row = _row(
        game_id=2001,
        status=1,
        period=0,
        match_is_opta=None,
        home_extratime_score=' 2 ',
        away_extratime_score='bad',
        home_penalty_score='',
        away_penalty_score='5',
        incidents='[{"minute": 10}]',
        bets='{"home": 1.8}',
    )
    played_row = _row(game_id=2002, status=6, match_is_opta=True)

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_schedule_current': [_row(), future_row, played_row]},
    )
    by_id = {r['game_id']: r for r in rows}
    assert set(by_id) == {1958270, 2001, 2002}

    f = by_id[2001]
    assert f['match_status_code'] == 1
    assert f['period_code'] == 0
    assert f['is_detailed_league'] is False
    assert f['match_date'] == date(2026, 7, 20)
    assert f['home_extratime_score'] == 2
    assert f['home_extratime_score_raw'] == ' 2 '
    assert f['away_extratime_score'] is None
    assert f['away_extratime_score_raw'] == 'bad'
    assert f['home_penalty_score'] is None
    assert f['home_penalty_score_raw'] == ''
    assert f['away_penalty_score'] == 5
    assert f['away_penalty_score_raw'] == '5'
    assert f['incidents_json'] == '[{"minute": 10}]'
    assert f['bets_json'] == '{"home": 1.8}'
    assert f['_bronze_batch_id'] == 'wss2-1'

    assert by_id[2002]['is_detailed_league'] is True
    assert by_id[2002]['match_status_code'] == 6


def test_dedup_order_prefers_latest_ingested_and_scope_batch():
    r_old = _row(game_id=3001, home_score=0, _ingested_at=h.T0, _scope_batch_id='wss2-1', _batch_id='b-1')
    r_mid = _row(game_id=3001, home_score=1, _ingested_at=h.T1, _scope_batch_id='wss2-1', _batch_id='b-1')
    r_new = _row(game_id=3001, home_score=2, _ingested_at=h.T1, _scope_batch_id='wss2-2', _batch_id='b-0')

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_schedule_current': [r_old, r_mid, r_new]},
    )
    assert len(rows) == 1
    assert rows[0]['home_score'] == 2
    assert rows[0]['_bronze_batch_id'] == 'wss2-2'
