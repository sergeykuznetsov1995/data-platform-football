"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_match_events.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_match_events'


def _match_event_rows(**over):
    return [
        h.stamp_bronze(r, gen_col='_game_batch_id', gen_batch_id='ws2-1', **over)
        for r in h.parsed_match_1946345().events.rows
    ]


def _offside_rows(**over):
    return [
        h.stamp_bronze(r, gen_col='_game_batch_id', gen_batch_id='ws2-hist', **over)
        for r in h.parsed_historical_offside_events()
    ]


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    e1 = _match_event_rows()[0]
    e2 = _offside_rows()[0]
    drop = dict(e2, season='1617')
    legacy = dict(e1, source_event_id=999, _game_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'FRA-Ligue 1' AND season IN ('1718'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_events_current': [e1, e2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['league'] for r in rows) == ['ENG-Premier League', 'FRA-Ligue 1']


def test_real_events_and_nullable_offside_team_event_id():
    real_events = _match_event_rows()
    offside_events = _offside_rows()

    rows, out_cols, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_events_current': [*real_events, *offside_events]},
    )
    col_names = [c[0] for c in out_cols]
    assert 'source_raw_json' not in col_names
    assert {'period_name', 'event_minute', 'event_second', 'event_type', 'qualifiers_json', 'satisfied_events_types_json'} <= set(col_names)

    assert len(rows) == len(real_events) + len(offside_events)
    offside_given = [
        r for r in rows
        if r['game_id'] == 1191031 and r['event_type'] == 'OffsideGiven'
    ]
    assert len(offside_given) == 2
    assert all(r['team_event_id'] is None for r in offside_given)
    assert all(r['source_event_id'] is not None for r in offside_given)
