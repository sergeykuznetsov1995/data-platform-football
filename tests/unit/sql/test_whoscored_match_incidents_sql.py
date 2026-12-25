"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_match_incidents.sql.j2`` (#2862)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_match_incidents'


def _row(**over):
    base = {
        'league': 'ENG-Premier League',
        'season': '2526',
        'game_id': 1946345,
        'source_ordinal': 0,
        'entity_key': 'inc:1946345:0',
        'game': 'Arsenal-Chelsea',
        'stage_id': 24533,
        'stage': 'Premier League',
        'match_is_opta': True,
        'source_path': 'incidents[0]',
        'source_incident_id': '12345',
        'incident_type': None,
        'incident_subtype': None,
        'minute': 42,
        'expanded_minute': 42,
        'period': None,
        'field': None,
        'team_id': None,
        'team': 'Arsenal',
        'player_id': 10,
        'player': 'Saka',
        'participating_player_id': 20,
        'participating_player': 'Odegaard',
        'source_raw_json': json.dumps({'type': 1, 'subType': 16, 'period': 1, 'field': 1}),
    }
    return h.stamp_bronze(base, gen_col='_scope_batch_id', gen_batch_id='wss2-1', **over)


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    keep_1 = _row(league='ENG-Premier League', season='2526', game_id=1)
    keep_2 = _row(league='ESP-LaLiga', season='2526', game_id=2)
    drop = _row(league='ESP-LaLiga', season='2425', game_id=3)
    legacy = _row(league='ENG-Premier League', season='2526', game_id=4, _scope_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'ESP-LaLiga' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_match_incidents_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [1, 2]


def test_json_extraction_priority_malformed_and_non_numeric():
    r_json = _row(game_id=10)
    r_priority = _row(
        game_id=20,
        incident_type=' 2 ',
        incident_subtype='  ',
        period='2',
        field='goal',
        source_raw_json=json.dumps({'type': 99, 'subType': 17, 'period': 9, 'field': 0}),
    )
    r_bad_json = _row(game_id=30, source_raw_json='{broken json')

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_match_incidents_current': [r_json, r_priority, r_bad_json]},
    )
    by_id = {r['game_id']: r for r in rows}

    i10 = by_id[10]
    assert (i10['incident_type'], i10['incident_type_code']) == ('1', 1)
    assert (i10['incident_subtype'], i10['incident_subtype_code']) == ('16', 16)
    assert (i10['incident_period'], i10['period_code']) == ('1', 1)
    assert (i10['incident_field'], i10['field_code']) == ('1', 1)
    assert i10['team_id'] is None
    assert i10['source_raw_json'] is not None

    i20 = by_id[20]
    # Non-empty Bronze column wins over JSON; whitespace falls back to JSON; non-numeric keeps text & NULL code
    assert (i20['incident_type'], i20['incident_type_code']) == ('2', 2)
    assert (i20['incident_subtype'], i20['incident_subtype_code']) == ('17', 17)
    assert (i20['incident_period'], i20['period_code']) == ('2', 2)
    assert (i20['incident_field'], i20['field_code']) == ('goal', None)

    i30 = by_id[30]
    assert (i30['incident_type'], i30['incident_type_code'], i30['incident_subtype'], i30['period_code'], i30['field_code']) == (
        None, None, None, None, None
    )
    assert i30['source_raw_json'] == '{broken json'
