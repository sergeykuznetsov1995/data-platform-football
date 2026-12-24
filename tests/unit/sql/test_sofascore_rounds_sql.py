"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_rounds.sql`` (#2829)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if str(_HERE.parents[2]) not in sys.path:
    sys.path.insert(0, str(_HERE.parents[2]))

import _sofascore_silver_sql as h  # noqa: E402
from scrapers.sofascore.season_fields import parse_rounds  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_rounds'


def test_contract_charter_and_composite_round_id():
    h.assert_contract_and_charter(TABLE)

    payload_std = h.load_fixture_json('sofascore_season_76986_rounds.json')
    payload_cup = h.load_fixture_json('sofascore_season_89063_rounds.json')

    parsed_std = parse_rounds(payload_std, source_tournament_id='17', source_season_id='76986')
    parsed_cup = parse_rounds(payload_cup, source_tournament_id='16', source_season_id='89063')

    bronze_rows = [
        h.stamp_bronze(r, season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986')
        for r in parsed_std
    ] + [
        h.stamp_bronze(r, season='2025/26', league='SS-16', source_tournament_id='16', source_season_id='89063')
        for r in parsed_cup
    ]
    # Add explicit prefix:round composite key + duplicate with newer timestamp.
    composite_old = h.stamp_bronze(
        {'round_id': 'qualification:1', 'round': 1, 'name': 'Qual Round 1', 'slug': 'qual-1', 'prefix': 'qualification', 'is_current': False},
        season='2526', league='SS-7', source_tournament_id='7', source_season_id='76999',
        ingested_at=h.T0, batch_id='b1',
    )
    composite_new = h.stamp_bronze(
        {'round_id': 'qualification:1', 'round': 1, 'name': 'Qualification Round 1', 'slug': 'qual-1', 'prefix': 'qualification', 'is_current': True},
        season='2526', league='SS-7', source_tournament_id='7', source_season_id='76999',
        ingested_at=h.T1, batch_id='b2',
    )
    bronze_rows.extend([composite_old, composite_new])

    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_rounds': bronze_rows})
    by_key = {(r['source_tournament_id'], r['source_season_id'], r['round_id']): r for r in rows}

    assert ('7', '76999', 'qualification:1') in by_key
    comp = by_key[('7', '76999', 'qualification:1')]
    assert comp['name'] == 'Qualification Round 1'
    assert comp['prefix'] == 'qualification'
    assert comp['round_number'] == 1
    assert comp['is_current'] is True
    assert comp['_bronze_batch_id'] == 'b2'

    r3 = by_key[('17', '76986', '3')]
    assert r3['is_current'] is True
    assert r3['season_slug'] == '2526'
    assert r3['context_origin'] == 'source'

    cup_27_id = next(r['round_id'] for r in parsed_cup if r['round'] == 27)
    qf = by_key[('16', '89063', cup_27_id)]
    assert qf['round_number'] == 27
    assert qf['season_slug'] == '2526'
    assert qf['is_current'] is True
