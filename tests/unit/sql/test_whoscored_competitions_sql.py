"""Offline DuckDB/sqlglot tests for silver.whoscored_competitions (#2863)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _whoscored_silver_c3_sql import (  # noqa: E402
    T0,
    T1,
    T2,
    assert_contract_and_charter,
    run_whoscored_sql,
)

TABLE = 'whoscored_competitions'
SOURCE = 'whoscored_competitions_current'


def _row(**overrides):
    base = {
        'competition_id': 'WS-252-2',
        'region_id': 252,
        'region_name': 'England',
        'region_code': 'gb-eng',
        'region_flag': 'england',
        'tournament_id': 2,
        'tournament_name': 'Premier League',
        'tournament_url': '/Regions/252/Tournaments/2/England-Premier-League',
        'sort_order': 1,
        'source_sex': 1,
        'eligibility': 'eligible',
        'classification_reason': 'top_league',
        'classifier_version': 'v2',
        'override_version': 'o1',
        'source_raw_json': '{"id":2}',
        '_catalog_batch_id': 'wsc2-001',
        '_batch_id': 'b-001',
        '_ingested_at': T1,
        '_source': 'whoscored',
    }
    base.update(overrides)
    return base


@pytest.mark.unit
def test_contract_and_charter():
    assert_contract_and_charter(TABLE)


@pytest.mark.unit
def test_filters_legacy_and_invalid_keys_and_dedups_with_tiebreakers():
    rows = [
        # Legacy row (excluded)
        _row(competition_id='WS-LEGACY', _catalog_batch_id=None, _batch_id='legacy-1'),
        # Null / empty NK (excluded)
        _row(competition_id=None),
        _row(competition_id=''),
        # Older ingested_at for WS-252-2 (loses)
        _row(tournament_name='Old Name', _ingested_at=T0, _catalog_batch_id='wsc2-999', _batch_id='b-999'),
        # Same ingested_at, lower _catalog_batch_id (loses)
        _row(tournament_name='Lower Cat Batch', _ingested_at=T2, _catalog_batch_id='wsc2-010', _batch_id='b-999'),
        # Same ingested_at & _catalog_batch_id, lower _batch_id (loses)
        _row(tournament_name='Lower Batch', _ingested_at=T2, _catalog_batch_id='wsc2-020', _batch_id='b-001'),
        # Winner
        _row(tournament_name='Premier League Final', _ingested_at=T2, _catalog_batch_id='wsc2-020', _batch_id='b-002'),
        # Second competition
        _row(competition_id='WS-206-4', region_id=206, region_name='Spain', tournament_id=4, tournament_name='LaLiga'),
    ]

    out, _, _ = run_whoscored_sql(TABLE, {SOURCE: rows})
    by_id = {r['competition_id']: r for r in out}

    assert set(by_id) == {'WS-252-2', 'WS-206-4'}
    winner = by_id['WS-252-2']
    assert winner['tournament_name'] == 'Premier League Final'
    assert winner['_bronze_batch_id'] == 'wsc2-020'
    assert winner['_bronze_ingested_at'] == T2
    assert winner['_bronze_payload_sha256'] is None
    assert winner['_bronze_parser_version'] is None
    assert winner['source_raw_json'] == '{"id":2}'
