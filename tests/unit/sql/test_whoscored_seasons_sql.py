"""Offline DuckDB/sqlglot tests for silver.whoscored_seasons (#2863)."""

from __future__ import annotations

import sys
from datetime import date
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

TABLE = 'whoscored_seasons'
SOURCE = 'whoscored_seasons_current'


def _row(**overrides):
    base = {
        'competition_id': 'WS-252-2',
        'source_season_id': 10316,
        'season_id': '2526',
        'region_id': 252,
        'tournament_id': 2,
        'source_label': '2025/2026',
        'season_format': 'split_year',
        'source_url': '/Regions/252/Tournaments/2/Seasons/10316',
        'start': date(2025, 8, 15),
        'end': date(2026, 5, 24),
        'source_selected': True,
        'is_active': True,
        'eligibility': 'eligible',
        'classification_reason': 'active',
        'source_raw_json': '{"seasonId":10316}',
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
def test_reserved_dates_legacy_filter_and_dedup():
    rows = [
        _row(source_season_id=100, _catalog_batch_id=None),
        _row(competition_id=None, source_season_id=101),
        _row(competition_id='', source_season_id=102),
        _row(competition_id='WS-252-2', source_season_id=None),
        # Older timestamp loses
        _row(source_label='Old Label', _ingested_at=T0, _catalog_batch_id='wsc2-999'),
        # Tie on timestamp, catalog_batch_id breaks tie
        _row(source_label='Lower Cat', _ingested_at=T2, _catalog_batch_id='wsc2-005', _batch_id='b-999'),
        # Tie on timestamp & catalog_batch_id, _batch_id breaks tie
        _row(source_label='Lower Batch', _ingested_at=T2, _catalog_batch_id='wsc2-009', _batch_id='b-001'),
        _row(
            source_label='2025/2026 Final',
            _ingested_at=T2,
            _catalog_batch_id='wsc2-009',
            _batch_id='b-002',
        ),
        # Distinct source_season_id in same competition kept
        _row(source_season_id=9618, season_id='2425', source_label='2024/2025', is_active=False),
    ]

    out, _, _ = run_whoscored_sql(TABLE, {SOURCE: rows})
    by_key = {(r['competition_id'], r['source_season_id']): r for r in out}

    assert set(by_key) == {('WS-252-2', 10316), ('WS-252-2', 9618)}
    winner = by_key[('WS-252-2', 10316)]
    assert winner['source_label'] == '2025/2026 Final'
    assert winner['season_start_date'] == date(2025, 8, 15)
    assert winner['season_end_date'] == date(2026, 5, 24)
    assert winner['_bronze_batch_id'] == 'wsc2-009'
    assert winner['_bronze_ingested_at'] == T2
    assert winner['_bronze_payload_sha256'] is None
    assert winner['_bronze_parser_version'] is None
