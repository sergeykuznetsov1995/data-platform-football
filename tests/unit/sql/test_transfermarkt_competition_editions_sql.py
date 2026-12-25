"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_competition_editions.sql`` (#2849)."""

from __future__ import annotations

import sys
from datetime import date, datetime
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_competition_editions'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_edition_end_date_reserved_current_and_dedup():
    rows_in = [
        # split_year with NULL end_date -> (edition_id + 1)-06-30; ofb -> OFB; older dup dropped
        h.stamp_registry(
            {
                'competition_id': 'ofb',
                'edition_id': '2025',
                'canonical_season': '2526',
                'season_format': 'split_year',
                'start_date': datetime(2025, 7, 1, 0, 0, 0),
                'end_date': None,
                'current': False,
            },
            discovered_at=h.T0,
            ingested_at=h.T0,
            batch_id='b1',
        ),
        h.stamp_registry(
            {
                'competition_id': 'OFB',
                'edition_id': '2025',
                'canonical_season': '2526',
                'season_format': 'split_year',
                'start_date': datetime(2025, 7, 25, 0, 0, 0),
                'end_date': None,
                'current': True,
            },
            discovered_at=h.T2,
            ingested_at=h.T2,
            batch_id='b2',
        ),
        # single_year with NULL end_date -> edition_id-12-31
        h.stamp_registry(
            {
                'competition_id': 'bra1',
                'edition_id': '2026',
                'canonical_season': '2026',
                'season_format': 'single_year',
                'start_date': None,
                'end_date': None,
                'current': True,
            }
        ),
        # Explicit end_date overrides formula and casts TIMESTAMP -> DATE
        h.stamp_registry(
            {
                'competition_id': 'wc',
                'edition_id': '2026',
                'canonical_season': '2026',
                'season_format': 'single_year',
                'start_date': datetime(2026, 6, 11, 0, 0, 0),
                'end_date': datetime(2026, 7, 19, 20, 0, 0),
                'current': False,
            }
        ),
        # Non-numeric edition_id without end_date cannot derive edition_end_date -> filtered
        h.stamp_registry(
            {
                'competition_id': 'bad',
                'edition_id': 'unknown',
                'canonical_season': '2026',
                'season_format': 'split_year',
                'end_date': None,
            }
        ),
        # Blank canonical_season -> filtered
        h.stamp_registry(
            {
                'competition_id': 'gb1',
                'edition_id': '2026',
                'canonical_season': ' ',
                'season_format': 'split_year',
            }
        ),
    ]

    rows, _, _ = h.run_transfermarkt_sql(TABLE, {'transfermarkt_competition_editions': rows_in})
    by_key = {(r['competition_id'], r['edition_id']): r for r in rows}
    assert set(by_key) == {('OFB', '2025'), ('BRA1', '2026'), ('WC', '2026')}

    ofb = by_key[('OFB', '2025')]
    assert ofb['competition_id_raw'] == 'OFB'
    assert ofb['season_slug'] == '2526'
    assert ofb['start_date'] == date(2025, 7, 25)
    assert ofb['end_date'] is None
    assert ofb['edition_end_date'] == date(2026, 6, 30)
    assert ofb['is_current'] is True
    assert ofb['_bronze_raw_capture_id'] is None
    assert ofb['_bronze_source_capture_id'] is None

    assert by_key[('BRA1', '2026')]['edition_end_date'] == date(2026, 12, 31)
    assert by_key[('WC', '2026')]['edition_end_date'] == date(2026, 7, 19)
