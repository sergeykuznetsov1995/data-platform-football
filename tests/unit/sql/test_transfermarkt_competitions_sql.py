"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_competitions.sql`` (#2849)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_competitions'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_upper_normalization_dedup_order_and_excluded_status():
    rows_in = [
        # ofb / OFB / ' ofb ' collapse to one row; newest discovered_at wins
        h.stamp_registry(
            {'competition_id': 'ofb', 'name': 'Old Lower', 'classification_status': 'eligible'},
            discovered_at=h.T0,
            ingested_at=h.T0,
            batch_id='b1',
        ),
        h.stamp_registry(
            {'competition_id': ' ofb ', 'name': 'Newer Trimmed', 'classification_status': 'eligible'},
            discovered_at=h.T2,
            ingested_at=h.T1,
            batch_id='b2',
        ),
        h.stamp_registry(
            {'competition_id': 'OFB', 'name': 'Same Discovered Older Ingest', 'classification_status': 'eligible'},
            discovered_at=h.T2,
            ingested_at=h.T0,
            batch_id='b3',
        ),
        # Tiebreak on _batch_id and source_body_hash when discovered_at & _ingested_at match
        h.stamp_registry(
            {'competition_id': 'gb1', 'name': 'Older Hash', 'classification_status': 'eligible'},
            discovered_at=h.T1,
            ingested_at=h.T1,
            batch_id='b9',
            source_body_hash='aaa',
        ),
        h.stamp_registry(
            {'competition_id': 'GB1', 'name': 'Winner Hash', 'classification_status': 'eligible'},
            discovered_at=h.T1,
            ingested_at=h.T1,
            batch_id='b9',
            source_body_hash='zzz',
        ),
        # Excluded status is preserved without business filtering
        h.stamp_registry(
            {'competition_id': 'u19', 'name': 'Youth Cup', 'classification_status': 'excluded', 'active': False},
            discovered_at=h.T0,
            ingested_at=h.T0,
        ),
        # NULL and blank competition_id filtered out
        h.stamp_registry({'competition_id': None, 'name': 'Null'}),
        h.stamp_registry({'competition_id': '   ', 'name': 'Blank'}),
    ]

    rows, _, _ = h.run_transfermarkt_sql(TABLE, {'transfermarkt_competitions': rows_in})
    by_id = {r['competition_id']: r for r in rows}
    assert set(by_id) == {'OFB', 'GB1', 'U19'}

    ofb = by_id['OFB']
    assert ofb['competition_id_raw'] == ' ofb '
    assert ofb['name'] == 'Newer Trimmed'
    assert ofb['_bronze_batch_id'] == 'b2'
    assert ofb['_bronze_raw_capture_id'] is None
    assert ofb['_bronze_source_capture_id'] is None

    assert by_id['GB1']['name'] == 'Winner Hash'
    assert by_id['U19']['classification_status'] == 'excluded'
    assert by_id['U19']['active'] is False
