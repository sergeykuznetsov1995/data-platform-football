"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_market_value_points.sql`` (#2849)."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_market_value_points'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_removed_value_invariant_dedup_and_try_cast():
    rows_in = [
        # Normal value with older duplicate dropped
        h.stamp_obs(
            {'player_id': '10', 'mv_date': date(2026, 6, 1), 'value_eur': 1_000_000, 'is_value_removed': False, 'club_id': '5'},
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='old',
        ),
        h.stamp_obs(
            {
                'player_id': '10',
                'mv_date': date(2026, 6, 1),
                'value_eur': 1_500_000,
                'is_value_removed': False,
                'mv_raw': '€1.50m',
                'club_id': '5',
            },
            observed_at=h.T2,
            ingested_at=h.T2,
            batch_id='new',
        ),
        # Removed row preserved with value_eur forced to NULL even if dirty Bronze row carried a number
        h.stamp_obs(
            {
                'player_id': '10',
                'mv_date': date(2026, 12, 1),
                'value_eur': 999,
                'is_value_removed': True,
                'mv_raw': '-',
                'club_id': 'bad_club',
                'observation_status': 'explicit_none',
                'status_reason': 'value_removed',
            },
            observed_at=h.T3,
            ingested_at=h.T3,
        ),
        # NULL is_value_removed coerced to False
        h.stamp_obs(
            {'player_id': '11', 'mv_date': date(2026, 7, 1), 'value_eur': 250_000, 'is_value_removed': None},
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # Invalid player_id or NULL mv_date filtered
        h.stamp_obs({'player_id': 'abc', 'mv_date': date(2026, 7, 1), 'value_eur': 100}),
        h.stamp_obs({'player_id': '12', 'mv_date': None, 'value_eur': 100}),
    ]

    rows, _, _ = h.run_transfermarkt_sql(TABLE, {'transfermarkt_market_value_points': rows_in})
    by_key = {(r['player_id'], r['mv_date']): r for r in rows}
    assert set(by_key) == {
        (10, date(2026, 6, 1)),
        (10, date(2026, 12, 1)),
        (11, date(2026, 7, 1)),
    }

    live = by_key[(10, date(2026, 6, 1))]
    assert live['value_eur'] == 1_500_000
    assert live['is_value_removed'] is False
    assert live['club_id'] == 5
    assert live['club_id_raw'] == '5'
    assert live['_bronze_batch_id'] == 'new'

    removed = by_key[(10, date(2026, 12, 1))]
    assert removed['is_value_removed'] is True
    assert removed['value_eur'] is None
    assert removed['club_id'] is None
    assert removed['club_id_raw'] == 'bad_club'
    assert removed['observation_status'] == 'explicit_none'
    assert removed['status_reason'] == 'value_removed'

    assert by_key[(11, date(2026, 7, 1))]['is_value_removed'] is False
