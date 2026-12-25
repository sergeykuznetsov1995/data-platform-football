"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_squad_memberships.sql`` (#2849)."""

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
TABLE = 'transfermarkt_squad_memberships'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_ofb_join_century_collision_dedup_loans_and_try_cast():
    editions = [
        # Century collision on canonical_season='2627': 1926 vs 2026 -> must pick 2026 without fan-out
        h.stamp_registry(
            {'competition_id': 'A4O', 'edition_id': '1926', 'canonical_season': '2627', 'season_format': 'split_year'}
        ),
        h.stamp_registry(
            {'competition_id': 'a4o', 'edition_id': '2026', 'canonical_season': '2627', 'season_format': 'split_year'}
        ),
        # Lowercase 'ofb' in squad joins uppercase 'OFB' in editions
        h.stamp_registry(
            {'competition_id': 'OFB', 'edition_id': '2025', 'canonical_season': '2526', 'season_format': 'split_year'}
        ),
    ]

    squads = [
        # Duplicate for same natural key: newer observed_at wins
        h.stamp_obs(
            {
                'league': 'ofb',
                'season': '2526',
                'club_id': '170',
                'player_id': '1001',
                'shirt_number': 7,
                'is_captain': False,
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='old',
        ),
        h.stamp_obs(
            {
                'league': 'ofb',
                'season': '2526',
                'club_id': '170',
                'player_id': '1001',
                'club_name': 'Rapid Vienna',
                'player_name': 'Player One',
                'shirt_number': 10,
                'is_captain': True,
                'is_on_loan': True,
                'loan_from_club_id': 'bad_loan_club',
                'loan_from_club_name': 'Parent Club',
                'loan_until': date(2026, 6, 30),
                'signed_from_club_id': '50',
                'signed_from_club_name': 'Seller Club',
                'signed_from_fee_text': '€1.00m',
                'signed_from_fee_eur': 1_000_000,
                'injury_text': 'Hamstring injury',
                'injury_return_date': date(2026, 2, 15),
                'observation_status': 'not_rendered',
                'status_reason': 'partial_row',
            },
            observed_at=h.T2,
            ingested_at=h.T2,
            batch_id='new',
        ),
        # Century-collision row -> exactly 1 output row with edition_id='2026'
        h.stamp_obs(
            {
                'league': 'a4o',
                'season': '2627',
                'club_id': '200',
                'player_id': '2002',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # Non-numeric club_id / player_id filtered out
        h.stamp_obs({'league': 'OFB', 'season': '2526', 'club_id': 'abc', 'player_id': '1003'}),
        h.stamp_obs({'league': 'OFB', 'season': '2526', 'club_id': '170', 'player_id': '10.5'}),
        # Unmatched league/season excluded by INNER JOIN
        h.stamp_obs({'league': 'ZZZ', 'season': '2526', 'club_id': '170', 'player_id': '1004'}),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE,
        {
            'transfermarkt_competition_editions': editions,
            'transfermarkt_squad_memberships': squads,
        },
    )
    assert len(rows) == 2
    by_key = {(r['competition_id'], r['edition_id'], r['club_id'], r['player_id']): r for r in rows}
    assert set(by_key) == {('OFB', '2025', 170, 1001), ('A4O', '2026', 200, 2002)}

    p1 = by_key[('OFB', '2025', 170, 1001)]
    assert p1['competition_id_raw'] == 'ofb'
    assert p1['season_slug'] == '2526'
    assert p1['shirt_number'] == 10
    assert p1['is_captain'] is True
    assert p1['is_on_loan'] is True
    assert p1['loan_from_club_id'] is None
    assert p1['loan_from_club_id_raw'] == 'bad_loan_club'
    assert p1['signed_from_club_id'] == 50
    assert p1['signed_from_club_id_raw'] == '50'
    assert p1['injury_text'] == 'Hamstring injury'
    assert p1['injury_return_date'] == date(2026, 2, 15)
    assert p1['observation_status'] == 'not_rendered'
    assert p1['status_reason'] == 'partial_row'
    assert p1['_bronze_batch_id'] == 'new'
