"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_player_observations.sql`` (#2849)."""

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
TABLE = 'transfermarkt_player_observations'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_lag_compression_preserves_a_b_a_and_null_and_status_transitions():
    editions = [
        # Century collision check: 1926 vs 2026 -> must choose 2026 with zero fan-out
        h.stamp_registry(
            {'competition_id': 'OFB', 'edition_id': '1926', 'canonical_season': '2627', 'season_format': 'split_year'}
        ),
        h.stamp_registry(
            {'competition_id': 'OFB', 'edition_id': '2026', 'canonical_season': '2627', 'season_format': 'split_year'}
        ),
    ]

    def attr(ts, mv, *, ing=None, batch='b', status='observed_present', reason=None):
        return h.stamp_obs(
            {
                'league': 'ofb',
                'season': '2627',
                'club_id': '10',
                'player_id': '101',
                'player_name': 'Ada',
                'market_value_eur': mv,
                'position': 'Midfielder',
                'dob': date(2000, 1, 1),
                'observation_status': status,
                'status_reason': reason,
            },
            observed_at=ts,
            ingested_at=ing or ts,
            batch_id=batch,
        )

    def cont(ts, until, *, c_status='ok', obs_status='observed_present', reason=None, batch='c'):
        return h.stamp_obs(
            {
                'league': 'OFB',
                'season': '2627',
                'club_id': '10',
                'player_id': '101',
                'contract_until': until,
                'contract_status': c_status,
                'observation_status': obs_status,
                'status_reason': reason,
            },
            observed_at=ts,
            ingested_at=ts,
            batch_id=batch,
        )

    attrs = [
        # T0 duplicate at same observed_at: newer _ingested_at wins (100, not 999)
        attr(h.T0, 999, ing=h.T0, batch='stale_t0'),
        attr(h.T0, 100, ing=h.T1, batch='win_t0'),
        # T1 same state A
        attr(h.T1, 100, batch='a2'),
        # T2 state B (market value changed)
        attr(h.T2, 200, batch='b1'),
        # T3 return to state A
        attr(h.T3, 100, batch='a3'),
        # T4 same state A
        attr(h.T4, 100, batch='a4'),
        # Non-numeric club_id filtered
        h.stamp_obs({'league': 'OFB', 'season': '2627', 'club_id': 'bad', 'player_id': '101'}, observed_at=h.T0),
    ]
    contracts = [
        cont(h.T0, date(2028, 6, 30)),
        cont(h.T1, date(2028, 6, 30)),
        cont(h.T2, date(2028, 6, 30)),
        cont(h.T3, date(2028, 6, 30)),
        cont(h.T4, date(2028, 6, 30)),
    ]

    # Second player tests NULL <-> value and contract_status / observation_status changes
    attrs += [
        h.stamp_obs(
            {'league': 'OFB', 'season': '2627', 'club_id': '10', 'player_id': '202', 'market_value_eur': 500},
            observed_at=h.T0,
            ingested_at=h.T0,
        ),
        h.stamp_obs(
            {'league': 'OFB', 'season': '2627', 'club_id': '10', 'player_id': '202', 'market_value_eur': 500},
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        h.stamp_obs(
            {
                'league': 'OFB',
                'season': '2627',
                'club_id': '10',
                'player_id': '202',
                'market_value_eur': 500,
                'observation_status': 'not_rendered',
                'status_reason': 'hidden_row',
            },
            observed_at=h.T2,
            ingested_at=h.T2,
        ),
    ]
    contracts += [
        # T0 missing contract row -> NULL; T1 contract appears -> new state!
        h.stamp_obs(
            {
                'league': 'OFB',
                'season': '2627',
                'club_id': '10',
                'player_id': '202',
                'contract_until': date(2029, 6, 30),
                'contract_status': 'ok',
                'observation_status': 'observed_present',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        h.stamp_obs(
            {
                'league': 'OFB',
                'season': '2627',
                'club_id': '10',
                'player_id': '202',
                'contract_until': date(2029, 6, 30),
                'contract_status': 'not_rendered',
                'observation_status': 'explicit_none',
                'status_reason': 'contract_missing',
            },
            observed_at=h.T2,
            ingested_at=h.T2,
        ),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE,
        {
            'transfermarkt_competition_editions': editions,
            'transfermarkt_player_attribute_observations': attrs,
            'transfermarkt_player_contract_observations': contracts,
        },
    )

    p101 = sorted([r for r in rows if r['player_id'] == 101], key=lambda r: r['first_observed_at'])
    assert len(p101) == 3
    assert all(r['competition_id'] == 'OFB' and r['edition_id'] == '2026' for r in p101)
    assert [(r['market_value_eur'], r['first_observed_at'], r['last_observed_at'], r['observation_count']) for r in p101] == [
        (100, h.T0, h.T1, 2),
        (200, h.T2, h.T2, 1),
        (100, h.T3, h.T4, 2),
    ]
    assert [r['_bronze_batch_id'] for r in p101] == ['a2', 'b1', 'a4']

    p202 = sorted([r for r in rows if r['player_id'] == 202], key=lambda r: r['first_observed_at'])
    assert len(p202) == 3
    assert p202[0]['contract_until'] is None
    assert p202[0]['contract_status'] is None
    assert p202[1]['contract_until'] == date(2029, 6, 30)
    assert p202[1]['contract_status'] == 'ok'
    assert p202[2]['observation_status'] == 'not_rendered'
    assert p202[2]['status_reason'] == 'hidden_row'
    assert p202[2]['contract_status'] == 'not_rendered'
    assert p202[2]['contract_observation_status'] == 'explicit_none'
    assert p202[2]['contract_status_reason'] == 'contract_missing'
