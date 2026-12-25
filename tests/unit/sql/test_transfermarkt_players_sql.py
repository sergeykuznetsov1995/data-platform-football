"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_players.sql`` (#2849)."""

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
TABLE = 'transfermarkt_players'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_selects_latest_by_edition_end_date_not_lexicographic_season():
    editions = [
        # split_year '2526' ends 2026-06-30; single_year '2026' ends 2026-12-31.
        # Lexicographically '2526' > '2026', so MAX(season) would pick the WRONG edition!
        h.stamp_registry(
            {'competition_id': 'GB1', 'edition_id': '2025', 'canonical_season': '2526', 'season_format': 'split_year'}
        ),
        h.stamp_registry(
            {'competition_id': 'BRA1', 'edition_id': '2026', 'canonical_season': '2026', 'season_format': 'single_year'}
        ),
        # split_year '2627' ends 2027-06-30 (newer than single_year '2026')
        h.stamp_registry(
            {'competition_id': 'GB1', 'edition_id': '2026', 'canonical_season': '2627', 'season_format': 'split_year'}
        ),
        # Century collision on '2627': 1926 vs 2026 -> must choose 2026 with zero fan-out
        h.stamp_registry(
            {'competition_id': 'GB1', 'edition_id': '1926', 'canonical_season': '2627', 'season_format': 'split_year'}
        ),
    ]

    attrs = [
        # Player 1: '2526' (2026-06-30) has NEWER observed_at, '2026' (2026-12-31) has later edition_end_date -> MUST pick '2026'
        h.stamp_obs(
            {'league': 'gb1', 'season': '2526', 'club_id': '11', 'player_id': '1', 'player_name': 'Wrong Split', 'market_value_eur': 10},
            observed_at=h.T5,
            ingested_at=h.T5,
        ),
        h.stamp_obs(
            {'league': 'bra1', 'season': '2026', 'club_id': '22', 'player_id': '1', 'player_name': 'Right Single', 'market_value_eur': 20},
            observed_at=h.T0,
            ingested_at=h.T0,
        ),
        # Player 2: '2026' (2026-12-31) vs '2627' (2027-06-30) -> MUST pick '2627' edition_id='2026'
        h.stamp_obs(
            {'league': 'BRA1', 'season': '2026', 'club_id': '22', 'player_id': '2', 'player_name': 'Old'},
            observed_at=h.T3,
            ingested_at=h.T3,
        ),
        h.stamp_obs(
            {'league': 'gb1', 'season': '2627', 'club_id': '33', 'player_id': '2', 'player_name': 'New 2627'},
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # Player 3: non-numeric club_id and non-observed_present status MUST survive
        h.stamp_obs(
            {
                'league': 'gb1',
                'season': '2627',
                'club_id': 'unknown_club',
                'player_id': '3',
                'player_name': 'No Club ID',
                'observation_status': 'not_rendered',
                'status_reason': 'club_link_missing',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # Non-numeric player_id filtered out
        h.stamp_obs({'league': 'GB1', 'season': '2627', 'club_id': '11', 'player_id': 'bad_pid'}),
    ]

    contracts = [
        h.stamp_obs(
            {
                'league': 'BRA1',
                'season': '2026',
                'club_id': '22',
                'player_id': '1',
                'contract_until': date(2028, 12, 31),
                'contract_status': 'ok',
            },
            observed_at=h.T0,
            ingested_at=h.T0,
        ),
        h.stamp_obs(
            {
                'league': 'gb1',
                'season': '2627',
                'club_id': 'unknown_club',
                'player_id': '3',
                'contract_until': None,
                'contract_status': 'not_rendered',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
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
    by_id = {r['player_id']: r for r in rows}
    assert set(by_id) == {1, 2, 3}

    p1 = by_id[1]
    assert p1['player_name'] == 'Right Single'
    assert p1['latest_competition_id'] == 'BRA1'
    assert p1['latest_edition_id'] == '2026'
    assert p1['latest_season_slug'] == '2026'
    assert p1['latest_edition_end_date'] == date(2026, 12, 31)
    assert p1['contract_until'] == date(2028, 12, 31)
    assert p1['contract_status'] == 'ok'

    p2 = by_id[2]
    assert p2['player_name'] == 'New 2627'
    assert p2['latest_edition_id'] == '2026'
    assert p2['latest_edition_end_date'] == date(2027, 6, 30)

    p3 = by_id[3]
    assert p3['latest_club_id'] is None
    assert p3['latest_club_id_raw'] == 'unknown_club'
    assert p3['observation_status'] == 'not_rendered'
    assert p3['status_reason'] == 'club_link_missing'
    assert p3['contract_status'] == 'not_rendered'
