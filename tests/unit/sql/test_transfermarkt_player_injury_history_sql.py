"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_player_injury_history.sql`` (#2850)."""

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
TABLE = 'transfermarkt_player_injury_history'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_revisioned_first_observed_at_raw_json_and_filters():
    rows_in = [
        # First observation of episode ep-1
        h.stamp_obs(
            {
                'player_id': '42',
                'episode_key': ' ep-1 ',
                'injury': 'Hamstring injury',
                'injury_id': 77,
                'category': 'muscle',
                'season_id': 2025,
                'season_label': '25/26',
                'from_date': date(2026, 2, 1),
                'until_date': None,
                'days': 10,
                'duration_days': 10,
                'games_missed': 2,
                'page_number': 1,
                'affected_clubs_json': '[{"club_id":"10"}]',
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='first',
        ),
        # Updated revision of same episode
        h.stamp_obs(
            {
                'player_id': '42',
                'episode_key': 'ep-1',
                'injury': 'Hamstring injury',
                'injury_id': 77,
                'category': 'muscle',
                'season_id': 2025,
                'season_label': '25/26',
                'from_date': date(2026, 2, 1),
                'until_date': date(2026, 2, 21),
                'days': 20,
                'duration_days': 21,
                'games_missed': 4,
                'page_number': 1,
                'affected_clubs_json': '[{"club_id":"10"},{"club_id":"11"}]',
            },
            observed_at=h.T2,
            ingested_at=h.T2,
            batch_id='stale-t2',
        ),
        # Tiebreak at identical observed_at via _ingested_at DESC
        h.stamp_obs(
            {
                'player_id': '42',
                'episode_key': 'ep-1',
                'injury': 'Hamstring injury',
                'injury_id': 77,
                'category': 'muscle',
                'season_id': 2025,
                'season_label': '25/26',
                'from_date': date(2026, 2, 1),
                'until_date': date(2026, 2, 25),
                'days': 24,
                'duration_days': 25,
                'games_missed': 5,
                'page_number': 1,
                'affected_clubs_json': '[{"club_id":"10"},{"club_id":"12"}]',
            },
            observed_at=h.T2,
            ingested_at=h.T3,
            batch_id='win-t2',
        ),
        # Non-observed_present row preserved
        h.stamp_obs(
            {
                'player_id': '99',
                'episode_key': 'ep-2',
                'injury': None,
                'observation_status': 'explicit_none',
                'status_reason': 'no_injury_rows',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # Filtered invalid rows
        h.stamp_obs({'player_id': 'bad', 'episode_key': 'ep-x'}, observed_at=h.T1),
        h.stamp_obs({'player_id': '42', 'episode_key': '   '}, observed_at=h.T1),
        h.stamp_obs({'player_id': '42', 'episode_key': 'ep-null-ts'}, observed_at=None),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE, {'transfermarkt_player_injury_history_observations': rows_in}
    )
    by_key = {(r['player_id'], r['episode_key']): r for r in rows}
    assert set(by_key) == {(42, 'ep-1'), (99, 'ep-2')}

    ep1 = by_key[(42, 'ep-1')]
    assert ep1['player_id_raw'] == '42'
    assert ep1['first_observed_at'] == h.T0
    assert ep1['observed_at'] == h.T2
    assert ep1['until_date'] == date(2026, 2, 25)
    assert ep1['days'] == 24
    assert ep1['games_missed'] == 5
    assert ep1['affected_clubs_json'] == '[{"club_id":"10"},{"club_id":"12"}]'
    assert ep1['_bronze_batch_id'] == 'win-t2'

    ep2 = by_key[(99, 'ep-2')]
    assert ep2['observation_status'] == 'explicit_none'
    assert ep2['status_reason'] == 'no_injury_rows'
    assert ep2['first_observed_at'] == h.T1
