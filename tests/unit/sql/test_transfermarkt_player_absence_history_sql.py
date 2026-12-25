"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_player_absence_history.sql`` (#2850)."""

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
TABLE = 'transfermarkt_player_absence_history'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_absence_kinds_competition_upper_revisions_and_filters():
    rows_in = [
        # First observation of suspension episode
        h.stamp_obs(
            {
                'player_id': '10',
                'absence_identity': ' abs-susp ',
                'club_id': '5',
                'competition_id': ' ofb ',
                'absence_id': 1,
                'absence_kind': 'suspension',
                'reason_raw': 'Red card suspension',
                'season_id': 2025,
                'season_label': '25/26',
                'since': date(2026, 3, 1),
                'until_date': date(2026, 3, 8),
                'days': 7,
                'duration_days': 8,
                'games_missed': 1,
                'possible_missing_games': 2,
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='old',
        ),
        # Updated revision of same episode
        h.stamp_obs(
            {
                'player_id': '10',
                'absence_identity': 'abs-susp',
                'club_id': '5',
                'competition_id': 'ofb',
                'absence_id': 1,
                'absence_kind': 'suspension',
                'reason_raw': 'Red card suspension',
                'season_id': 2025,
                'season_label': '25/26',
                'since': date(2026, 3, 1),
                'until_date': date(2026, 3, 15),
                'days': 14,
                'duration_days': 15,
                'games_missed': 3,
                'possible_missing_games': 3,
            },
            observed_at=h.T2,
            ingested_at=h.T2,
            batch_id='new',
        ),
        # national_callup with whitespace competition_id -> NULL and non-numeric club_id -> NULL + raw
        h.stamp_obs(
            {
                'player_id': '10',
                'absence_identity': 'abs-nat',
                'club_id': 'not-num',
                'competition_id': '   ',
                'absence_kind': 'national_callup',
                'reason_raw': 'International duty',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # other kind with non-observed_present status preserved
        h.stamp_obs(
            {
                'player_id': '11',
                'absence_identity': 'abs-other',
                'club_id': '7',
                'competition_id': 'gb1',
                'absence_kind': 'other',
                'observation_status': 'observed_absent',
                'status_reason': 'table_empty',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # Filtered invalid rows
        h.stamp_obs({'player_id': 'abc', 'absence_identity': 'x'}, observed_at=h.T1),
        h.stamp_obs({'player_id': '10', 'absence_identity': ''}, observed_at=h.T1),
        h.stamp_obs({'player_id': '10', 'absence_identity': 'y'}, observed_at=None),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE, {'transfermarkt_player_absence_history_observations': rows_in}
    )
    by_key = {(r['player_id'], r['absence_identity']): r for r in rows}
    assert set(by_key) == {
        (10, 'abs-susp'),
        (10, 'abs-nat'),
        (11, 'abs-other'),
    }

    susp = by_key[(10, 'abs-susp')]
    assert susp['competition_id'] == 'OFB'
    assert susp['competition_id_raw'] == 'ofb'
    assert susp['club_id'] == 5
    assert susp['absence_kind'] == 'suspension'
    assert susp['first_observed_at'] == h.T0
    assert susp['observed_at'] == h.T2
    assert susp['games_missed'] == 3
    assert susp['until_date'] == date(2026, 3, 15)
    assert susp['_bronze_batch_id'] == 'new'

    nat = by_key[(10, 'abs-nat')]
    assert nat['absence_kind'] == 'national_callup'
    assert nat['competition_id'] is None
    assert nat['competition_id_raw'] == '   '
    assert nat['club_id'] is None
    assert nat['club_id_raw'] == 'not-num'

    other = by_key[(11, 'abs-other')]
    assert other['absence_kind'] == 'other'
    assert other['competition_id'] == 'GB1'
    assert other['observation_status'] == 'observed_absent'
    assert other['status_reason'] == 'table_empty'
