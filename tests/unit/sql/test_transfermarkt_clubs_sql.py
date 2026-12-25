"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_clubs.sql`` (#2849)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_clubs'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_union_universe_priority_name_fallback_and_try_cast():
    profiles = [
        # Club 11: profile wins over squad/transfer/coach even if older
        h.stamp_obs(
            {
                'club_id': '11',
                'name': 'Arsenal FC',
                'short_name': 'Arsenal',
                'country_id': '189',
                'is_national_team': False,
                'observation_status': 'explicit_none',
                'status_reason': 'no_colors',
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='p1',
        ),
        # Club 12: profile with NULL name falls back to squad.club_name; bad country_id -> NULL + raw
        h.stamp_obs(
            {
                'club_id': '12',
                'name': None,
                'country_id': 'not_a_number',
                'short_name': 'FallbackClub',
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='p2',
        ),
        # Non-numeric club_id filtered out
        h.stamp_obs({'club_id': '12.5', 'name': 'Float ID'}),
    ]

    squads = [
        h.stamp_obs({'club_id': '11', 'club_name': 'Arsenal Squad'}, observed_at=h.T3, ingested_at=h.T3),
        h.stamp_obs({'club_id': '12', 'club_name': 'Club 12 From Squad'}, observed_at=h.T1, ingested_at=h.T1),
        # Club 20: only in squad & newer coach_stints -> coach_stints may win timestamp, name still from squad
        h.stamp_obs({'club_id': '20', 'club_name': 'Club 20 Squad Name'}, observed_at=h.T1, ingested_at=h.T1),
        h.stamp_obs({'club_id': 'abc', 'club_name': 'Bad Squad'}),
    ]

    transfers = [
        # Club 30: only as from_club_id
        h.stamp_obs(
            {'from_club_id': '30', 'from_club_name': 'From FC', 'to_club_id': '31', 'to_club_name': 'To FC'},
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
        # Special non-numeric endpoint ignored
        h.stamp_obs(
            {'from_club_id': 'retired', 'from_club_name': 'Retired', 'to_club_id': None, 'to_club_name': 'Without Club'},
            observed_at=h.T1,
            ingested_at=h.T1,
        ),
    ]

    coaches = [
        # Club 20 newer coach stint must NOT leak coach name into club name
        h.stamp_obs({'club_id': '20', 'name': 'Coach Name Leak'}, observed_at=h.T5, ingested_at=h.T5),
        # Club 40 exists only in coach_stints -> name stays NULL
        h.stamp_obs({'club_id': '40', 'name': 'Some Manager'}, observed_at=h.T2, ingested_at=h.T2),
        h.stamp_obs({'club_id': 'bad', 'name': 'Bad Club'}),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE,
        {
            'transfermarkt_club_profile_observations': profiles,
            'transfermarkt_squad_memberships': squads,
            'transfermarkt_transfer_events': transfers,
            'transfermarkt_coach_stints': coaches,
        },
    )
    by_id = {r['club_id']: r for r in rows}
    assert set(by_id) == {11, 12, 20, 30, 31, 40}

    c11 = by_id[11]
    assert c11['has_club_profile'] is True
    assert c11['club_origin'] == 'club_profile'
    assert c11['name'] == 'Arsenal FC'
    assert c11['country_id'] == 189
    assert c11['country_id_raw'] == '189'
    assert c11['observation_status'] == 'explicit_none'
    assert c11['status_reason'] == 'no_colors'

    c12 = by_id[12]
    assert c12['has_club_profile'] is True
    assert c12['name'] == 'Club 12 From Squad'
    assert c12['country_id'] is None
    assert c12['country_id_raw'] == 'not_a_number'

    c20 = by_id[20]
    assert c20['has_club_profile'] is False
    assert c20['club_origin'] == 'coach_stints'
    assert c20['name'] == 'Club 20 Squad Name'

    assert by_id[30]['club_origin'] == 'transfer_events'
    assert by_id[30]['name'] == 'From FC'
    assert by_id[31]['club_origin'] == 'transfer_events'
    assert by_id[31]['name'] == 'To FC'

    c40 = by_id[40]
    assert c40['has_club_profile'] is False
    assert c40['club_origin'] == 'coach_stints'
    assert c40['name'] is None
