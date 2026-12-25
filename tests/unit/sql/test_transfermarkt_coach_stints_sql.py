"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_coach_stints.sql`` (#2850)."""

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
TABLE = 'transfermarkt_coach_stints'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_dedup_bigint_raw_and_status_preservation():
    rows_in = [
        # Older observation for stint-1 dropped
        h.stamp_obs(
            {
                'stint_id': ' stint-1 ',
                'coach_id': '1001',
                'club_id': '50',
                'coach_slug': 'pep-guardiola',
                'name': 'Old Name',
                'role': 'Manager',
                'appointed_date': date(2016, 7, 1),
                'left_date': None,
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='old',
        ),
        # Newer observation wins
        h.stamp_obs(
            {
                'stint_id': 'stint-1',
                'coach_id': '1001',
                'club_id': '50',
                'coach_slug': 'pep-guardiola',
                'name': 'Pep Guardiola',
                'role': 'Manager',
                'appointed_date': date(2016, 7, 1),
                'left_date': date(2026, 6, 30),
                'source_url': 'https://tm/coach/1001',
            },
            observed_at=h.T2,
            ingested_at=h.T2,
            batch_id='new',
        ),
        # Same observed_at tiebreak via _ingested_at DESC, _batch_id DESC, source_body_hash DESC
        h.stamp_obs(
            {
                'stint_id': 'stint-2',
                'coach_id': '2002',
                'club_id': 'bad_club',
                'name': 'Tie Lose',
                'role': 'Manager',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
            batch_id='b-1',
            source_body_hash='h-1',
        ),
        h.stamp_obs(
            {
                'stint_id': 'stint-2',
                'coach_id': '2002',
                'club_id': 'bad_club',
                'name': 'Tie Win',
                'role': 'Manager',
                'observation_status': 'not_rendered',
                'status_reason': 'partial_table',
            },
            observed_at=h.T1,
            ingested_at=h.T3,
            batch_id='b-2',
            source_body_hash='h-2',
        ),
        # Nullable observed_at kept
        h.stamp_obs(
            {
                'stint_id': 'stint-3',
                'coach_id': '3003',
                'club_id': None,
                'name': 'No ObsTs',
                'role': 'Manager',
            },
            observed_at=None,
            ingested_at=h.T1,
        ),
        # Non-numeric coach_id and blank/NULL stint_id filtered
        h.stamp_obs({'stint_id': 'stint-bad', 'coach_id': 'abc', 'club_id': '10', 'role': 'Manager'}),
        h.stamp_obs({'stint_id': '   ', 'coach_id': '1001', 'club_id': '10', 'role': 'Manager'}),
        h.stamp_obs({'stint_id': None, 'coach_id': '1001', 'club_id': '10', 'role': 'Manager'}),
    ]

    rows, _, raw_sql = h.run_transfermarkt_sql(TABLE, {'transfermarkt_coach_stints': rows_in})
    assert 'xref_' not in raw_sql.lower()

    by_id = {r['stint_id']: r for r in rows}
    assert set(by_id) == {'stint-1', 'stint-2', 'stint-3'}

    s1 = by_id['stint-1']
    assert s1['coach_id'] == 1001
    assert s1['coach_id_raw'] == '1001'
    assert s1['club_id'] == 50
    assert s1['club_id_raw'] == '50'
    assert s1['coach_name'] == 'Pep Guardiola'
    assert s1['role'] == 'Manager'
    assert s1['left_date'] == date(2026, 6, 30)
    assert s1['_bronze_batch_id'] == 'new'

    s2 = by_id['stint-2']
    assert s2['coach_id'] == 2002
    assert s2['club_id'] is None
    assert s2['club_id_raw'] == 'bad_club'
    assert s2['coach_name'] == 'Tie Win'
    assert s2['observation_status'] == 'not_rendered'
    assert s2['status_reason'] == 'partial_table'
    assert s2['_bronze_batch_id'] == 'b-2'

    s3 = by_id['stint-3']
    assert s3['observed_at'] is None
    assert s3['club_id'] is None
