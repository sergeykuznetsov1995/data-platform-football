"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_club_staff.sql`` (#2850)."""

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
TABLE = 'transfermarkt_club_staff'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_lag_compression_preserves_a_b_a_null_appointed_date_and_sections():
    def obs(
        ts,
        *,
        club_id='10',
        person_id='200',
        section='Coaching Staff',
        role='Assistant Manager',
        slug='alex-smith',
        name='Alex Smith',
        appointed=date(2024, 7, 1),
        observed_day=None,
        status='observed_present',
        reason=None,
        ing=None,
        batch='b',
    ):
        return h.stamp_obs(
            {
                'club_id': club_id,
                'person_id': person_id,
                'section': section,
                'role': role,
                'person_slug': slug,
                'name': name,
                'appointed_date': appointed,
                'observed_day': observed_day or ts.date(),
                'observation_status': status,
                'status_reason': reason,
            },
            observed_at=ts,
            ingested_at=ing or ts,
            batch_id=batch,
        )

    rows_in = [
        # Duplicate at T0: newer _ingested_at wins (Alex Smith, not Stale Name)
        obs(h.T0, name='Stale Name', ing=h.T0, batch='stale-t0'),
        obs(h.T0, name='Alex Smith', ing=h.T1, batch='a1'),
        # T1 same state A on a DIFFERENT observed_day -> MUST compress with T0!
        obs(h.T1, name='Alex Smith', observed_day=date(2026, 12, 21), batch='a2'),
        # T2 state B (appointed_date changed)
        obs(h.T2, name='Alex Smith', appointed=date(2025, 1, 1), batch='b1'),
        # T3 return to state A
        obs(h.T3, name='Alex Smith', appointed=date(2024, 7, 1), batch='a3'),
        # T4 same state A
        obs(h.T4, name='Alex Smith', appointed=date(2024, 7, 1), batch='a4'),
        # Person 300 in Medical department: NULL <-> DATE transition on appointed_date + status transition
        obs(h.T0, person_id='300', section='Medical department', role='Team Doctor', name='Dr. Lee', appointed=None, batch='m0'),
        obs(h.T1, person_id='300', section='Medical department', role='Team Doctor', name='Dr. Lee', appointed=date(2026, 1, 1), batch='m1'),
        obs(
            h.T2,
            person_id='300',
            section='Medical department',
            role='Team Doctor',
            name='Dr. Lee',
            appointed=date(2026, 1, 1),
            status='not_rendered',
            reason='hidden_row',
            batch='m2',
        ),
        # Another section (Scouting) stays independent
        obs(h.T0, person_id='400', section='Scouting', role='Chief Scout', name='Scout One', appointed=None, batch='s0'),
        # Filtered invalid IDs / blank section or role / NULL observed_at
        obs(h.T0, club_id='bad'),
        obs(h.T0, person_id='bad'),
        obs(h.T0, section=' '),
        obs(h.T0, role=''),
        h.stamp_obs(
            {'club_id': '10', 'person_id': '500', 'section': 'Board of Directors', 'role': 'President'},
            observed_at=None,
        ),
    ]

    rows, _, _ = h.run_transfermarkt_sql(TABLE, {'transfermarkt_club_staff_observations': rows_in})

    p200 = sorted([r for r in rows if r['person_id'] == 200], key=lambda r: r['first_observed_at'])
    assert len(p200) == 3
    assert [
        (r['appointed_date'], r['first_observed_at'], r['last_observed_at'], r['observation_count'])
        for r in p200
    ] == [
        (date(2024, 7, 1), h.T0, h.T1, 2),
        (date(2025, 1, 1), h.T2, h.T2, 1),
        (date(2024, 7, 1), h.T3, h.T4, 2),
    ]
    assert [r['_bronze_batch_id'] for r in p200] == ['a2', 'b1', 'a4']
    assert all(r['person_name'] == 'Alex Smith' and r['club_id'] == 10 for r in p200)

    p300 = sorted([r for r in rows if r['person_id'] == 300], key=lambda r: r['first_observed_at'])
    assert len(p300) == 3
    assert p300[0]['appointed_date'] is None
    assert p300[1]['appointed_date'] == date(2026, 1, 1)
    assert p300[2]['observation_status'] == 'not_rendered'
    assert p300[2]['status_reason'] == 'hidden_row'

    p400 = [r for r in rows if r['person_id'] == 400]
    assert len(p400) == 1
    assert p400[0]['section'] == 'Scouting'
    assert p400[0]['appointed_date'] is None
