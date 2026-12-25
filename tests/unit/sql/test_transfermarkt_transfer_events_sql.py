"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_transfer_events.sql`` (#2849)."""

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
TABLE = 'transfermarkt_transfer_events'


def _sha(tag: str) -> str:
    return (tag * 64)[:64]


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_sha256_varchar_id_all_fee_kinds_and_flags():
    cases = [
        # (transfer_id, fee_text, is_loan_end, is_upcoming, raw_fee_eur, exp_kind, exp_eur)
        (_sha('1'), '€2.50m', False, False, 2_500_000, 'paid', 2_500_000),
        (_sha('2'), 'free transfer', False, False, None, 'free', 0),
        (_sha('3'), 'loan transfer', False, False, None, 'loan', None),
        (_sha('4'), 'loan fee: €500.0k', False, False, 500_000, 'loan', 500_000),
        (_sha('5'), 'Loan fee:', False, False, None, 'loan', None),
        (_sha('6'), 'End of loan', True, False, None, 'loan_end', None),
        (_sha('7'), 'End of loan €500.0K', True, False, 500_000, 'loan_end', 500_000),
        (_sha('8'), 'undisclosed', False, False, 0, 'undisclosed', None),
        (_sha('9'), '-', False, False, 0, 'unknown', None),
        (_sha('a'), '?', False, False, 0, 'unknown', None),
        (_sha('b'), '', False, False, None, 'unknown', None),
        (_sha('c'), None, False, False, None, 'unknown', None),
        (_sha('d'), '352 313', False, False, 0, 'unknown', None),
        (_sha('e'), 'draft', False, True, None, 'draft', None),
    ]

    rows_in = []
    for tid, fee_text, is_loan_end, is_upcoming, raw_fee, _, _ in cases:
        rows_in.append(
            h.stamp_obs(
                {
                    'transfer_id': tid,
                    'player_id': '777',
                    'transfer_date': date(2026, 7, 1),
                    'from_club_id': '10',
                    'to_club_id': 'special_club',
                    'is_loan_end': is_loan_end,
                    'is_upcoming': is_upcoming,
                    'fee_text': fee_text,
                    'fee_eur': raw_fee,
                    'observation_status': 'observed_absent' if tid == _sha('e') else 'observed_present',
                    'status_reason': 'future_move' if tid == _sha('e') else None,
                },
                observed_at=h.T1,
                ingested_at=h.T1,
                batch_id='win',
            )
        )
    # Older duplicate of paid transfer -> dropped
    rows_in.append(
        h.stamp_obs(
            {
                'transfer_id': _sha('1'),
                'player_id': '777',
                'fee_text': '?',
                'fee_eur': None,
                'is_loan_end': False,
                'is_upcoming': False,
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='stale',
        )
    )
    # Invalid player_id or blank transfer_id filtered
    rows_in.append(h.stamp_obs({'transfer_id': _sha('f'), 'player_id': 'bad_pid'}))
    rows_in.append(h.stamp_obs({'transfer_id': '   ', 'player_id': '777'}))

    rows, _, _ = h.run_transfermarkt_sql(TABLE, {'transfermarkt_transfer_events': rows_in})
    by_id = {r['transfer_id']: r for r in rows}
    assert len(by_id) == len(cases)

    for tid, _, exp_loan_end, exp_upcoming, _, exp_kind, exp_eur in cases:
        r = by_id[tid]
        assert isinstance(r['transfer_id'], str) and len(r['transfer_id']) == 64
        assert r['fee_kind'] == exp_kind, (tid, r['fee_text'], r['fee_kind'])
        assert r['fee_eur'] == exp_eur, (tid, r['fee_text'], r['fee_eur'])
        assert r['is_loan_end'] is exp_loan_end
        assert r['is_upcoming'] is exp_upcoming
        assert r['from_club_id'] == 10
        assert r['from_club_id_raw'] == '10'
        assert r['to_club_id'] is None
        assert r['to_club_id_raw'] == 'special_club'

    assert by_id[_sha('1')]['_bronze_batch_id'] == 'win'
    assert by_id[_sha('e')]['observation_status'] == 'observed_absent'
    assert by_id[_sha('e')]['status_reason'] == 'future_move'
