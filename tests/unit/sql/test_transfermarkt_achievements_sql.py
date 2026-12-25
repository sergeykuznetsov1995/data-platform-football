"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_achievements.sql`` (#2850)."""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_achievements'


def _expected_key(
    award_id: str | None,
    trophy_id: str | None,
    season_id: str | None,
    title: str | None,
    result: str | None,
    club_id: str | None,
    competition_id: str | None,
) -> str:
    payload = '|'.join(
        [
            award_id or '',
            trophy_id or '',
            season_id or '',
            title or '',
            result or '',
            club_id or '',
            (competition_id or '').strip().upper(),
        ]
    )
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_business_key_without_source_capture_id_and_sha256_contract():
    rows_in = [
        # Two captures with DIFFERENT source_capture_id & source_row_id must collapse to 1 row
        h.stamp_obs(
            {
                'recipient_type': ' player ',
                'recipient_id': '28003',
                'award_id': None,
                'trophy_id': '29',
                'season_id': '2022',
                'season': '22/23',
                'title': 'Champion',
                'result': 'Winner',
                'club_id': '131',
                'club_name': 'FC Barcelona',
                'competition_id': ' es1 ',
                'source_row_id': 'row-1',
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='cap-old',
            source_capture_id='capture-AAA',
        ),
        h.stamp_obs(
            {
                'recipient_type': 'player',
                'recipient_id': '28003',
                'award_id': None,
                'trophy_id': '29',
                'season_id': '2022',
                'season': '22/23',
                'title': 'Champion',
                'result': 'Winner',
                'club_id': '131',
                'club_name': 'FC Barcelona',
                'competition_id': 'ES1',
                'source_row_id': 'row-9',
            },
            observed_at=h.T2,
            ingested_at=h.T2,
            batch_id='cap-new',
            source_capture_id='capture-BBB',
        ),
        # Distinct achievement with non-numeric club_id and non-observed_present status
        h.stamp_obs(
            {
                'recipient_type': 'club',
                'recipient_id': '500',
                'award_id': 'aw-7',
                'trophy_id': None,
                'season_id': None,
                'season': '2024',
                'title': 'Fair Play',
                'result': None,
                'club_id': 'n/a',
                'competition_id': '   ',
                'observation_status': 'not_rendered',
                'status_reason': 'partial_card',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
            batch_id='cap-club',
            source_capture_id='capture-CCC',
        ),
        # Filtered invalid rows
        h.stamp_obs({'recipient_type': 'player', 'recipient_id': 'bad'}, observed_at=h.T1),
        h.stamp_obs({'recipient_type': '  ', 'recipient_id': '123'}, observed_at=h.T1),
        h.stamp_obs({'recipient_type': 'player', 'recipient_id': '123'}, observed_at=None),
    ]

    rows, _, _ = h.run_transfermarkt_sql(TABLE, {'transfermarkt_achievement_observations': rows_in})
    assert len(rows) == 2

    by_recipient = {(r['recipient_type'], r['recipient_id']): r for r in rows}
    player_row = by_recipient[('player', 28003)]
    expected_player_key = _expected_key(None, '29', '2022', 'Champion', 'Winner', '131', 'ES1')
    assert len(player_row['achievement_key']) == 64
    assert player_row['achievement_key'] == expected_player_key
    assert player_row['recipient_id_raw'] == '28003'
    assert player_row['season_label'] == '22/23'
    assert player_row['club_id'] == 131
    assert player_row['club_id_raw'] == '131'
    assert player_row['competition_id'] == 'ES1'
    assert player_row['competition_id_raw'] == 'ES1'
    assert player_row['first_observed_at'] == h.T0
    assert player_row['observed_at'] == h.T2
    assert player_row['source_row_id'] == 'row-9'
    assert player_row['_bronze_source_capture_id'] == 'capture-BBB'
    assert player_row['_bronze_batch_id'] == 'cap-new'

    club_row = by_recipient[('club', 500)]
    assert club_row['achievement_key'] == _expected_key('aw-7', None, None, 'Fair Play', None, 'n/a', '   ')
    assert club_row['club_id'] is None
    assert club_row['club_id_raw'] == 'n/a'
    assert club_row['competition_id'] is None
    assert club_row['competition_id_raw'] == '   '
    assert club_row['observation_status'] == 'not_rendered'
    assert club_row['status_reason'] == 'partial_card'
    assert club_row['_bronze_source_capture_id'] == 'capture-CCC'
