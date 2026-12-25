"""Offline DuckDB/sqlglot tests for silver.whoscored_player_profiles (#2863)."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _whoscored_silver_c3_sql import (  # noqa: E402
    T0,
    T1,
    T2,
    T3,
    assert_contract_and_charter,
    run_whoscored_sql,
)

TABLE = 'whoscored_player_profiles'
SOURCE = 'whoscored_player_profile_versions'


def _row(**overrides):
    base = {
        'player_id': 370912,
        'name': 'Kim Min-Jae',
        'current_team_id': 37,
        'current_team_name': 'Bayern Munich',
        'shirt_number': 3,
        'age': 29,
        'date_of_birth': date(1996, 11, 15),
        'height_cm': 190,
        'nationality': 'South Korea',
        'country_code': 'kr',
        'positions': 'Defender (Centre)',
        'raw_uri': 's3://bronze/whoscored/profiles/370912.html.gz',
        'fetched_at': T1,
        'source_raw_json': '{"playerId":370912}',
        'payload_sha256': 'sha-prof',
        'parser_version': 'wspr2-v9',
        '_profile_batch_id': 'wspr2-001',
        '_batch_id': 'b-001',
        '_ingested_at': T1,
        '_source': 'whoscored',
    }
    base.update(overrides)
    return base


@pytest.mark.unit
def test_contract_and_charter():
    assert_contract_and_charter(TABLE)


@pytest.mark.unit
def test_filters_legacy_null_capture_and_dedups_by_fetched_at_then_tiebreakers():
    rows = [
        # Legacy row (excluded)
        _row(player_id=1, _profile_batch_id=None),
        # NULL player_id (excluded)
        _row(player_id=None),
        # Both fetched_at and _ingested_at NULL (excluded)
        _row(player_id=2, fetched_at=None, _ingested_at=None),
        # Older fetched_at loses even with newer _ingested_at
        _row(player_id=370912, current_team_name='Old Club', fetched_at=T0, _ingested_at=T3),
        # Same fetched_at, older _ingested_at loses
        _row(player_id=370912, current_team_name='Older Ing', fetched_at=T2, _ingested_at=T1, _profile_batch_id='wspr2-999'),
        # Same fetched_at & _ingested_at, lower _profile_batch_id loses
        _row(player_id=370912, current_team_name='Lower Prof', fetched_at=T2, _ingested_at=T3, _profile_batch_id='wspr2-005', _batch_id='b-999'),
        # Same fetched_at & _ingested_at & _profile_batch_id, lower _batch_id loses
        _row(player_id=370912, current_team_name='Lower Batch', fetched_at=T2, _ingested_at=T3, _profile_batch_id='wspr2-010', _batch_id='b-001'),
        # Winner (fetched_at T2 differs from _ingested_at T3 to prove COALESCE prefers fetched_at)
        _row(
            player_id=370912,
            name='Kim Min-Jae',
            current_team_name='Bayern Munich Winner',
            fetched_at=T2,
            _ingested_at=T3,
            _profile_batch_id='wspr2-010',
            _batch_id='b-002',
            payload_sha256='sha-win',
            parser_version='wspr2-v10',
        ),
        # Fallback profile_captured_at = _ingested_at when fetched_at IS NULL
        _row(player_id=999, name='Fallback Player', fetched_at=None, _ingested_at=T3, _profile_batch_id='wspr2-fb'),
    ]

    out, _, _ = run_whoscored_sql(TABLE, {SOURCE: rows})
    by_id = {r['player_id']: r for r in out}

    assert set(by_id) == {370912, 999}
    winner = by_id[370912]
    assert winner['player_name'] == 'Kim Min-Jae'
    assert winner['current_team_name'] == 'Bayern Munich Winner'
    assert winner['profile_captured_at'] == T2
    assert winner['_bronze_batch_id'] == 'wspr2-010'
    assert winner['_bronze_ingested_at'] == T3
    assert winner['_bronze_payload_sha256'] == 'sha-win'
    assert winner['_bronze_parser_version'] == 'wspr2-v10'

    fb = by_id[999]
    assert fb['profile_captured_at'] == T3
    assert fb['_bronze_batch_id'] == 'wspr2-fb'
