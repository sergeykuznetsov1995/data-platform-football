"""Offline DuckDB/sqlglot tests for silver.whoscored_player_characteristics (#2863)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _whoscored_silver_c3_sql import (  # noqa: E402
    FIXTURES_DIR,
    T0,
    T1,
    T2,
    assert_contract_and_charter,
    run_whoscored_sql,
)
from scrapers.whoscored.parsers import parse_profile_bundle  # noqa: E402

TABLE = 'whoscored_player_characteristics'
SOURCE = 'whoscored_player_characteristics_current'


def _row(**overrides):
    base = {
        'player_id': 370912,
        'kind': 'strength',
        'name': 'Passing',
        'position': 1,
        'category': 'Offensive',
        'level': 'Very Strong',
        'level_class': 'level55',
        'source_raw_json': '{"name":"Passing"}',
        '_profile_batch_id': 'wspr2-001',
        '_batch_id': 'b-001',
        '_ingested_at': T1,
        '_payload_sha256': 'sha-char',
        '_parser_version': 'wspr2-v9',
        '_source': 'whoscored',
    }
    base.update(overrides)
    return base


@pytest.mark.unit
def test_contract_and_charter():
    assert_contract_and_charter(TABLE)


@pytest.mark.unit
def test_real_profile_fixture_round_trip():
    html = (FIXTURES_DIR / 'profile-370912-characteristics.html').read_text(encoding='utf-8')
    parsed = parse_profile_bundle(html, player_id=370912)
    assert len(parsed.characteristics.rows) == 4

    bronze_rows = [
        _row(
            **dict(r),
            _profile_batch_id='wspr2-fixture',
            _batch_id='b-fixture',
            _ingested_at=T2,
            _payload_sha256='sha-fixture',
            _parser_version=parsed.parser_version,
        )
        for r in parsed.characteristics.rows
    ]

    out, _, _ = run_whoscored_sql(TABLE, {SOURCE: bronze_rows})
    assert len(out) == 4
    by_key = {(r['kind'], r['name'], r['position']): r for r in out}

    assert set(by_key) == {
        ('strength', 'Passing', 1),
        ('strength', 'Aerial Duels', 2),
        ('strength', 'Ball interception', 3),
        ('style', 'Likes to play short passes', 1),
    }
    passing = by_key[('strength', 'Passing', 1)]
    assert passing['category'] == 'Offensive'
    assert passing['characteristic_level'] == 'Very Strong'
    assert passing['level_class'] == 'level55'
    assert passing['profile_captured_at'] == T2
    assert passing['_bronze_batch_id'] == 'wspr2-fixture'
    assert passing['_bronze_ingested_at'] == T2
    assert passing['_bronze_payload_sha256'] == 'sha-fixture'
    assert passing['_bronze_parser_version'] == parsed.parser_version

    style = by_key[('style', 'Likes to play short passes', 1)]
    assert style['characteristic_level'] is None
    assert style['level_class'] is None


@pytest.mark.unit
def test_filters_legacy_invalid_keys_and_dedups_with_tiebreakers():
    rows = [
        # Legacy row (excluded)
        _row(name='Legacy', _profile_batch_id=None),
        # Invalid natural keys / null _ingested_at (excluded)
        _row(player_id=None),
        _row(kind=None),
        _row(kind=''),
        _row(name=None),
        _row(name=''),
        _row(position=None),
        # Standalone key with null _ingested_at (excluded)
        _row(name='NullIngestedOnly', _ingested_at=None),
        # Older timestamp loses
        _row(level='Weak', _ingested_at=T0, _profile_batch_id='wspr2-999'),
        # Tie on timestamp, lower _profile_batch_id loses
        _row(level='Lower Prof', _ingested_at=T2, _profile_batch_id='wspr2-005', _batch_id='b-999'),
        # Tie on timestamp & _profile_batch_id, lower _batch_id loses
        _row(level='Lower Batch', _ingested_at=T2, _profile_batch_id='wspr2-010', _batch_id='b-001'),
        # Winner
        _row(
            level='Very Strong Final',
            _ingested_at=T2,
            _profile_batch_id='wspr2-010',
            _batch_id='b-002',
            _payload_sha256='sha-win',
            _parser_version='wspr2-v10',
        ),
    ]

    out, _, _ = run_whoscored_sql(TABLE, {SOURCE: rows})
    assert len(out) == 1
    winner = out[0]
    assert winner['characteristic_level'] == 'Very Strong Final'
    assert winner['profile_captured_at'] == T2
    assert winner['_bronze_batch_id'] == 'wspr2-010'
    assert winner['_bronze_payload_sha256'] == 'sha-win'
    assert winner['_bronze_parser_version'] == 'wspr2-v10'
