"""Offline DuckDB/sqlglot tests for silver.whoscored_event_type_dictionary (#2863)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _whoscored_silver_c3_sql import (  # noqa: E402
    T0,
    T1,
    T2,
    assert_contract_and_charter,
    run_whoscored_sql,
)

TABLE = 'whoscored_event_type_dictionary'
SOURCE = 'whoscored_event_type_dictionary_current'


def _row(**overrides):
    base = {
        'event_type_code': 1,
        'event_type_name': 'Pass',
        'first_seen_game_id': 1946345,
        '_dictionary_rank': 1,
        'source_raw_json': '{"code":1,"name":"Pass"}',
        '_batch_id': 'dict-001',
        '_ingested_at': T1,
        'dictionary_sha256': 'sha-abc',
        'parser_version': 'ws2-v9',
        '_source': 'whoscored',
    }
    base.update(overrides)
    return base


@pytest.mark.unit
def test_contract_and_charter():
    assert_contract_and_charter(TABLE)


@pytest.mark.unit
def test_rank_asc_dedup_null_code_filter_and_lineage():
    rows = [
        _row(event_type_code=None, event_type_name='Invalid'),
        # Higher rank loses even with newer _ingested_at
        _row(event_type_code=1, event_type_name='Pass Later Rank', _dictionary_rank=2, _ingested_at=T2),
        # NULL rank loses to non-NULL rank (NULLS LAST)
        _row(event_type_code=1, event_type_name='Pass Null Rank', _dictionary_rank=None, _ingested_at=T2),
        # Same rank, older ingested_at loses
        _row(event_type_code=1, event_type_name='Pass Old', _dictionary_rank=1, _ingested_at=T0, _batch_id='dict-999'),
        # Same rank & ingested_at, lower _batch_id loses
        _row(event_type_code=1, event_type_name='Pass Low Batch', _dictionary_rank=1, _ingested_at=T1, _batch_id='dict-001'),
        # Winner
        _row(
            event_type_code=1,
            event_type_name='Pass Winner',
            _dictionary_rank=1,
            _ingested_at=T1,
            _batch_id='dict-002',
            dictionary_sha256='sha-win',
            parser_version='ws2-v10',
        ),
        # Valid row with NULL _dictionary_rank kept when sole candidate
        _row(event_type_code=16, event_type_name='Goal', _dictionary_rank=None, _batch_id='dict-016'),
    ]

    out, _, _ = run_whoscored_sql(TABLE, {SOURCE: rows})
    by_code = {r['event_type_code']: r for r in out}

    assert set(by_code) == {1, 16}
    winner = by_code[1]
    assert winner['event_type_name'] == 'Pass Winner'
    assert winner['dictionary_rank'] == 1
    assert winner['_bronze_batch_id'] == 'dict-002'
    assert winner['_bronze_ingested_at'] == T1
    assert winner['_bronze_payload_sha256'] == 'sha-win'
    assert winner['_bronze_parser_version'] == 'ws2-v10'
    assert by_code[16]['dictionary_rank'] is None
