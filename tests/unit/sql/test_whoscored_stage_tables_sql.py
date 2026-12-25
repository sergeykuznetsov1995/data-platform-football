"""Parametrized offline DuckDB/sqlglot tests for the 4 WhoScored stage tables (#2863)."""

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

STAGE_TABLES = [
    ('whoscored_stage_standings', 'whoscored_stage_standings_current'),
    ('whoscored_stage_forms', 'whoscored_stage_forms_current'),
    ('whoscored_stage_streaks', 'whoscored_stage_streaks_current'),
    ('whoscored_stage_performance', 'whoscored_stage_performance_current'),
]


def _row(table_type: str, **overrides):
    base = {
        'league': 'EPL',
        'season': '2526',
        'stage_id': 23400,
        'table_index': 0,
        'block_index': 0,
        'row_index': 0,
        'entity_key': 'team-13',
        'source_season_id': 10316,
        'table_type': table_type,
        'source_path': f'$.{table_type}[0]',
        'start_date': '15-08-2025',
        'end_date': '24-05-2026',
        'team_id': 13,
        'team': 'Arsenal',
        'rank': 1,
        'played': 20,
        'points': 48,
        'group_name': 'Overall',
        'source_values_json': '[1,20,48]',
        'source_raw_json': '{"teamId":13}',
        'table_raw_json': '{"type":"overall"}',
        '_scope_batch_id': 'wss2-001',
        '_batch_id': 'b-001',
        '_ingested_at': T1,
        '_payload_sha256': 'sha-stage',
        '_parser_version': 'wss2-v9',
        '_source': 'whoscored',
    }
    base.update(overrides)
    return base


@pytest.mark.unit
@pytest.mark.parametrize(('table', '_source'), STAGE_TABLES, ids=[t for t, _ in STAGE_TABLES])
def test_contract_and_charter(table: str, _source: str):
    assert_contract_and_charter(table)


@pytest.mark.unit
@pytest.mark.parametrize(('table', 'source'), STAGE_TABLES, ids=[t for t, _ in STAGE_TABLES])
def test_legacy_null_keys_dedup_reserved_rank_and_lineage(table: str, source: str):
    ttype = table.removeprefix('whoscored_stage_')
    rows = [
        # Legacy row (excluded)
        _row(ttype, row_index=99, _scope_batch_id=None),
        # Null / empty key fields and null _ingested_at (all excluded)
        _row(ttype, league=None),
        _row(ttype, league=''),
        _row(ttype, season=None),
        _row(ttype, season=''),
        _row(ttype, stage_id=None),
        _row(ttype, table_index=None),
        _row(ttype, block_index=None),
        _row(ttype, row_index=None),
        # Standalone key with null _ingested_at (excluded)
        _row(ttype, row_index=98, _ingested_at=None),
        # Older timestamp loses
        _row(ttype, team='Old Team', _ingested_at=T0, _scope_batch_id='wss2-999'),
        # Tie on timestamp, lower _scope_batch_id loses
        _row(ttype, team='Lower Scope', _ingested_at=T2, _scope_batch_id='wss2-005', _batch_id='b-999'),
        # Tie on timestamp & _scope_batch_id, lower _batch_id loses
        _row(ttype, team='Lower Batch', _ingested_at=T2, _scope_batch_id='wss2-010', _batch_id='b-001'),
        # Winner
        _row(
            ttype,
            team='Arsenal Winner',
            rank=2,
            _ingested_at=T2,
            _scope_batch_id='wss2-010',
            _batch_id='b-002',
            _payload_sha256='sha-win',
            _parser_version='wss2-v10',
        ),
        # Distinct row_index kept
        _row(ttype, row_index=1, team_id=26, team='Liverpool', rank=1, points=50),
    ]

    out, _, _ = run_whoscored_sql(table, {source: rows})
    by_key = {
        (r['league'], r['season'], r['stage_id'], r['table_index'], r['block_index'], r['row_index']): r
        for r in out
    }

    assert set(by_key) == {
        ('EPL', '2526', 23400, 0, 0, 0),
        ('EPL', '2526', 23400, 0, 0, 1),
    }
    winner = by_key[('EPL', '2526', 23400, 0, 0, 0)]
    assert winner['team_name'] == 'Arsenal Winner'
    assert winner['stage_rank'] == 2
    assert winner['snapshot_captured_at'] == T2
    assert winner['source_values_json'] == '[1,20,48]'
    assert winner['source_raw_json'] == '{"teamId":13}'
    assert winner['table_raw_json'] == '{"type":"overall"}'
    assert winner['_bronze_batch_id'] == 'wss2-010'
    assert winner['_bronze_ingested_at'] == T2
    assert winner['_bronze_payload_sha256'] == 'sha-win'
    assert winner['_bronze_parser_version'] == 'wss2-v10'
