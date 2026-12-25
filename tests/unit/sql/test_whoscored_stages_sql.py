"""Offline DuckDB/sqlglot tests for silver.whoscored_stages (#2863)."""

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

TABLE = 'whoscored_stages'
SOURCE = 'whoscored_stages_current'


def _row(**overrides):
    base = {
        'stage_id': 23400,
        'competition_id': 'WS-252-2',
        'league': 'EPL',
        'season': '2526',
        'region_id': 252,
        'tournament_id': 2,
        'league_id': 2,
        'source_season_id': 10316,
        'season_id': 10316,
        'stage': 'Premier League',
        'source_url': '/Regions/252/Tournaments/2/Seasons/10316/Stages/23400',
        'eligibility': 'eligible',
        'classification_reason': 'primary_stage',
        'source_raw_json': '{"stageId":23400}',
        '_catalog_batch_id': 'wsc2-001',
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
def test_stage_name_legacy_filter_and_dedup():
    rows = [
        _row(stage_id=100, _catalog_batch_id=None),
        _row(stage_id=None),
        _row(stage='Old', _ingested_at=T0, _catalog_batch_id='wsc2-999'),
        _row(stage='Lower Cat', _ingested_at=T2, _catalog_batch_id='wsc2-002', _batch_id='b-999'),
        _row(stage='Lower Batch', _ingested_at=T2, _catalog_batch_id='wsc2-003', _batch_id='b-001'),
        _row(stage='Premier League Final', _ingested_at=T2, _catalog_batch_id='wsc2-003', _batch_id='b-002'),
        _row(stage_id=23401, stage='Playoffs'),
    ]

    out, _, _ = run_whoscored_sql(TABLE, {SOURCE: rows})
    by_id = {r['stage_id']: r for r in out}

    assert set(by_id) == {23400, 23401}
    winner = by_id[23400]
    assert winner['stage_name'] == 'Premier League Final'
    assert winner['_bronze_batch_id'] == 'wsc2-003'
    assert winner['_bronze_ingested_at'] == T2
    assert winner['_bronze_payload_sha256'] is None
    assert winner['_bronze_parser_version'] is None
