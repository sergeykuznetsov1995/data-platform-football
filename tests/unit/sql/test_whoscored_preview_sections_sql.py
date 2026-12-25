"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_preview_sections.sql.j2`` (#2862)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_preview_sections'


def _row(**over):
    base = {
        'league': 'ENG-Premier League',
        'season': '2526',
        'game_id': 2000001,
        'section_type': 'team_news',
        'source': 'whoscored',
        'heading': 'Arsenal',
        'game': 'Future-Match',
        'text': 'Preview body text',
        'source_raw_json': '{"text": "Preview body text"}',
    }
    return h.stamp_bronze(base, gen_col='_preview_batch_id', gen_batch_id='wsp2-1', **over)


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    keep_1 = _row(league='ENG-Premier League', season='2526', game_id=1)
    keep_2 = _row(league='FRA-Ligue 1', season='2526', game_id=2)
    drop = _row(league='FRA-Ligue 1', season='2425', game_id=3)
    legacy = _row(league='ENG-Premier League', season='2526', game_id=4, _preview_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'FRA-Ligue 1' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_preview_sections_current': [keep_1, keep_2, drop, legacy]},
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [1, 2]


def test_collapses_null_and_whitespace_keys_and_dedups():
    r_null = _row(source=None, heading=None, text='old', _ingested_at=h.T0)
    r_ws = _row(source='   ', heading='  ', text='new', _ingested_at=h.T1, _preview_batch_id='wsp2-2')
    r_bad_type = _row(section_type='', game_id=2000002)

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {'whoscored_preview_sections_current': [r_null, r_ws, r_bad_type]},
    )
    assert len(rows) == 1
    assert rows[0]['source'] == ''
    assert rows[0]['heading'] == ''
    assert rows[0]['section_text'] == 'new'
    assert rows[0]['_bronze_batch_id'] == 'wsp2-2'
    assert rows[0]['source_raw_json'] == '{"text": "Preview body text"}'
