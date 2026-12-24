"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_player_heatmaps.sql.j2`` (#2828)."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if str(_HERE.parents[2]) not in sys.path:
    sys.path.insert(0, str(_HERE.parents[2]))

import _sofascore_silver_sql as h  # noqa: E402
from scrapers.sofascore.heatmaps import parse_player_heatmap_body  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_match_player_heatmaps'


def _hm_row(fixture_name: str | None, *, match_id: str, player_id: str, season: str = '2526', **over):
    if fixture_name is not None:
        raw_bytes = (h.FIXTURES_DIR / 'sofascore' / fixture_name).read_bytes()
        parsed = parse_player_heatmap_body(raw_bytes)
        base = {
            'match_id': match_id,
            'player_id': player_id,
            'status': 'ok' if parsed.point_count > 0 else 'empty',
            'http_status': 200,
            'point_count': parsed.point_count,
            'x_min': parsed.x_min,
            'x_max': parsed.x_max,
            'x_mean': parsed.x_mean,
            'y_min': parsed.y_min,
            'y_max': parsed.y_max,
            'y_mean': parsed.y_mean,
            'points_json': parsed.points_json,
            'coordinate_system': '0..100',
            'parser_version': '1',
            'bundle_content_hash': 'bhash-1',
            'fetched_at': '2026-12-24T10:00:00Z',
        }
    else:
        base = {
            'match_id': match_id,
            'player_id': player_id,
            'status': 'not_found',
            'http_status': 404,
            'point_count': 0,
            'points_json': None,
            'coordinate_system': '0..100',
            'parser_version': '1',
            'bundle_content_hash': 'bhash-1',
            'fetched_at': '2026-12-24T10:00:00Z',
        }
    row = h.stamp_bronze(
        base,
        season=season,
        league='SS-17',
        source_tournament_id='17',
        source_season_id='76986',
        ingested_at=h.T0_UTC,
    )
    row.update(over)
    return row


def test_contract_charter_and_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    r_2526 = _hm_row('heatmap_17371068_100578.json', match_id='17371068', player_id='100578', season='2526')
    r_2425 = _hm_row('heatmap_17371068_913654.json', match_id='17371068', player_id='913654', season='2425')
    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_player_heatmaps': [r_2526, r_2425]},
        partition_scope="season IN ('2526')",
    )
    assert [(r['bronze_season'], r['player_id']) for r in rows] == [('2526', 100578)]


def test_all_three_statuses_and_timestamptz_utc_normalization():
    # +03:00 13:00 == 10:00 UTC (older) vs 10:30 UTC (newer)
    tz_plus3 = timezone(timedelta(hours=3))
    older_msk = datetime(2026, 12, 24, 13, 0, 0, tzinfo=tz_plus3)
    newer_utc = datetime(2026, 12, 24, 10, 30, 0, tzinfo=timezone.utc)

    r_ok_old = _hm_row(
        'heatmap_single_point.json', match_id='17371068', player_id='100578',
        _ingested_at=older_msk, _batch_id='b-old',
    )
    r_ok_new = _hm_row(
        'heatmap_17371068_100578.json', match_id='17371068', player_id='100578',
        _ingested_at=newer_utc, _batch_id='b-new',
    )
    r_empty = _hm_row('heatmap_empty.json', match_id='17371068', player_id='913654')
    r_not_found = _hm_row(None, match_id='17371068', player_id='777777')

    rows, _, _ = h.run_sofascore_sql(
        TABLE, {'sofascore_player_heatmaps': [r_ok_old, r_ok_new, r_empty, r_not_found]}
    )
    by_pid = {r['player_id']: r for r in rows}
    assert set(by_pid) == {100578, 913654, 777777}
    assert {r['status'] for r in rows} == {'ok', 'empty', 'not_found'}

    winner = by_pid[100578]
    assert winner['_bronze_batch_id'] == 'b-new'
    assert winner['_bronze_ingested_at'] == datetime(2026, 12, 24, 10, 30, 0)
    assert winner['_bronze_ingested_at'].tzinfo is None
    assert winner['point_count'] > 1
    assert winner['points_json'] is not None
    assert by_pid[913654]['status'] == 'empty'
    assert by_pid[777777]['status'] == 'not_found'
    assert by_pid[777777]['points_json'] is None
