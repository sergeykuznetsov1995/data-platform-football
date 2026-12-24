"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_matches.sql.j2`` (#2828)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if str(_HERE.parents[2]) not in sys.path:
    sys.path.insert(0, str(_HERE.parents[2]))

import _sofascore_silver_sql as h  # noqa: E402
from scrapers.sofascore.scraper import SofaScoreScraper  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_matches'


def _event_row(match_id: str = '14023925', **over):
    payload = h.load_fixture_json('sofascore_event_14023925.json')
    base = SofaScoreScraper._flatten_full_event(match_id, payload)
    assert base is not None
    row = h.stamp_bronze(base, season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986')
    row.update(over)
    return row


def _status_row(match_id: str = '14023925', **over):
    row = {
        'match_id': match_id,
        'season': '2526',
        'league': 'SS-17',
        'event_status': 'ok',
        'lineups_status': 'ok',
        'statistics_status': 'success',
        'shotmap_status': 'empty',
        'incidents_status': 'error',
        'capture_complete': True,
        '_batch_id': 'cs-1',
        '_ingested_at': h.T0,
        '_source': 'sofascore',
        '_entity_type': 'match_capture_status',
    }
    row.update(over)
    return row


def test_contract_charter_and_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {
            'sofascore_events': [_event_row('14023925', season='2526'), _event_row('999', season='2425')],
            'sofascore_match_capture_status': [_status_row('14023925', season='2526')],
        },
        partition_scope="season IN ('2526')",
    )
    assert [r['match_id'] for r in rows] == [14023925]


def test_capture_status_pre_dedup_and_honest_flags():
    # Two status rows for same match must NOT fan out sofascore_matches; latest wins.
    cs_old = _status_row(
        '14023925', lineups_status='error', statistics_status='error',
        shotmap_status='error', incidents_status='error', capture_complete=False,
        _ingested_at=h.T0, _batch_id='cs-old',
    )
    cs_new = _status_row(
        '14023925', lineups_status='ok', statistics_status='success',
        shotmap_status='empty', incidents_status='ok', capture_complete=True,
        _ingested_at=h.T1, _batch_id='cs-new',
    )
    # Same timestamp & batch tie: success/ok/capture_complete=True must beat transport_error/False.
    cs_tie_bad = _status_row(
        '14023926', event_status='transport_error', lineups_status='transport_error',
        statistics_status='server_error', shotmap_status='rate_limited', incidents_status='schema_error',
        capture_complete=False, _ingested_at=h.T0, _batch_id='cs-tie',
    )
    cs_tie_good = _status_row(
        '14023926', event_status='ok', lineups_status='ok',
        statistics_status='success', shotmap_status='empty', incidents_status='ok',
        capture_complete=True, _ingested_at=h.T0, _batch_id='cs-tie',
    )
    no_cs_event = _event_row('14023926', id=14023926)
    no_cs_event['match_id'] = None
    no_cs_event_2 = _event_row('14023927', id=14023927)
    no_cs_event_2['match_id'] = None

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {
            'sofascore_events': [_event_row('14023925'), no_cs_event, no_cs_event_2],
            'sofascore_match_capture_status': [cs_old, cs_new, cs_tie_bad, cs_tie_good],
        },
    )
    by_id = {r['match_id']: r for r in rows}
    assert set(by_id) == {14023925, 14023926, 14023927}

    m1 = by_id[14023925]
    assert m1['has_lineups'] is True
    assert m1['has_stats'] is True
    assert m1['has_shotmap'] is False
    assert m1['has_incidents'] is True
    assert m1['capture_complete'] is True

    m_tie = by_id[14023926]
    assert m_tie['has_lineups'] is True
    assert m_tie['has_stats'] is True
    assert m_tie['has_shotmap'] is False
    assert m_tie['has_incidents'] is True
    assert m_tie['capture_complete'] is True

    m2 = by_id[14023927]
    assert (m2['has_lineups'], m2['has_stats'], m2['has_shotmap'], m2['has_incidents']) == (
        False, False, False, False
    )


def test_kickoff_time_plausible_and_season_slug_formats():
    anomalous = _event_row('10', id=10, start_timestamp=0, season='2024/2025', season_year='2024/2025')
    overflow = _event_row('11', id=11, start_timestamp=99999999999999, season='2025', season_year='2025')
    valid = _event_row('12', id=12, start_timestamp=1755342000, season='26-27', season_year='2026-27')

    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_events': [anomalous, overflow, valid]})
    by_id = {r['match_id']: r for r in rows}
    assert by_id[10]['kickoff_time_plausible'] is False
    assert by_id[10]['season_slug'] == '2425'
    assert by_id[11]['kickoff_at_utc'] is None
    assert by_id[11]['kickoff_time_plausible'] is False
    assert by_id[11]['season_slug'] == '2025'
    assert by_id[12]['kickoff_time_plausible'] is True
    assert by_id[12]['season_slug'] == '2627'
