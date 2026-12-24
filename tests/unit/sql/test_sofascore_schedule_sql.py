"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_schedule.sql.j2`` (#2828)."""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if str(_HERE.parents[2]) not in sys.path:
    sys.path.insert(0, str(_HERE.parents[2]))

import _sofascore_silver_sql as h  # noqa: E402
from scrapers.sofascore.camoufox_capture import normalize_event  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_schedule'


def _sched_row(**over):
    payload = h.load_fixture_json('sofascore_season_76986_cup_schedule_next_0.json')
    base = normalize_event(dict(payload['events'][0]))
    row = h.stamp_bronze(base, season='2425', league='SS-17', source_tournament_id='17', source_season_id='76986')
    row.update(over)
    return row


def test_contract_charter_and_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    r_2425 = _sched_row(game_id=101, season='2425')
    r_2324 = _sched_row(game_id=102, season='2324')
    rows, _, _ = h.run_sofascore_sql(
        TABLE, {'sofascore_schedule': [r_2425, r_2324]}, partition_scope="season IN ('2425')"
    )
    assert [r['match_id'] for r in rows] == [101]


def test_legacy_source_recovery_notstarted_and_double_bools():
    # Fixture event has status_type='notstarted' — must be retained for ML inference.
    recovered = _sched_row(
        game_id=201,
        source_tournament_id=None,
        source_season_id=None,
        tournament_unique_tournament_id=17.0,
        season_id=61627.0,
        league=None,
        season='24/25',
        season_year='2024/25',
        tournament_is_group=None,
        tournament_is_group_legacy_double=1.0,
        home_team_national=None,
        home_team_national_legacy_double=0.0,
        has_event_player_statistics=None,
        has_event_player_statistics_legacy_double=1.0,
        round_info_round=None,
        round=12.0,
        home_score_current=None,
        home_score=2.0,
        home_team_name=None,
        home_team='Arsenal Legacy',
        venue_stadium_name=None,
        venue_name='Highbury',
    )
    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_schedule': [recovered]})
    assert len(rows) == 1
    out = rows[0]
    assert out['match_id'] == 201
    assert out['status_type'] == 'notstarted'
    assert out['source_tournament_id'] == '17'
    assert out['source_season_id'] == '61627'
    assert out['league'] == 'SS-17'
    assert out['season_slug'] == '2425'
    assert out['context_origin'] == 'recovered'
    assert out['tournament_is_group'] is True
    assert out['home_team_national'] is False
    assert out['has_event_player_statistics'] is True
    assert out['round_number'] == 12
    assert out['home_score_current'] == 2
    assert out['home_team_name'] == 'Arsenal Legacy'
    assert out['venue_name'] == 'Highbury'


def test_kickoff_plausible_bounds_and_dedup():
    old_row = _sched_row(
        game_id=301, date=None, start_timestamp=1755342000.0, _ingested_at=h.T0, _batch_id='b1'
    )
    new_row = _sched_row(
        game_id=301, date=datetime(2025, 8, 16, 11, 30, 0), start_timestamp=1755342000.0,
        _ingested_at=h.T1, _batch_id='b2',
    )
    too_early = _sched_row(game_id=302, date=datetime(1989, 12, 31, 23, 59, 59), start_timestamp=None)
    too_late = _sched_row(game_id=303, date=datetime(2030, 1, 1, 0, 0, 0), start_timestamp=None)
    overflow_epoch = _sched_row(game_id=304, date=None, start_timestamp=99999999999999.0)

    rows, _, _ = h.run_sofascore_sql(
        TABLE, {'sofascore_schedule': [old_row, new_row, too_early, too_late, overflow_epoch]}
    )
    by_id = {r['match_id']: r for r in rows}
    assert set(by_id) == {301, 302, 303, 304}
    assert by_id[301]['_bronze_batch_id'] == 'b2'
    assert by_id[301]['kickoff_time_plausible'] is True
    assert by_id[302]['kickoff_time_plausible'] is False
    assert by_id[303]['kickoff_time_plausible'] is False
    assert by_id[304]['kickoff_at_utc'] is None
    assert by_id[304]['kickoff_time_plausible'] is False
