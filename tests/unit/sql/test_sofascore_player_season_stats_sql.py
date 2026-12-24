"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_player_season_stats.sql`` (#2829)."""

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
TABLE = 'sofascore_player_season_stats'


def _pss_row(player_id: str = '11111', ut_id: int = 17, season_id: int = 76986, **over):
    payload = h.load_fixture_json('sofascore_player_11111_season_statistics.json')
    base = SofaScoreScraper._flatten_player_season_stats(player_id, ut_id, season_id, payload)
    assert base is not None
    row = h.stamp_bronze(
        base,
        season='2526',
        league='SS-17',
        source_tournament_id='17',
        source_season_id=str(season_id),
    )
    row.update(over)
    return row


def test_contract_charter_fixture_and_type_filtering():
    h.assert_contract_and_charter(TABLE)

    # Fixture has no `type` (NULL) -> must be retained as overall.
    fixture_null_type = _pss_row(player_id='11111', type=None)
    # Explicit overall row must survive even when a newer `type='home'` row exists for same key.
    overall_old = _pss_row(
        player_id='22222',
        type='overall',
        goals=10,
        _ingested_at=h.T0,
        _batch_id='b1',
    )
    home_newer = _pss_row(
        player_id='22222',
        type='home',
        goals=7,
        _ingested_at=h.T1,
        _batch_id='b2',
    )

    rows, _, _ = h.run_sofascore_sql(
        TABLE, {'sofascore_player_season_stats': [fixture_null_type, overall_old, home_newer]}
    )
    by_id = {r['player_id']: r for r in rows}
    assert set(by_id) == {11111, 22222}
    assert by_id[11111]['stats_type'] is None
    assert by_id[11111]['appearances'] == 31
    assert by_id[11111]['minutes_played'] == 2800
    assert by_id[11111]['expected_goals'] == pytest.approx(10.8)
    assert by_id[11111]['expected_assists'] == pytest.approx(4.9)
    assert by_id[11111]['rating'] == pytest.approx(7.42)
    assert by_id[22222]['stats_type'] == 'overall'
    assert by_id[22222]['goals'] == 10


def test_legacy_recovery_coalesces_nullable_team_and_dedup():
    legacy_row = _pss_row(
        player_id='33333',
        season='18/19',
        league='ESP-La Liga',
        source_tournament_id=None,
        source_season_id=None,
        unique_tournament_id=8,
        sofascore_season_id=18020,
        team_id=None,
        team_name=None,
        type='overall',
        expected_goal_involvements=None,
        expected_goals_involvement=14.2,
        meters_covered_jogging=None,
        meters_covered_jogging_legacy_bigint=1200,
        meters_covered_walking=None,
        meters_covered_walking_legacy_bigint=800,
        meters_covered_walking_jogging=None,
        meters_covered_walking_jogging_legacy_bigint=2000,
        penalty_conversion=None,
        penalty_conversion_legacy_bigint=75,
        penalty_save_percentage=None,
        penalty_save_percentage_legacy_bigint=25,
        set_piece_conversion=None,
        set_piece_conversion_legacy_bigint=10,
        walking_jogging_percentage=None,
        walking_jogging_percentage_legacy_bigint=33,
    )
    dup_old = _pss_row(player_id='44444', type='overall', goals=1, _ingested_at=h.T0, _batch_id='b1')
    dup_new = _pss_row(player_id='44444', type='overall', goals=5, _ingested_at=h.T1, _batch_id='b2')

    rows, _, _ = h.run_sofascore_sql(
        TABLE, {'sofascore_player_season_stats': [legacy_row, dup_old, dup_new]}
    )
    by_id = {r['player_id']: r for r in rows}
    assert set(by_id) == {33333, 44444}

    leg = by_id[33333]
    assert leg['source_tournament_id'] == '8'
    assert leg['source_season_id'] == '18020'
    assert leg['season_slug'] == '1819'
    assert leg['context_origin'] == 'recovered'
    assert leg['team_id'] is None
    assert leg['expected_goal_involvements'] == pytest.approx(14.2)
    assert leg['meters_covered_jogging'] == pytest.approx(1200.0)
    assert leg['meters_covered_walking'] == pytest.approx(800.0)
    assert leg['meters_covered_walking_jogging'] == pytest.approx(2000.0)
    assert leg['penalty_conversion'] == pytest.approx(75.0)
    assert leg['penalty_save_percentage'] == pytest.approx(25.0)
    assert leg['set_piece_conversion'] == pytest.approx(10.0)
    assert leg['walking_jogging_percentage'] == pytest.approx(33.0)

    assert by_id[44444]['goals'] == 5
    assert by_id[44444]['_bronze_batch_id'] == 'b2'
