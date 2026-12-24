"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_player_profiles.sql`` (#2829)."""

from __future__ import annotations

import sys
from datetime import date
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
TABLE = 'sofascore_player_profiles'


def _profile_row(season: str = '2526', **over):
    payload = h.load_fixture_json('sofascore_player_11111.json')
    base = SofaScoreScraper._flatten_player_profile(payload)
    assert base is not None
    row = h.stamp_bronze(
        base, season=season, league='SS-17', source_tournament_id='17', source_season_id='76986'
    )
    row.update(over)
    return row


def test_contract_charter_and_decision_2a_seasonal_slices():
    h.assert_contract_and_charter(TABLE)

    s_2324 = _profile_row(
        season='2324',
        source_season_id='52186',
        proposed_market_value=15_000_000.0,
        current_team_id=30,
        current_team_name='Brighton',
    )
    s_2425_old = _profile_row(
        season='2425',
        source_season_id='61627',
        proposed_market_value=20_000_000.0,
        _ingested_at=h.T0,
        _batch_id='b1',
    )
    s_2425_new = _profile_row(
        season='2425',
        source_season_id='61627',
        proposed_market_value=25_000_000.0,
        current_team_id=None,
        team_id=42,
        current_team_name=None,
        team_name='Arsenal',
        _ingested_at=h.T1,
        _batch_id='b2',
    )

    rows, _, rendered = h.run_sofascore_sql(
        TABLE, {'sofascore_player_profile': [s_2324, s_2425_old, s_2425_new]}
    )
    assert 'field_translations' not in rendered
    by_season = {r['bronze_season']: r for r in rows}
    assert set(by_season) == {'2324', '2425'}
    assert by_season['2324']['proposed_market_value'] == pytest.approx(15_000_000.0)
    assert by_season['2425']['proposed_market_value'] == pytest.approx(25_000_000.0)
    assert by_season['2425']['current_team_id'] == 42
    assert by_season['2425']['current_team_name'] == 'Arsenal'
    assert by_season['2425']['_bronze_batch_id'] == 'b2'


def test_legacy_context_try_cast_and_pre1970_timezone_safe_dates():
    # Legacy row without source_season_id must survive under (league, bronze_season, player_id).
    legacy = _profile_row(
        player_id='22222',
        season='15/16',
        league='ITA-Serie A',
        source_tournament_id=None,
        source_season_id=None,
        jersey_number='not-a-num',
        date_of_birth='bad-dob',
        date_of_birth_timestamp=-631152000,  # 1950-01-01 00:00:00 UTC
        contract_until_timestamp=1782777600.0,  # 2026-06-30 00:00:00 UTC
        height_cm=None,
        height=178,
        preferred_foot=None,
        community_suggested_properties_preferred_foot='Left',
        country_alpha2=None,
        country_code='IT',
        country_name=None,
        nationality='Italy',
        injury_id=float('nan'),
        manager_id=501.0,
    )
    overflow = _profile_row(
        player_id='33333',
        date_of_birth=None,
        date_of_birth_timestamp=99999999999999,
        contract_until_timestamp=float('inf'),
        team_tournament_id=17.5,  # fractional double -> NULL
    )

    # Run under America/New_York session timezone to verify midnight-UTC dates don't shift back 1 day.
    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_player_profile': [legacy, overflow]},
        session_timezone='America/New_York',
    )
    by_id = {r['player_id']: r for r in rows}
    assert set(by_id) == {22222, 33333}

    leg = by_id[22222]
    assert leg['source_tournament_id'] == '23'
    assert leg['source_season_id'] is None
    assert leg['season_slug'] == '1516'
    assert leg['context_origin'] == 'recovered'
    assert leg['jersey_number'] is None
    assert leg['jersey_number_raw'] == 'not-a-num'
    assert leg['date_of_birth'] == date(1950, 1, 1)
    assert leg['date_of_birth_raw'] == 'bad-dob'
    assert leg['contract_until_date'] == date(2026, 6, 30)
    assert leg['height_cm'] == 178
    assert leg['preferred_foot'] == 'Left'
    assert leg['country_alpha2'] == 'IT'
    assert leg['country_name'] == 'Italy'
    assert leg['injury_id'] is None
    assert leg['manager_id'] == 501

    ov = by_id[33333]
    assert ov['date_of_birth'] is None
    assert ov['contract_until_timestamp'] is None
    assert ov['contract_until_date'] is None
    assert ov['current_team_tournament_id'] is None
