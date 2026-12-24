"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_referee_profiles.sql`` (#2829)."""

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
from scrapers.sofascore.season_fields import parse_referee_profile  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_referee_profiles'


def _ref_row(
    *,
    requested_id: int = 900,
    season: str = '2526',
    source_season_id: str = '76986',
    **over,
):
    payload = h.load_fixture_json('sofascore_referee_900_profile.json')
    parsed = parse_referee_profile(
        payload,
        source_tournament_id='17',
        source_season_id=source_season_id,
        requested_referee_id=requested_id,
    )
    assert len(parsed) == 1
    row = h.stamp_bronze(
        parsed[0],
        season=season,
        league='SS-17',
        source_tournament_id='17',
        source_season_id=source_season_id,
    )
    row.update(over)
    return row


def test_contract_charter_and_decision_2a_seasonal_slices():
    h.assert_contract_and_charter(TABLE)

    s_2425 = _ref_row(season='2425', source_season_id='61627', games=28)
    s_2526_old = _ref_row(season='2526', source_season_id='76986', games=10, _ingested_at=h.T0, _batch_id='b1')
    s_2526_new = _ref_row(season='2526', source_season_id='76986', games=15, _ingested_at=h.T1, _batch_id='b2')

    rows, _, rendered = h.run_sofascore_sql(
        TABLE, {'sofascore_referee_profile': [s_2425, s_2526_old, s_2526_new]}
    )
    assert 'field_translations' not in rendered
    by_season = {r['bronze_season']: r for r in rows}
    assert set(by_season) == {'2425', '2526'}
    assert by_season['2425']['games'] == 28
    assert by_season['2526']['games'] == 15
    assert by_season['2526']['_bronze_batch_id'] == 'b2'


def test_requested_vs_actual_referee_id_and_epoch_dates():
    # Redirect / mismatch: requested_referee_id=901 resolves to referee_id=900.
    redirected = _ref_row(
        requested_id=901,
        referee_id='900',
        date_of_birth_timestamp=-631152000.0,  # 1950-01-01 00:00:00 UTC
        first_league_debut_timestamp=946684800.0,  # 2000-01-01 00:00:00 UTC
        underage=False,
    )
    # Malformed referee_id falls back to bigint `id`, while preserving referee_id_raw.
    malformed = _ref_row(
        requested_id=902,
        referee_id='bad-ref',
        id=900,
        date_of_birth_timestamp=float('nan'),
        first_league_debut_timestamp=99999999999999.0,
    )
    inf_ts = _ref_row(
        requested_id=903,
        referee_id='900',
        date_of_birth_timestamp=float('-inf'),
        first_league_debut_timestamp=float('inf'),
    )

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_referee_profile': [redirected, malformed, inf_ts]},
        session_timezone='America/New_York',
    )
    by_req = {r['requested_referee_id']: r for r in rows}
    assert set(by_req) == {901, 902, 903}

    r1 = by_req[901]
    assert r1['referee_id'] == 900
    assert r1['referee_id_raw'] == '900'
    assert r1['date_of_birth'] == date(1950, 1, 1)
    assert r1['first_league_debut_date'] == date(2000, 1, 1)
    assert r1['underage'] is False

    r2 = by_req[902]
    assert r2['referee_id'] == 900
    assert r2['referee_id_raw'] == 'bad-ref'
    assert r2['date_of_birth_timestamp'] is None
    assert r2['date_of_birth'] is None
    assert r2['first_league_debut_timestamp'] == 99999999999999
    assert r2['first_league_debut_date'] is None

    r3 = by_req[903]
    assert r3['date_of_birth_timestamp'] is None
    assert r3['date_of_birth'] is None
    assert r3['first_league_debut_timestamp'] is None
    assert r3['first_league_debut_date'] is None
