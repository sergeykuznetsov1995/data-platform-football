"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_season_teams.sql`` (#2829)."""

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
from scrapers.sofascore.season_fields import parse_participants  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_season_teams'


def test_contract_charter_team_id_fallback_and_dedup():
    h.assert_contract_and_charter(TABLE)

    payload = h.load_fixture_json('sofascore_season_76986_participants.json')
    parsed = parse_participants(payload, source_tournament_id='17', source_season_id='76986')
    rows_in = [
        h.stamp_bronze(r, season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986')
        for r in parsed
    ]
    # Add team_id fallback to bigint `id`, DOUBLE parent_team_id, and dedup.
    fallback_old = h.stamp_bronze(
        {
            'team_id': None,
            'id': 999,
            'name': 'Reserve Old',
            'type': 2,
            'ranking': 15,
            'parent_team_id': 42.0,
            'parent_team_name': 'Arsenal',
        },
        season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986',
        ingested_at=h.T0, batch_id='b1',
    )
    fallback_new = h.stamp_bronze(
        {
            'team_id': ' 999 ',
            'id': 999,
            'name': 'Reserve New',
            'type': 2,
            'ranking': 12,
            'parent_team_id': 42.0,
            'parent_team_name': 'Arsenal',
        },
        season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986',
        ingested_at=h.T1, batch_id='b2',
    )
    nan_parent = h.stamp_bronze(
        {
            'team_id': '888',
            'id': 888,
            'name': 'NaN Parent Team',
            'parent_team_id': float('nan'),
        },
        season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986',
    )

    rows, _, _ = h.run_sofascore_sql(
        TABLE, {'sofascore_participants': rows_in + [fallback_old, fallback_new, nan_parent]}
    )
    by_id = {r['team_id']: r for r in rows}
    assert set(by_id) == {42, 44, 888, 999}
    assert by_id[42]['team_name'] == 'Arsenal'
    assert by_id[42]['gender'] == 'M'
    assert by_id[999]['team_name'] == 'Reserve New'
    assert by_id[999]['team_type'] == 2
    assert by_id[999]['ranking'] == 12
    assert by_id[999]['parent_team_id'] == 42
    assert by_id[999]['_bronze_batch_id'] == 'b2'
    assert by_id[888]['parent_team_id'] is None
