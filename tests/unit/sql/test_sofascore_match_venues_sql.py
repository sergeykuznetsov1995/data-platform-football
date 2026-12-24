"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_venues.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_venues'


def _venue_row(game_id: int = 14023925, season: str = '2526', **over):
    payload = h.load_fixture_json('sofascore_event_14023925.json')
    base = SofaScoreScraper._flatten_event_venue(str(game_id), payload)
    assert base is not None
    base['game_id'] = game_id
    row = h.stamp_bronze(
        base, season=season, league='SS-17', source_tournament_id='17', source_season_id='76986'
    )
    row.update(over)
    return row


def test_contract_charter_and_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_venue': [_venue_row(14023925, '2526'), _venue_row(999, '2425')]},
        partition_scope="season IN ('2526')",
    )
    assert [r['match_id'] for r in rows] == [14023925]


def test_game_id_dedup_coalesces_and_legacy_orphan():
    # Two rows for same (season, game_id) with equal timestamp/batch -> highest id wins.
    r1 = _venue_row(14023925, id=10, stadium_name=None, stadium='Old Stand', stadium_capacity=None, capacity=40000)
    r2 = _venue_row(14023925, id=20, stadium_name='Modern Arena', stadium_capacity=55000)
    orphan = _venue_row(
        14023999, id=30, source_tournament_id=None, source_season_id=None, league='ITA-Serie A',
        city_name=None, city='Turin', country_name=None, country='Italy',
        venue_coordinates_latitude=None, venue_latitude=45.1,
        venue_coordinates_longitude=None, venue_longitude=7.6,
    )

    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_venue': [r1, r2, orphan]})
    by_id = {r['match_id']: r for r in rows}
    assert set(by_id) == {14023925, 14023999}
    assert by_id[14023925]['venue_id'] == 20
    assert by_id[14023925]['stadium_name'] == 'Modern Arena'
    assert by_id[14023925]['stadium_capacity'] == 55000

    v_orphan = by_id[14023999]
    assert v_orphan['source_tournament_id'] == '23'
    assert v_orphan['source_season_id'] is None
    assert v_orphan['context_origin'] == 'recovered'
    assert v_orphan['city_name'] == 'Turin'
    assert v_orphan['country_name'] == 'Italy'
    assert v_orphan['latitude'] == pytest.approx(45.1)
    assert v_orphan['longitude'] == pytest.approx(7.6)
