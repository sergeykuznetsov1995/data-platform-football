"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_shots.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_shots'


def _shot_rows(season: str = '2526'):
    payload = h.load_fixture_json('sofascore_event_14023925_shotmap.json')
    out = []
    for raw in SofaScoreScraper._flatten_shotmap('14023925', payload):
        out.append(
            h.stamp_bronze(
                raw, season=season, league='SS-17', source_tournament_id='17', source_season_id='76986'
            )
        )
    return out


def test_contract_charter_and_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_event_shotmap': _shot_rows('2526') + _shot_rows('2425')},
        partition_scope="season IN ('2526')",
    )
    assert len(rows) == 2
    assert all(r['bronze_season'] == '2526' for r in rows)


def test_raw_twins_coordinates_legacy_orphans_and_dedup():
    shots = _shot_rows('2526')
    shots[0].update(
        player_id='not-an-id',
        team_id='42',
        minute=None,
        time=44,
        x=None,
        player_coordinates_x=11.5,
        y=None,
        player_coordinates_y=48.2,
        player_coordinates_z=2,
        goal_mouth_coordinates_x=49,
        source_tournament_id=None,
        source_season_id=None,
        league='GER-Bundesliga',
    )
    dup = dict(shots[1], _ingested_at=h.T1, _batch_id='b-new', xg=0.88)

    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_event_shotmap': [*shots, dup]})
    assert len(rows) == 2
    by_id = {r['shot_id']: r for r in rows}

    s0 = by_id[shots[0]['shot_id']]
    assert s0['player_id'] is None
    assert s0['player_id_raw'] == 'not-an-id'
    assert s0['team_id'] == 42
    assert s0['team_id_raw'] == '42'
    assert s0['minute'] == 44
    assert s0['x'] == pytest.approx(11.5)
    assert s0['y'] == pytest.approx(48.2)
    assert s0['z'] == pytest.approx(2.0)
    assert s0['goal_mouth_x'] == pytest.approx(49.0)
    assert s0['source_tournament_id'] == '35'
    assert s0['source_season_id'] is None
    assert s0['context_origin'] == 'recovered'

    s1 = by_id[shots[1]['shot_id']]
    assert s1['xg'] == pytest.approx(0.88)
