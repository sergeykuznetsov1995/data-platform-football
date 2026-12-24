"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_teams.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_teams'


def _participant_rows(**over):
    payload = h.load_fixture_json('sofascore_event_14023925.json')
    out = []
    for raw in SofaScoreScraper._flatten_event_participants('14023925', payload):
        r = h.stamp_bronze(raw, season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986')
        r.update(over)
        out.append(r)
    return out


def test_contract_charter_and_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_event_participants': _participant_rows(season='2526') + _participant_rows(season='2425')},
        partition_scope="season IN ('2526')",
    )
    assert {(r['bronze_season'], r['team_side']) for r in rows} == {('2526', 'home'), ('2526', 'away')}


def test_team_id_fallback_team_type_cast_and_dedup():
    old_home, away = _participant_rows()
    old_home['team_id'] = None
    old_home['id'] = 42
    old_home['team_type'] = '1.0'
    old_home['venue_stadium_capacity'] = None
    old_home['venue_capacity'] = 60704
    old_home['_ingested_at'] = h.T0
    old_home['_batch_id'] = 'b1'

    new_home = dict(old_home)
    new_home['name'] = 'Home Updated'
    new_home['_ingested_at'] = h.T1
    new_home['_batch_id'] = 'b2'

    away['team_type'] = ''  # empty varchar must safely become NULL, not crash

    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_event_participants': [old_home, new_home, away]})
    by_side = {r['team_side']: r for r in rows}
    assert set(by_side) == {'home', 'away'}
    assert by_side['home']['team_id'] == 42
    assert by_side['home']['team_type'] == 1
    assert by_side['home']['home_venue_capacity'] == 60704
    assert by_side['home']['team_name'] == 'Home Updated'
    assert by_side['away']['team_type'] is None
