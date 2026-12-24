"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_lineup_meta.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_lineup_meta'


def _lineup_rows(season: str = '2526'):
    payload = h.load_fixture_json('sofascore_event_14023925_lineups.json')
    out = []
    for side in ('home', 'away'):
        for raw in SofaScoreScraper._flatten_lineup_side('14023925', side, payload[side]):
            out.append(
                h.stamp_bronze(
                    raw, season=season, league='SS-17', source_tournament_id='17', source_season_id='76986'
                )
            )
    return out


def test_contract_charter_and_side_grain():
    h.assert_contract_and_charter(TABLE)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_lineups': _lineup_rows('2526') + _lineup_rows('2425')},
        partition_scope="season IN ('2526')",
    )
    assert {(r['bronze_season'], r['match_id'], r['team_side']) for r in rows} == {
        ('2526', 14023925, 'home'),
        ('2526', 14023925, 'away'),
    }


def test_deterministic_tiebreaker_prefers_populated_formation_and_json():
    base = _lineup_rows('2526')
    home_rows = [r for r in base if r['team_side'] == 'home']
    # Both share identical _ingested_at and _batch_id; whitespace team_side collapses cleanly;
    # row 0 lacks formation/JSON, row 1 has them.
    home_rows[0].update(
        team_side='home ', player_id='1', formation=None, missing_players_json=None, support_staff_json=None
    )
    home_rows[1].update(
        player_id='999', formation='4-3-3', missing_players_json='[{"id": 7}]', support_staff_json='[]'
    )

    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_lineups': home_rows})
    assert len(rows) == 1
    assert rows[0]['team_side'] == 'home'
    assert rows[0]['formation'] == '4-3-3'
    assert rows[0]['missing_players_json'] == '[{"id": 7}]'
    assert rows[0]['support_staff_json'] == '[]'
