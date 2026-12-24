"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_lineups.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_lineups'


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


def test_contract_charter_and_no_duplicated_meta_json():
    h.assert_contract_and_charter(TABLE)

    cols = {name for name, _ in h.expected_output_schema(TABLE)}
    assert {'missing_players_json', 'support_staff_json'}.isdisjoint(cols)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_lineups': _lineup_rows('2526') + _lineup_rows('2425')},
        partition_scope="season IN ('2526')",
    )
    assert len(rows) == 4
    assert all(r['bronze_season'] == '2526' for r in rows)


def test_dedup_and_null_player_filter():
    base = _lineup_rows('2526')
    dup = dict(base[0], _ingested_at=h.T1, _batch_id='b-new', shirt_number=99, team_side='home ')
    bad_pid = dict(base[0], player_id='not-a-number')

    rows, _, _ = h.run_sofascore_sql(TABLE, {'sofascore_lineups': [*base, dup, bad_pid]})
    assert len(rows) == 4
    winner = next(r for r in rows if str(r['player_id']) == str(base[0]['player_id']))
    assert winner['shirt_number'] == 99
    assert winner['team_side'] == 'home'
    assert winner['_bronze_batch_id'] == 'b-new'
