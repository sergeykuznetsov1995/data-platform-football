"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_team_stats.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_team_stats'


def _stat_rows(season: str = '2526'):
    payload = h.load_fixture_json('sofascore_event_14023925_statistics.json')
    out = []
    for raw in SofaScoreScraper._flatten_match_stats('14023925', payload):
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
        {'sofascore_match_stats': _stat_rows('2526') + _stat_rows('2425')},
        partition_scope="season IN ('2526')",
    )
    assert len(rows) == 2
    assert all(r['bronze_season'] == '2526' for r in rows)


def test_five_periods_quoted_key_six_step_coalesce_and_totals():
    base = _stat_rows('2526')[0]
    # 5 periods preserved: ALL, 1ST, 2ND, ET1, ET2; plus 6-step stat_key COALESCE incl. quoted "key"
    rows_in = [
        dict(base, period='ALL', statistic_key='ballPossession', home_total=100.0, away_total=100.0),
        dict(base, period='1ST', statistic_key=None, stat_key='passes', key='ignored', home_total=250.0, away_total=210.0),
        dict(base, period='2ND', statistic_key='', stat_key=' ', key='shotsOnGoal'),
        dict(base, period='ET1', statistic_key=None, stat_key=None, key=None, statistics_type='expectedGoals'),
        dict(base, period='ET2', statistic_key=None, stat_key=None, key=None, statistics_type=None, stat_name='Corners'),
        dict(base, period='ALL', statistic_key=None, stat_key=None, key=None, statistics_type=None, stat_name=None, name='Fouls',
             source_tournament_id=None, source_season_id=None, league='ESP-La Liga'),
    ]
    # Duplicate for quoted "key" to prove dedup partitions by resolved_stat_key, not raw stat_key
    dup_2nd = dict(rows_in[2], _ingested_at=h.T1, _batch_id='b-new', home_value=9.0)
    rows_in.append(dup_2nd)

    rows, _, rendered = h.run_sofascore_sql(TABLE, {'sofascore_match_stats': rows_in})
    assert '"key"' in rendered
    by_key = {(r['period'], r['stat_key']): r for r in rows}
    assert set(by_key) == {
        ('ALL', 'ballPossession'),
        ('1ST', 'passes'),
        ('2ND', 'shotsOnGoal'),
        ('ET1', 'expectedGoals'),
        ('ET2', 'Corners'),
        ('ALL', 'Fouls'),
    }
    assert by_key[('1ST', 'passes')]['home_total'] == pytest.approx(250.0)
    assert by_key[('1ST', 'passes')]['away_total'] == pytest.approx(210.0)
    assert by_key[('2ND', 'shotsOnGoal')]['home_value'] == pytest.approx(9.0)
    assert by_key[('ALL', 'Fouls')]['source_tournament_id'] == '8'
    assert by_key[('ALL', 'Fouls')]['context_origin'] == 'recovered'
