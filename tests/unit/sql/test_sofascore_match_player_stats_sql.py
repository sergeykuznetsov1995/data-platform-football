"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_player_stats.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_player_stats'


def _player_stat_rows(season: str = '2526', **over):
    lu = h.load_fixture_json('sofascore_event_14023925_lineups.json')
    ev = h.load_fixture_json('sofascore_event_14023925.json')
    out = []
    for raw in SofaScoreScraper._flatten_event_player_stats_from_lineups('14023925', lu, ev):
        r = h.stamp_bronze(
            raw, season=season, league='SS-17', source_tournament_id='17', source_season_id='76986'
        )
        r.update(over)
        out.append(r)
    return out


def _rating_row(match_id: str, player_id: str, rating: float, season: str = '2526', **over):
    row = h.stamp_bronze(
        {'match_id': match_id, 'player_id': player_id, 'rating': rating},
        season=season, league='SS-17', source_tournament_id='17', source_season_id='76986',
    )
    row.update(over)
    return row


def test_contract_charter_and_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_event_player_stats': _player_stat_rows('2526') + _player_stat_rows('2425')},
        partition_scope="season IN ('2526')",
    )
    assert len(rows) == 4
    assert all(r['bronze_season'] == '2526' for r in rows)


def test_per_season_rating_coalesce_and_legacy_orphan_preservation():
    stats = _player_stat_rows('2526')
    # Player 0: keeps primary rating; Player 1: NULL rating recovered from player_ratings in 2526;
    # Player 2: NULL rating, only has rating in 2425 (must NOT cross-season join -> 'none');
    # Player 3: legacy orphan without source_tournament_id/source_season_id, league='ENG-Premier League'.
    stats[1]['rating'] = None
    stats[2]['rating'] = None
    stats[3]['rating'] = None
    stats[3]['source_tournament_id'] = None
    stats[3]['source_season_id'] = None
    stats[3]['league'] = 'ENG-Premier League'

    ratings = [
        _rating_row('14023925', str(stats[1]['player_id']), 7.1, season='2526', _ingested_at=h.T0, _batch_id='r1'),
        _rating_row('14023925', str(stats[1]['player_id']), 8.2, season='2526', _ingested_at=h.T1, _batch_id='r2'),
        # Newer NULL rating must override older 6.5 (no resurrection of stale rating)
        _rating_row('14023925', str(stats[2]['player_id']), 6.5, season='2526', _ingested_at=h.T0, _batch_id='r0'),
        _rating_row('14023925', str(stats[2]['player_id']), None, season='2526', _ingested_at=h.T1, _batch_id='r1'),
        _rating_row('14023925', str(stats[2]['player_id']), 9.0, season='2425'),
    ]

    rows, _, _ = h.run_sofascore_sql(
        TABLE, {'sofascore_event_player_stats': stats, 'sofascore_player_ratings': ratings}
    )
    by_pid = {r['player_id']: r for r in rows}
    assert len(by_pid) == 4  # zero fan-out and all orphans retained (no events join)

    p0 = by_pid[int(stats[0]['player_id'])]
    assert p0['rating_source'] == 'event_player_stats'

    p1 = by_pid[int(stats[1]['player_id'])]
    assert p1['rating'] == pytest.approx(8.2)
    assert p1['rating_source'] == 'player_ratings'

    p2 = by_pid[int(stats[2]['player_id'])]
    assert p2['rating'] is None
    assert p2['rating_source'] == 'none'

    p3 = by_pid[int(stats[3]['player_id'])]
    assert p3['source_tournament_id'] == '17'
    assert p3['source_season_id'] is None
    assert p3['context_origin'] == 'recovered'
