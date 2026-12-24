"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_match_incidents.sql.j2`` (#2828)."""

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
TABLE = 'sofascore_match_incidents'


def _incident_rows(season: str = '2526'):
    payload = h.load_fixture_json('sofascore_event_14023925_incidents.json')
    out = []
    for raw in SofaScoreScraper._flatten_incidents('14023925', payload):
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
        {'sofascore_incidents': _incident_rows('2526') + _incident_rows('2425')},
        partition_scope="season IN ('2526')",
    )
    assert len(rows) == 4
    assert all(r['bronze_season'] == '2526' for r in rows)


def test_all_eight_types_quoted_from_and_coalesce():
    base = _incident_rows('2526')
    # Extend with the remaining incident types and quoted "from" + legacy sub names.
    extra_types = [
        'goal', 'card', 'substitution', 'period',
        'injuryTime', 'varDecision', 'penaltyShootout', 'inGamePenalty',
    ]
    synthetic = []
    for idx, itype in enumerate(extra_types):
        row = dict(
            base[0],
            incident_id=f'inc-{idx}',
            incident_order=idx,
            incident_type=itype,
            time=10 + idx,
            **{'from': 'penalty' if itype == 'goal' else None},
            player_in_name=None if itype == 'substitution' else None,
            player_name_in='Sub In Legacy' if itype == 'substitution' else None,
            player_out_name='',
            player_name_out='Sub Out Legacy' if itype == 'substitution' else None,
        )
        synthetic.append(row)
    dup = dict(synthetic[0], _ingested_at=h.T1, _batch_id='b-new', home_score=3)
    synthetic.append(dup)

    rows, _, rendered = h.run_sofascore_sql(TABLE, {'sofascore_incidents': synthetic})
    assert '"from"' in rendered
    assert {r['incident_type'] for r in rows} == set(extra_types)
    by_type = {r['incident_type']: r for r in rows}
    assert by_type['goal']['incident_from'] == 'penalty'
    assert by_type['goal']['home_score'] == 3
    assert by_type['goal']['minute'] == 10
    assert by_type['substitution']['player_in_name'] == 'Sub In Legacy'
    assert by_type['substitution']['player_out_name'] == 'Sub Out Legacy'
