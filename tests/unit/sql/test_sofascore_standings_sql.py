"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_standings.sql`` (#2829)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if str(_HERE.parents[2]) not in sys.path:
    sys.path.insert(0, str(_HERE.parents[2]))

import _sofascore_silver_sql as h  # noqa: E402
from scrapers.sofascore.camoufox_capture import normalize_standing  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_standings'


def _standing_row(standing_idx: int = 0, row_idx: int = 0, **over):
    payload = h.load_fixture_json('sofascore_season_76986_standings_total.json')
    st = payload['standings'][standing_idx]
    item = dict(st['rows'][row_idx])
    base = normalize_standing(item)
    base['group'] = st.get('name') or '__total__'
    base['team_id'] = str((item.get('team') or {}).get('id'))
    row = h.stamp_bronze(
        base, season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986'
    )
    row.update(over)
    return row


def test_contract_charter_and_fixture_groups():
    h.assert_contract_and_charter(TABLE)

    r_a = _standing_row(
        0, 0,
        promotion=None,
        promotion_json=json.dumps({'id': 804, 'text': 'Champions League'}, separators=(',', ':')),
    )
    r_b = _standing_row(1, 0, group='  ')  # blank group normalizes to '__total__'

    rows, _, rendered = h.run_sofascore_sql(TABLE, {'sofascore_league_table': [r_a, r_b]})
    assert '"group"' in rendered
    assert len(rows) == 2
    by_key = {(r['standing_group'], r['team_key']): r for r in rows}

    row_a = by_key[('Group A', '42')]
    assert row_a['league'] == 'SS-17'
    assert row_a['bronze_season'] == '2526'
    assert row_a['season_slug'] == '2526'
    assert row_a['team_id'] == 42
    assert row_a['team_id_raw'] == '42'
    assert row_a['team_name'] == 'Arsenal'
    assert row_a['position'] == 1
    assert row_a['matches_played'] == 2
    assert row_a['wins'] == 2
    assert row_a['goals_for'] == 5
    assert row_a['goals_against'] == 1
    assert row_a['goal_diff'] == 4
    assert row_a['points'] == 6
    assert row_a['promotion_json'] == '{"id":804,"text":"Champions League"}'
    assert row_a['context_origin'] == 'source'

    row_b = by_key[('__total__', '17')]
    assert row_b['team_name'] == 'Manchester City'


def test_legacy_null_team_id_retention_nullable_position_and_dedup():
    # Legacy row without team_id/source_* must survive via team_key = team and nullable position.
    legacy_null_id = _standing_row(
        0, 1,
        season='19/20',
        league='ENG-Premier League',
        source_tournament_id=None,
        source_season_id=None,
        group=None,
        team_id=None,
        team='Legacy Liverpool',
        position=None,
    )
    # Non-numeric team_id keeps team_key verbatim and yields NULL BIGINT team_id.
    non_numeric = _standing_row(
        0, 0,
        team_id='bad-id',
        team='Arsenal',
        _ingested_at=h.T0,
        _batch_id='b1',
    )
    # Dedup tiebreak by _ingested_at / _batch_id / raw_content_hash.
    dup_old = _standing_row(0, 0, pts=3, _ingested_at=h.T0, _batch_id='b1')
    dup_new = _standing_row(0, 0, pts=9, _ingested_at=h.T1, _batch_id='b2')
    null_ts_legacy = _standing_row(0, 0, pts=1, _ingested_at=None, _batch_id=None)

    rows, _, _ = h.run_sofascore_sql(
        TABLE,
        {'sofascore_league_table': [legacy_null_id, non_numeric, dup_old, dup_new, null_ts_legacy]},
    )
    by_key = {(r['league'], r['bronze_season'], r['team_key']): r for r in rows}
    assert set(by_key) == {
        ('ENG-Premier League', '19/20', 'Legacy Liverpool'),
        ('SS-17', '2526', 'bad-id'),
        ('SS-17', '2526', '42'),
    }

    leg = by_key[('ENG-Premier League', '19/20', 'Legacy Liverpool')]
    assert leg['standing_group'] == '__total__'
    assert leg['team_id'] is None
    assert leg['team_id_raw'] is None
    assert leg['position'] is None
    assert leg['source_tournament_id'] == '17'
    assert leg['source_season_id'] is None
    assert leg['season_slug'] == '1920'
    assert leg['context_origin'] == 'recovered'

    bad = by_key[('SS-17', '2526', 'bad-id')]
    assert bad['team_id'] is None
    assert bad['team_id_raw'] == 'bad-id'

    assert by_key[('SS-17', '2526', '42')]['points'] == 9
