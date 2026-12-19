"""Offline unit tests for the 5 player/keeper seasonal FBref Silver SQL templates (#2715)."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
import sys

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _fbref_silver_sql import (  # noqa: E402
    T0,
    assert_charter_compliant,
    assert_matches_core_schema,
    keeper_season_row,
    player_season_misc_row,
    player_season_playingtime_row,
    player_season_shooting_row,
    player_season_stats_row,
    run_fbref_sql,
    scope_row,
)

pytestmark = pytest.mark.unit

PLAYER_TABLES = (
    ('fbref_player_season_stats', 'fbref_player_stats', player_season_stats_row),
    ('fbref_player_season_shooting', 'fbref_player_shooting', player_season_shooting_row),
    ('fbref_player_season_misc', 'fbref_player_misc', player_season_misc_row),
    ('fbref_player_season_playing_time', 'fbref_player_playingtime', player_season_playingtime_row),
    ('fbref_keeper_season_stats', 'fbref_keeper_keeper', keeper_season_row),
)


@pytest.mark.parametrize(('silver_table', 'bronze_table', 'builder'), PLAYER_TABLES)
def test_schema_and_charter_compliance(silver_table, bronze_table, builder):
    rows, trino_cols, rendered = run_fbref_sql(silver_table)
    assert rows == []
    assert_matches_core_schema(silver_table, trino_cols)
    assert_charter_compliant(silver_table, trino_cols, rendered)


@pytest.mark.parametrize(('silver_table', 'bronze_table', 'builder'), PLAYER_TABLES)
def test_latest_batch_anti_2097_scope_and_multi_squad(silver_table, bronze_table, builder):
    rows, _, _ = run_fbref_sql(
        silver_table,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='99', eligible_male=False),
                scope_row(source_competition_id='12', control_run_id='other-run'),
            ],
            bronze_table: [
                # Stale batch for (9, 2025-2026) — must NOT bloat output (#2097)
                builder(
                    player='Stale Player',
                    player_id='stale001',
                    squad='Old Club',
                    _batch_id='b-old',
                    _ingested_at=T0,
                ),
                # Latest batch: same player across two squads in same season -> both kept
                builder(
                    player='Bukayo Saka',
                    player_id='bc7dc64d',
                    squad='Arsenal',
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                builder(
                    player='Bukayo Saka',
                    player_id='bc7dc64d',
                    squad='Loan Club',
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Latest batch: missing player_id -> 'name:' fallback
                builder(
                    player='No ID Player',
                    player_id=None,
                    squad='Chelsea',
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Filtered out: female competition & other control_run_id
                builder(source_competition_id='99', player='Fem Player', player_id='fem00001'),
                builder(source_competition_id='12', player='Other Run', player_id='oth00001'),
            ],
        },
    )
    assert len(rows) == 3
    assert all(r['_bronze_batch_id'] == 'b-new' for r in rows)
    assert {(r['player_key'], r['squad']) for r in rows} == {
        ('bc7dc64d', 'Arsenal'),
        ('bc7dc64d', 'Loan Club'),
        ('name:No ID Player', 'Chelsea'),
    }


def test_all_varchar_try_cast_and_raw_twins_edge_cases():
    # stats: commas, float-formatted born/mp, bad text -> NULL + nation/age parsing
    rows_stats, _, _ = run_fbref_sql(
        'fbref_player_season_stats',
        {
            'fbref_target_scope': [scope_row()],
            'fbref_player_stats': [
                player_season_stats_row(
                    nation='  pt POR ',
                    age='25',
                    born='2000.0',
                    mp='38.0',
                    min='3,420',
                    gls='bad',
                    **{'g+a_1': '0.95'},
                ),
                player_season_stats_row(
                    player='Bad Age',
                    player_id='bad00001',
                    nation='invalid',
                    age='bad-age',
                    born='n/a',
                ),
            ],
        },
    )
    by_id = {r['player_key']: r for r in rows_stats}
    ok = by_id['bc7dc64d']
    assert ok['nation_code'] == 'POR'
    assert ok['nation_raw'] == '  pt POR '
    assert ok['age_years'] == 25
    assert ok['age_days'] is None
    assert ok['birth_year'] == 2000
    assert ok['matches_played'] == 38
    assert ok['minutes'] == 3420
    assert ok['goals'] is None
    assert ok['goals_assists_per90'] == pytest.approx(0.95)

    bad = by_id['bad00001']
    assert bad['nation_code'] is None
    assert bad['nation_raw'] == 'invalid'
    assert bad['age_years'] is None
    assert bad['age_days'] is None
    assert bad['age_raw'] == 'bad-age'
    assert bad['birth_year'] is None

    # playing_time: signed + Unicode minus values
    rows_pt, _, _ = run_fbref_sql(
        'fbref_player_season_playing_time',
        {
            'fbref_target_scope': [scope_row()],
            'fbref_player_playingtime': [
                player_season_playingtime_row(
                    **{'+/-': '−12', '+/-90': '−0.45', 'on-off': '+0.33'}
                ),
            ],
        },
    )
    assert rows_pt[0]['plus_minus'] == -12
    assert rows_pt[0]['plus_minus_per90'] == pytest.approx(-0.45)
    assert rows_pt[0]['on_off_per90'] == pytest.approx(0.33)

    # keeper: save%_1 and comma min
    rows_kp, _, _ = run_fbref_sql(
        'fbref_keeper_season_stats',
        {
            'fbref_target_scope': [scope_row()],
            'fbref_keeper_keeper': [
                keeper_season_row(min='3,420', **{'save%_1': '33.3'}),
            ],
        },
    )
    assert rows_kp[0]['minutes'] == 3420
    assert rows_kp[0]['pk_save_pct'] == pytest.approx(33.3)
