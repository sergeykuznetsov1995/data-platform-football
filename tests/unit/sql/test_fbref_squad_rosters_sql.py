"""Offline unit tests for ``dags/sql/silver/fbref_squad_rosters.sql.j2`` (#2715)."""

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
    match_meta_row,
    run_fbref_sql,
    scope_row,
    squad_roster_row,
    standings_row,
    team_season_stats_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_squad_rosters'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_competition_and_combined_rules_and_per_club_batches():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='99', eligible_male=False),
            ],
            # Confirm squad_id 'sq_standings' via standings, 'sq_team' via team_stats,
            # 'sq_home' / 'sq_away' via match_meta, and 'sq_fem' ONLY in female competition.
            'fbref_standings': [
                standings_row(team_id='sq_standings', team='Standings FC'),
                standings_row(source_competition_id='99', team_id='sq_fem', team='Fem FC'),
            ],
            'fbref_team_stats': [
                team_season_stats_row(team_id='sq_team', squad='TeamStats FC'),
            ],
            'fbref_match_meta': [
                match_meta_row(home_team_id='sq_home', away_team_id='sq_away'),
            ],
            'fbref_squad_roster': [
                # 1. Competition-scoped row directly confirms 'sq_roster' (distinct batch b-sr-1)
                squad_roster_row(
                    squad_id='sq_roster',
                    source_competition_id='9',
                    source_table_id='stats_standard_9',
                    player='Player Roster',
                    player_id='pl000001',
                    nationality='br BRA',
                    age='22-015',
                    shirtnumber='10',
                    _batch_id='b-sr-1',
                    _ingested_at=T0,
                ),
                # 2. Combined rows (source_competition_id=None) for verified eligible_male clubs
                #    across distinct per-club batches (must all survive!)
                squad_roster_row(
                    squad_id='sq_roster',
                    source_competition_id=None,
                    league=None,
                    source_table_id='stats_standard_combined',
                    player='Player Combined Roster',
                    player_id='pl000002',
                    age='25',
                    shirtnumber='?',
                    _batch_id='b-sr-2',
                    _ingested_at=T0,
                ),
                squad_roster_row(
                    squad_id='sq_standings',
                    source_competition_id=None,
                    league=None,
                    source_table_id='stats_standard_combined',
                    player='Player Standings',
                    player_id=None,
                    _batch_id='b-sr-3',
                    _ingested_at=T0,
                ),
                squad_roster_row(
                    squad_id='sq_team',
                    source_competition_id=None,
                    league=None,
                    source_table_id='stats_standard_combined',
                    player='Player TeamStats',
                    player_id='pl000004',
                    _batch_id='b-sr-4',
                    _ingested_at=T0,
                ),
                squad_roster_row(
                    squad_id='sq_home',
                    source_competition_id=None,
                    league=None,
                    source_table_id='stats_standard_combined',
                    player='Player MatchMeta',
                    player_id='pl000005',
                    _batch_id='b-sr-5',
                    _ingested_at=T0,
                ),
                # 3. Dedup tie-breaker test: newer _ingested_at wins over older
                squad_roster_row(
                    squad_id='sq_away',
                    source_competition_id=None,
                    source_table_id='stats_standard_combined',
                    player='Player Away',
                    player_id='pl000006',
                    minutes=100,
                    _batch_id='b-old',
                    _ingested_at=T0,
                ),
                squad_roster_row(
                    squad_id='sq_away',
                    source_competition_id=None,
                    source_table_id='stats_standard_combined',
                    player='Player Away',
                    player_id='pl000006',
                    minutes=250,
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # 4. Excluded: female competition row & combined rows for female/unverified squads
                squad_roster_row(
                    squad_id='sq_fem',
                    source_competition_id='99',
                    source_table_id='stats_standard_99',
                    player='Female Scoped',
                    player_id='plfem001',
                ),
                squad_roster_row(
                    squad_id='sq_fem',
                    source_competition_id=None,
                    source_table_id='stats_standard_combined',
                    player='Female Combined',
                    player_id='plfem002',
                ),
                squad_roster_row(
                    squad_id='sq_unknown',
                    source_competition_id=None,
                    source_table_id='stats_standard_combined',
                    player='Unknown Combined',
                    player_id='plunk001',
                ),
            ],
        },
    )

    assert len(rows) == 6
    by_key = {(r['squad_id'], r['competition_scope'], r['player_key']): r for r in rows}

    r_comp = by_key[('sq_roster', '9', 'pl000001')]
    assert r_comp['is_combined'] is False
    assert r_comp['source_competition_id'] == '9'
    assert r_comp['league'] == 'ENG-Premier League'
    assert r_comp['nation_code'] == 'BRA'
    assert r_comp['nation_raw'] == 'br BRA'
    assert r_comp['age_years'] == 22
    assert r_comp['age_days'] == 15
    assert r_comp['shirt_number'] == 10
    assert r_comp['shirt_number_raw'] == '10'

    r_comb = by_key[('sq_roster', 'combined', 'pl000002')]
    assert r_comb['is_combined'] is True
    assert r_comb['source_competition_id'] is None
    assert r_comb['league'] is None
    assert r_comb['season'] == '2526'
    assert r_comb['age_years'] == 25
    assert r_comb['age_days'] is None
    assert r_comb['shirt_number'] is None
    assert r_comb['shirt_number_raw'] == '?'

    r_st = by_key[('sq_standings', 'combined', 'name:Player Standings')]
    assert r_st['player_id'] is None

    assert ('sq_team', 'combined', 'pl000004') in by_key
    assert ('sq_home', 'combined', 'pl000005') in by_key
    assert by_key[('sq_away', 'combined', 'pl000006')]['minutes'] == 250
    assert by_key[('sq_away', 'combined', 'pl000006')]['_bronze_batch_id'] == 'b-new'
