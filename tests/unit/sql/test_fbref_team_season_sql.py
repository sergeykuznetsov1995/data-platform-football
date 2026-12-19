"""Offline unit tests for the 4 team seasonal FBref Silver SQL templates (#2715)
plus full 19-table FBref Charter §8 completeness verification."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
import sys

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _fbref_silver_sql import (  # noqa: E402
    AUDIT,
    SCHEMA,
    T0,
    assert_charter_compliant,
    assert_matches_core_schema,
    run_fbref_sql,
    scope_row,
    sql_path,
    team_season_misc_row,
    team_season_playingtime_row,
    team_season_shooting_row,
    team_season_stats_row,
)

pytestmark = pytest.mark.unit

TEAM_TABLES = (
    ('fbref_team_season_stats', 'fbref_team_stats', team_season_stats_row),
    ('fbref_team_season_shooting', 'fbref_team_shooting', team_season_shooting_row),
    ('fbref_team_season_misc', 'fbref_team_misc', team_season_misc_row),
    ('fbref_team_season_playing_time', 'fbref_team_playingtime', team_season_playingtime_row),
)


@pytest.mark.parametrize(('silver_table', 'bronze_table', 'builder'), TEAM_TABLES)
def test_schema_and_charter_compliance(silver_table, bronze_table, builder):
    rows, trino_cols, rendered = run_fbref_sql(silver_table)
    assert rows == []
    assert_matches_core_schema(silver_table, trino_cols)
    assert_charter_compliant(silver_table, trino_cols, rendered)


@pytest.mark.parametrize(('silver_table', 'bronze_table', 'builder'), TEAM_TABLES)
def test_latest_batch_anti_2097_scope_and_team_key_fallback(
    silver_table, bronze_table, builder
):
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
                    squad='Stale FC',
                    team_id='stale001',
                    _batch_id='b-old',
                    _ingested_at=T0,
                ),
                # Latest batch: team_id present
                builder(
                    squad='Arsenal',
                    team_id='18bb7c10',
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Latest batch: missing team_id -> 'name:' fallback
                builder(
                    squad='Chelsea',
                    team_id=None,
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Filtered out: female competition & other control_run_id
                builder(source_competition_id='99', squad='Fem FC', team_id='fem00001'),
                builder(source_competition_id='12', squad='Other FC', team_id='oth00001'),
            ],
        },
    )
    assert len(rows) == 2
    assert all(r['_bronze_batch_id'] == 'b-new' for r in rows)
    assert {r['team_key'] for r in rows} == {'18bb7c10', 'name:Chelsea'}


def test_team_misc_double_penalties_cast_to_integer():
    rows, _, _ = run_fbref_sql(
        'fbref_team_season_misc',
        {
            'fbref_target_scope': [scope_row()],
            'fbref_team_misc': [
                team_season_misc_row(pkwon=7.0, pkcon=3.0, **{'2crdy': 2}),
            ],
        },
    )
    assert len(rows) == 1
    assert rows[0]['penalties_won'] == 7
    assert rows[0]['penalties_conceded'] == 3
    assert rows[0]['second_yellow_cards'] == 2


def test_all_19_fbref_core_tables_exist_and_have_zero_charter_findings():
    declared = sorted(SCHEMA['tables'])
    assert len(declared) == 19
    for table in declared:
        path = sql_path(table)
        assert path.exists(), f'Missing Silver SQL template for {table}: {path}'
        assert AUDIT.audit_file(path) == [], f'Charter findings for {table}'
