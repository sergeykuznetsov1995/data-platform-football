"""Offline unit tests for ``dags/sql/silver/fbref_match_events.sql.j2`` (#2714)."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
import sys

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _fbref_silver_sql import (  # noqa: E402
    DEFAULT_RUN_ID,
    T0,
    assert_charter_compliant,
    assert_matches_core_schema,
    event_row,
    render_fbref_sql,
    run_fbref_sql,
    scope_row,
    team_stats_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_match_events'


def test_schema_and_charter_compliance():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_latest_batch_per_match_minute_parse_and_deterministic_ordinal():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [scope_row()],
            'fbref_match_team_stats': [team_stats_row(match_id='abcd1234')],
            'fbref_match_events': [
                # Old batch has 3 events including an extra phantom row; must not mix!
                event_row(
                    match_id='abcd1234',
                    minute='10',
                    event_type='goal',
                    player='Old Phantom',
                    _batch_id='b-ev-old',
                    _ingested_at=T0,
                ),
                event_row(
                    match_id='abcd1234',
                    minute='90+3',
                    event_type='yellow_card',
                    player='Player B',
                    player_id='p2',
                    _batch_id='b-ev-new',
                    _ingested_at=T0 + timedelta(minutes=10),
                ),
                event_row(
                    match_id='abcd1234',
                    minute='45+2',
                    event_type='goal',
                    player='Player A',
                    player_id='p1',
                    _batch_id='b-ev-new',
                    _ingested_at=T0 + timedelta(minutes=10),
                ),
                event_row(
                    match_id='abcd1234',
                    minute='bad',
                    event_type='penalty',
                    player='Shootout Player',
                    player_id='p3',
                    _batch_id='b-ev-new',
                    _ingested_at=T0 + timedelta(minutes=10),
                ),
                # Orphan match -> fenced out
                event_row(
                    match_id='orphan99',
                    minute='15',
                    event_type='goal',
                    _batch_id='b-orphan',
                ),
            ],
        },
    )
    rows_sorted = sorted(rows, key=lambda r: r['event_ordinal'])
    assert [r['event_ordinal'] for r in rows_sorted] == [1, 2, 3]
    assert all(r['_bronze_batch_id'] == 'b-ev-new' for r in rows_sorted)
    assert all(r['player_name'] != 'Old Phantom' for r in rows_sorted)

    e1, e2, e3 = rows_sorted
    assert (e1['minute'], e1['added_minute'], e1['minute_raw']) == (45, 2, '45+2')
    assert (e2['minute'], e2['added_minute'], e2['minute_raw']) == (90, 3, '90+3')
    assert (e3['minute'], e3['added_minute'], e3['minute_raw']) == (None, None, 'bad')


def test_season_slugs_double_predicate():
    rows, _, sql = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='20', source_season_id='2025'),
            ],
            'fbref_match_team_stats': [
                team_stats_row(match_id='m1', source_competition_id='9', source_season_id='2025-2026', season=2025),
                team_stats_row(match_id='m2', source_competition_id='20', source_season_id='2025', season=2025),
            ],
            'fbref_match_events': [
                event_row(match_id='m1', source_competition_id='9', source_season_id='2025-2026', season=2025),
                event_row(match_id='m2', source_competition_id='20', source_season_id='2025', season=2025),
            ],
        },
        season_slugs=['2526'],
    )
    assert '.season IN (2025)' in sql
    assert [(r['match_id'], r['season']) for r in rows] == [('m1', '2526')]
    assert '.season IN (2020, 2021)' in render_fbref_sql(
        TABLE, control_run_id=DEFAULT_RUN_ID, season_slugs=['2021']
    )
