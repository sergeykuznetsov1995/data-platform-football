"""Offline unit tests for ``dags/sql/silver/fbref_standings.sql.j2`` (#2715)."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
import sys

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _bronze_alignment import collect_bronze_refs  # noqa: E402
from _fbref_silver_sql import (  # noqa: E402
    AUDIT,
    T0,
    assert_charter_compliant,
    assert_matches_core_schema,
    run_fbref_sql,
    scope_row,
    standings_row,
)

pytestmark = pytest.mark.unit
TABLE = 'fbref_standings'


def test_schema_charter_and_no_table_cells_scan():
    rows, trino_cols, rendered = run_fbref_sql(TABLE)
    assert rows == []
    assert 'fbref_table_cells' not in AUDIT.strip_sql(rendered).lower()
    assert set(collect_bronze_refs(rendered)) == {'fbref_target_scope', 'fbref_standings'}
    assert_matches_core_schema(TABLE, trino_cols)
    assert_charter_compliant(TABLE, trino_cols, rendered)


def test_latest_batch_anti_2097_multi_group_and_ties_to_draws():
    rows, _, _ = run_fbref_sql(
        TABLE,
        {
            'fbref_target_scope': [
                scope_row(source_competition_id='9', source_season_id='2025-2026'),
                scope_row(source_competition_id='99', eligible_male=False),
                scope_row(
                    source_competition_id='12',
                    control_run_id='other-run',
                ),
            ],
            'fbref_standings': [
                # Stale batch for (9, 2025-2026) — includes extra team that must NOT bloat output (#2097)
                standings_row(
                    team='Stale FC',
                    team_id='stale001',
                    _batch_id='b-old',
                    _ingested_at=T0,
                ),
                # Latest batch: group A with team_id
                standings_row(
                    source_table_id='results2025-202691_overall',
                    source_table_caption='Group A',
                    source_row_index=0,
                    team='Arsenal',
                    team_id='18bb7c10',
                    rank=1,
                    games=38,
                    wins=28,
                    ties=6,
                    losses=4,
                    goals_for=85,
                    goals_against=29,
                    goal_diff=56,
                    points=90,
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Latest batch: group B (same source_table_id, different caption) and NULL team_id -> name: key
                standings_row(
                    source_table_id='results2025-202691_overall',
                    source_table_caption='Group B',
                    source_row_index=1,
                    team='Arsenal',
                    team_id=None,
                    rank=2,
                    ties=8,
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Duplicate natural key inside latest batch -> lowest source_row_index wins when _ingested_at ties
                standings_row(
                    source_table_id='results2025-202691_overall',
                    source_table_caption=None,
                    source_row_index=2,
                    team='Chelsea',
                    team_id='cff3d9bb',
                    rank=3,
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                standings_row(
                    source_table_id='results2025-202691_overall',
                    source_table_caption=None,
                    source_row_index=5,
                    team='Chelsea',
                    team_id='cff3d9bb',
                    rank=99,
                    _batch_id='b-new',
                    _ingested_at=T0 + timedelta(hours=1),
                ),
                # Filtered out: female competition & other control_run_id
                standings_row(source_competition_id='99', team='Fem FC', team_id='fem00001'),
                standings_row(source_competition_id='12', team='Other Run FC', team_id='oth00001'),
            ],
        },
    )
    assert len(rows) == 3
    assert all(r['_bronze_batch_id'] == 'b-new' for r in rows)

    by_key = {(r['table_caption_key'], r['team_key']): r for r in rows}
    grp_a = by_key[('Group A', '18bb7c10')]
    assert grp_a['draws'] == 6
    assert grp_a['points'] == 90
    assert grp_a['season'] == '2526'

    grp_b = by_key[('Group B', 'name:Arsenal')]
    assert grp_b['team_id'] is None
    assert grp_b['draws'] == 8

    chelsea = by_key[('', 'cff3d9bb')]
    assert chelsea['source_row_index'] == 2
    assert chelsea['rank'] == 3
