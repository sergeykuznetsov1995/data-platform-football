"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_national_career.sql`` (#2850)."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_national_career'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_wide_pivot_zero_vs_null_dedup_and_coherent_lineage():
    rows_in = [
        # Stale duplicate for appearances at T0 dropped
        h.stamp_obs(
            {
                'player_id': '10',
                'national_team_id': '3262',
                'period': ' total ',
                'metric': 'appearances',
                'metric_value': 999,
                'shirt_number': 10,
                'is_captain': True,
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='stale-apps',
            source_capture_id='cap-stale',
        ),
        # Winning appearances row at T0 (newer _ingested_at)
        h.stamp_obs(
            {
                'player_id': '10',
                'national_team_id': '3262',
                'period': 'total',
                'metric': 'appearances',
                'metric_value': 120,
                'shirt_number': 10,
                'is_captain': True,
                'national_debut': date(2015, 6, 1),
                'national_last_game': None,
                'national_career_status': 'active',
                'source_url': 'https://tm/nat/10',
            },
            observed_at=h.T0,
            ingested_at=h.T1,
            batch_id='win-apps',
            source_capture_id='cap-apps',
        ),
        # Matching goals row = 0 (must NOT become NULL!)
        h.stamp_obs(
            {
                'player_id': '10',
                'national_team_id': '3262',
                'period': 'total',
                'metric': ' GOALS ',
                'metric_value': 0,
                'shirt_number': None,
                'is_captain': False,
                'national_debut': None,
                'national_last_game': date(2026, 11, 15),
                'national_career_status': None,
                'source_url': None,
            },
            observed_at=h.T0,
            ingested_at=h.T2,
            batch_id='win-goals',
            source_capture_id='cap-goals',
        ),
        # Separate revision at T3 with ONLY appearances=0 (goals must stay NULL!)
        h.stamp_obs(
            {
                'player_id': '10',
                'national_team_id': '3262',
                'period': 'total',
                'metric': 'appearances',
                'metric_value': 0,
                'observation_status': 'explicit_none',
                'status_reason': 'no_goals_row',
            },
            observed_at=h.T3,
            ingested_at=h.T3,
            batch_id='rev-t3',
            source_capture_id='cap-t3',
        ),
        # Unsupported metric ignored
        h.stamp_obs(
            {
                'player_id': '10',
                'national_team_id': '3262',
                'period': 'total',
                'metric': 'minutes',
                'metric_value': 5000,
            },
            observed_at=h.T0,
            ingested_at=h.T5,
        ),
        # Filtered invalid keys
        h.stamp_obs({'player_id': 'bad', 'national_team_id': '3262', 'period': 'total', 'metric': 'goals', 'metric_value': 1}),
        h.stamp_obs({'player_id': '10', 'national_team_id': 'bad', 'period': 'total', 'metric': 'goals', 'metric_value': 1}),
        h.stamp_obs({'player_id': '10', 'national_team_id': '3262', 'period': ' ', 'metric': 'goals', 'metric_value': 1}),
        h.stamp_obs({'player_id': '10', 'national_team_id': '3262', 'period': 'total', 'metric': 'goals', 'metric_value': 1}, observed_at=None),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE, {'transfermarkt_national_career_aggregate_observations': rows_in}
    )
    by_obs = {r['observed_at']: r for r in rows}
    assert set(by_obs) == {h.T0, h.T3}

    r0 = by_obs[h.T0]
    assert r0['player_id'] == 10
    assert r0['player_id_raw'] == '10'
    assert r0['national_team_id'] == 3262
    assert r0['national_team_id_raw'] == '3262'
    assert r0['period'] == 'total'
    assert r0['appearances'] == 120
    assert r0['goals'] == 0
    # Fallback metadata merged from non-null sibling row
    assert r0['shirt_number'] == 10
    assert r0['national_debut'] == date(2015, 6, 1)
    assert r0['national_last_game'] == date(2026, 11, 15)
    assert r0['national_career_status'] == 'active'
    assert r0['source_url'] == 'https://tm/nat/10'
    # Lineage and is_captain come coherently from winning row (win-goals at T2)
    assert r0['is_captain'] is False
    assert r0['_bronze_batch_id'] == 'win-goals'
    assert r0['_bronze_source_capture_id'] == 'cap-goals'

    r3 = by_obs[h.T3]
    assert r3['appearances'] == 0
    assert r3['goals'] is None
    assert r3['observation_status'] == 'explicit_none'
    assert r3['status_reason'] == 'no_goals_row'
