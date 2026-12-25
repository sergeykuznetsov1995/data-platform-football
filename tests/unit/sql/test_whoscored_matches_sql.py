"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/whoscored_matches.sql.j2`` (#2862)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _whoscored_silver_c2_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'whoscored_matches'


def _match_row(**over):
    base = h.parsed_match_1946345().matches.rows[0]
    return h.stamp_bronze(
        base,
        gen_col='_game_batch_id',
        gen_batch_id='ws2-match-1',
        **over,
    )


def _sched_row(**over):
    base = {
        'league': 'ENG-Premier League',
        'season': '2526',
        'game_id': 1946345,
        'region_id': 252,
        'tournament_id': 2,
        'source_season_id': 10743,
        'stage_id': 24533,
    }
    return h.stamp_bronze(base, gen_col='_scope_batch_id', gen_batch_id='wss2-1', **over)


def _manifest_row(**over):
    base = {
        'league': 'ENG-Premier League',
        'season': '2526',
        'game_id': 1946345,
        'batch_id': 'ws2-match-1',
        'state': 'success',
        'raw_uri': 's3://bronze/raw/match-1946345.html.gz',
        'is_opta': True,
        'is_final': True,
        'dataset_statuses_json': json.dumps({
            'events': 'available',
            'lineups': 'available',
            'formations': 'available',
            'substitutions': 'empty',
            'player_match_stats': 'available',
            'team_match_stats': 'missing',
        }),
        'completed_at': h.T1,
        'fetched_at': h.T0,
    }
    return h.stamp_bronze(base, **over)


def test_contract_charter_and_or_partition_pruning():
    h.assert_contract_and_charter(TABLE)

    m_keep_1 = _match_row(league='ENG-Premier League', season='2526', game_id=1)
    m_keep_2 = _match_row(league='ESP-LaLiga', season='2526', game_id=2)
    m_drop = _match_row(league='ESP-LaLiga', season='2425', game_id=3)
    m_legacy = _match_row(league='ENG-Premier League', season='2526', game_id=4, _game_batch_id=None)

    or_scope = "(league = 'ENG-Premier League' AND season IN ('2526')) OR (league = 'ESP-LaLiga' AND season IN ('2526'))"
    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {
            'whoscored_matches_current': [m_keep_1, m_keep_2, m_drop, m_legacy],
            'whoscored_schedule_current': [_sched_row(game_id=1), _sched_row(league='ESP-LaLiga', game_id=2)],
            'whoscored_match_ingest_manifest': [_manifest_row(game_id=1)],
        },
        partition_scope=or_scope,
    )
    assert sorted(r['game_id'] for r in rows) == [1, 2]


def test_manifest_exact_batch_no_mixing_fallback_and_malformed_json():
    # Game 10: exact match mb has dataset_statuses_json=NULL & is_opta=False; newer ml has events=available & is_opta=True.
    # Must NOT mix fields from mb and ml: has_events MUST stay False, is_opta MUST stay False.
    m_exact = _match_row(game_id=10, _game_batch_id='ws2-exact-10', status=None, status_code=6)
    mb_10 = _manifest_row(
        game_id=10, batch_id='ws2-exact-10', is_opta=False, is_final=True,
        dataset_statuses_json=None, completed_at=h.T0,
    )
    ml_10 = _manifest_row(
        game_id=10, batch_id='ws2-newer-10', is_opta=True, is_final=False,
        dataset_statuses_json='{"events": "available"}', completed_at=h.T2,
    )

    # Game 20: no exact match -> fallback to latest valid ws2 success manifest (ignoring failed/non-ws2/null raw_uri).
    m_fb = _match_row(game_id=20, _game_batch_id='ws2-missing-20')
    mf_20_good = _manifest_row(
        game_id=20, batch_id='ws2-fb-20', is_opta=True, is_final=True,
        dataset_statuses_json='{"events": "available", "lineups": "available", "formations": "empty"}',
        completed_at=h.T1,
    )
    mf_20_bad_state = _manifest_row(game_id=20, batch_id='ws2-fail-20', state='failed', completed_at=h.T2)
    mf_20_legacy = _manifest_row(game_id=20, batch_id='legacy-20', completed_at=h.T2)
    mf_20_no_uri = _manifest_row(game_id=20, batch_id='ws2-nouri-20', raw_uri=None, completed_at=h.T2)

    # Game 30: malformed JSON in manifest -> all has_* flags FALSE, row still preserved.
    m_bad_json = _match_row(game_id=30, _game_batch_id='ws2-badjson-30')
    mf_30 = _manifest_row(game_id=30, batch_id='ws2-badjson-30', dataset_statuses_json='{not valid json')

    # Game 40: real match with duplicate schedule & manifest rows -> no fan-out.
    m_real = _match_row()
    sc_old = _sched_row(stage_id=1, _ingested_at=h.T0)
    sc_new = _sched_row(stage_id=24533, _ingested_at=h.T1)
    mf_real_old = _manifest_row(is_final=False, completed_at=h.T0, _batch_id='m-0')
    mf_real_new = _manifest_row(is_final=True, completed_at=h.T1, _batch_id='m-1')

    rows, _, _ = h.run_whoscored_sql(
        TABLE,
        {
            'whoscored_matches_current': [m_exact, m_fb, m_bad_json, m_real],
            'whoscored_schedule_current': [sc_old, sc_new],
            'whoscored_match_ingest_manifest': [
                mb_10, ml_10,
                mf_20_good, mf_20_bad_state, mf_20_legacy, mf_20_no_uri,
                mf_30,
                mf_real_old, mf_real_new,
            ],
        },
    )
    by_id = {r['game_id']: r for r in rows}
    assert set(by_id) == {10, 20, 30, 1946345}

    # v8 match_status NULL preserved and NO mixing of mb + ml
    r10 = by_id[10]
    assert r10['match_status'] is None
    assert r10['status_code'] == 6
    assert r10['is_opta'] is False
    assert r10['is_final'] is True
    assert r10['has_events'] is False

    # fallback picks only valid ws2 success manifest with raw_uri
    r20 = by_id[20]
    assert r20['is_opta'] is True
    assert r20['has_events'] is True
    assert r20['has_lineups'] is True
    assert r20['has_formations'] is False

    # malformed JSON handled gracefully
    r30 = by_id[30]
    assert (r30['has_events'], r30['has_lineups'], r30['has_formations']) == (False, False, False)

    # real fixture enriched from latest schedule & manifest without fan-out
    rr = by_id[1946345]
    assert (rr['region_id'], rr['tournament_id'], rr['source_season_id'], rr['stage_id']) == (252, 2, 10743, 24533)
    assert rr['is_final'] is True
    assert rr['has_events'] is True
    assert rr['has_substitutions'] is False
    assert rr['has_player_match_stats'] is True
    assert rr['has_team_match_stats'] is False
