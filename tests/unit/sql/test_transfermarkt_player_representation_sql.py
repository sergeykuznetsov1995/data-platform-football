"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_player_representation.sql`` (#2850)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_player_representation'


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_business_key_without_source_capture_id_revisions_and_status():
    rows_in = [
        # Two captures with same business key but DIFFERENT source_capture_id collapse to 1 row
        h.stamp_obs(
            {
                'player_id': '555',
                'relation_type': ' agency ',
                'representative_key': ' rep-key-1 ',
                'representative_id': '901',
                'evidence_type': 'profile_link',
                'evidence_locator': 'old-loc',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
            batch_id='b-old',
            source_capture_id='src-cap-1',
        ),
        h.stamp_obs(
            {
                'player_id': '555',
                'relation_type': 'agency',
                'representative_key': 'rep-key-1',
                'representative_id': '901',
                'evidence_type': 'profile_link',
                'evidence_locator': 'new-loc',
            },
            observed_at=h.T1,
            ingested_at=h.T2,
            batch_id='b-new',
            source_capture_id='src-cap-2',
        ),
        # Different observed_at revision preserved separately; non-numeric representative_id -> NULL + raw
        h.stamp_obs(
            {
                'player_id': '555',
                'relation_type': 'agency',
                'representative_key': 'rep-key-1',
                'representative_id': 'family_member',
                'evidence_type': 'text_label',
                'observation_status': 'explicit_none',
                'status_reason': 'no_agency_id',
            },
            observed_at=h.T3,
            ingested_at=h.T3,
            batch_id='b-t3',
            source_capture_id='src-cap-3',
        ),
        # Filtered invalid rows
        h.stamp_obs({'player_id': 'bad', 'relation_type': 'agency', 'representative_key': 'k'}, observed_at=h.T1),
        h.stamp_obs({'player_id': '555', 'relation_type': ' ', 'representative_key': 'k'}, observed_at=h.T1),
        h.stamp_obs({'player_id': '555', 'relation_type': 'agency', 'representative_key': ''}, observed_at=h.T1),
        h.stamp_obs({'player_id': '555', 'relation_type': 'agency', 'representative_key': 'k'}, observed_at=None),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE, {'transfermarkt_player_representation_observations': rows_in}
    )
    by_obs = {r['observed_at']: r for r in rows}
    assert set(by_obs) == {h.T1, h.T3}

    r1 = by_obs[h.T1]
    assert r1['player_id'] == 555
    assert r1['player_id_raw'] == '555'
    assert r1['relation_type'] == 'agency'
    assert r1['representative_key'] == 'rep-key-1'
    assert r1['representative_id'] == 901
    assert r1['representative_id_raw'] == '901'
    assert r1['evidence_locator'] == 'new-loc'
    assert r1['_bronze_batch_id'] == 'b-new'
    assert r1['_bronze_source_capture_id'] == 'src-cap-2'

    r3 = by_obs[h.T3]
    assert r3['representative_id'] is None
    assert r3['representative_id_raw'] == 'family_member'
    assert r3['observation_status'] == 'explicit_none'
    assert r3['status_reason'] == 'no_agency_id'
    assert r3['_bronze_source_capture_id'] == 'src-cap-3'
