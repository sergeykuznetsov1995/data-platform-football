"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/transfermarkt_referee_aggregates.sql`` (#2850)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import _transfermarkt_silver_sql as h  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'transfermarkt_referee_aggregates'

NINE_METRICS = [
    ('matches_officiated', '12', 12.0),
    ('yellow_cards', '45', 45.0),
    ('second_yellow_cards', '0', 0.0),
    ('direct_red_cards', '2', 2.0),
    ('penalties_awarded', '3', 3.0),
    ('average_yellow_cards', '3.75', 3.75),
    ('average_second_yellow_cards', '0.0', 0.0),
    ('average_direct_red_cards', '0.17', 0.17),
    ('average_penalties_awarded', '0.25', 0.25),
]


def test_contract_and_charter():
    h.assert_contract_and_charter(TABLE)


def test_eav_nine_metrics_upper_comp_explicit_none_and_bad_numbers():
    rows_in = [
        h.stamp_obs(
            {
                'referee_id': '700',
                'competition_id': ' ofb ',
                'edition_id': '2025',
                'metric': metric,
                'value': raw_val,
                'raw_value': raw_val,
                'source_row': 1,
                'source_column': metric,
            },
            observed_at=h.T0,
            ingested_at=h.T0,
            batch_id='m-old' if metric == 'matches_officiated' else 'm-ok',
        )
        for metric, raw_val, _ in NINE_METRICS
    ]
    # Duplicate for matches_officiated: newer _ingested_at wins (14 instead of 12)
    rows_in.append(
        h.stamp_obs(
            {
                'referee_id': '700',
                'competition_id': 'OFB',
                'edition_id': '2025',
                'metric': 'matches_officiated',
                'value': '14',
                'raw_value': '14',
                'source_row': 1,
                'source_column': 'matches_officiated',
            },
            observed_at=h.T0,
            ingested_at=h.T2,
            batch_id='m-new',
        )
    )
    # explicit_none / referees:dash preserved with metric_value IS NULL
    rows_in.append(
        h.stamp_obs(
            {
                'referee_id': '701',
                'competition_id': 'gb1',
                'edition_id': '2025',
                'metric': 'penalties_awarded',
                'value': '-',
                'raw_value': '-',
                'observation_status': 'explicit_none',
                'status_reason': 'referees:dash',
            },
            observed_at=h.T1,
            ingested_at=h.T1,
        )
    )
    # Non-finite / non-numeric strings coerced safely to NULL while keeping *_raw
    for idx, bad_val in enumerate(('NaN', 'inf', 'abc'), start=1):
        rows_in.append(
            h.stamp_obs(
                {
                    'referee_id': str(800 + idx),
                    'competition_id': 'es1',
                    'edition_id': '2025',
                    'metric': 'yellow_cards',
                    'value': bad_val,
                    'raw_value': bad_val,
                },
                observed_at=h.T1,
                ingested_at=h.T1,
            )
        )
    # Filtered invalid rows
    rows_in += [
        h.stamp_obs({'referee_id': 'bad', 'competition_id': 'GB1', 'edition_id': '2025', 'metric': 'yellow_cards'}, observed_at=h.T1),
        h.stamp_obs({'referee_id': '700', 'competition_id': ' ', 'edition_id': '2025', 'metric': 'yellow_cards'}, observed_at=h.T1),
        h.stamp_obs({'referee_id': '700', 'competition_id': 'GB1', 'edition_id': '', 'metric': 'yellow_cards'}, observed_at=h.T1),
        h.stamp_obs({'referee_id': '700', 'competition_id': 'GB1', 'edition_id': '2025', 'metric': ' '}, observed_at=h.T1),
        h.stamp_obs({'referee_id': '700', 'competition_id': 'GB1', 'edition_id': '2025', 'metric': 'yellow_cards'}, observed_at=None),
    ]

    rows, _, _ = h.run_transfermarkt_sql(
        TABLE, {'transfermarkt_referee_aggregate_observations': rows_in}
    )

    ref700 = {r['metric']: r for r in rows if r['referee_id'] == 700}
    assert set(ref700) == {m for m, _, _ in NINE_METRICS}
    for metric, raw_val, expected_num in NINE_METRICS:
        row = ref700[metric]
        assert row['competition_id'] == 'OFB'
        assert row['referee_id_raw'] == '700'
        if metric == 'matches_officiated':
            assert row['metric_value'] == 14.0
            assert row['metric_value_raw'] == '14'
            assert row['_bronze_batch_id'] == 'm-new'
        else:
            assert row['metric_value'] == expected_num
            assert row['metric_value_raw'] == raw_val

    dash = [r for r in rows if r['referee_id'] == 701]
    assert len(dash) == 1
    assert dash[0]['competition_id'] == 'GB1'
    assert dash[0]['competition_id_raw'] == 'gb1'
    assert dash[0]['metric_value'] is None
    assert dash[0]['metric_value_raw'] == '-'
    assert dash[0]['raw_value'] == '-'
    assert dash[0]['observation_status'] == 'explicit_none'
    assert dash[0]['status_reason'] == 'referees:dash'

    for idx, bad_val in enumerate(('NaN', 'inf', 'abc'), start=1):
        bad_row = [r for r in rows if r['referee_id'] == 800 + idx]
        assert len(bad_row) == 1
        assert bad_row[0]['metric_value'] is None
        assert bad_row[0]['metric_value_raw'] == bad_val
        assert bad_row[0]['raw_value'] == bad_val
