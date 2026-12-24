"""Offline DuckDB/sqlglot tests for ``dags/sql/silver/sofascore_cup_trees.sql`` (#2829)."""

from __future__ import annotations

from datetime import datetime
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if str(_HERE.parents[2]) not in sys.path:
    sys.path.insert(0, str(_HERE.parents[2]))

import _sofascore_silver_sql as h  # noqa: E402
from scrapers.sofascore.season_fields import parse_cup_trees  # noqa: E402

pytestmark = pytest.mark.unit
TABLE = 'sofascore_cup_trees'


def test_contract_charter_both_shapes_and_edge_cases():
    h.assert_contract_and_charter(TABLE)

    nodes_payload = h.load_fixture_json('sofascore_season_76986_cup_trees.json')
    rounds_payload = h.load_fixture_json('sofascore_cup_trees_rounds_shape.json')

    nodes_rows = [
        h.stamp_bronze(r, season='2526', league='SS-17', source_tournament_id='17', source_season_id='76986')
        for r in parse_cup_trees(nodes_payload, source_tournament_id='17', source_season_id='76986')
    ]
    rounds_rows = []
    for r in parse_cup_trees(rounds_payload, source_tournament_id='16', source_season_id='58210'):
        row = h.stamp_bronze(r, season='2026', league='SS-16', source_tournament_id='16', source_season_id='58210')
        ts = row.get('series_start_date_timestamp')
        if isinstance(ts, str):
            row['series_start_date_timestamp'] = int(datetime.fromisoformat(ts.replace('Z', '+00:00')).timestamp())
        rounds_rows.append(row)

    # Exercise venue_capacity fallback when stadium_capacity is NaN, "order" quoting, and dedup.
    edge_old = dict(rounds_rows[0])
    edge_old.update(
        cup_tree_id='tree-edge',
        node_id='node-edge',
        order=1,
        venue_id=1022.0,
        venue_stadium_capacity=float('nan'),
        venue_capacity=82500.0,
        _ingested_at=h.T0,
        _batch_id='b1',
    )
    edge_new = dict(edge_old)
    edge_new.update(
        order=4,
        _ingested_at=h.T1,
        _batch_id='b2',
    )

    rows, _, rendered = h.run_sofascore_sql(
        TABLE, {'sofascore_cup_trees': nodes_rows + rounds_rows + [edge_old, edge_new]}
    )
    assert '"order"' in rendered
    by_key = {(r['source_tournament_id'], r['source_season_id'], r['cup_tree_id'], r['node_id']): r for r in rows}

    assert ('17', '76986', '9001', '2') in by_key
    tree_node = by_key[('17', '76986', '9001', '2')]
    assert tree_node['children_json'] == '[1]'
    assert tree_node['parent_node_id'] is None

    edge = by_key[('16', '58210', 'tree-edge', 'node-edge')]
    assert edge['node_order'] == 4
    assert edge['venue_id'] == 1022
    assert edge['venue_capacity'] == 82500
    assert edge['_bronze_batch_id'] == 'b2'
    assert edge['participants_json'] is not None
