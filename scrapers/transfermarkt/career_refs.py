"""Bronze/ops table constants retained for shared maintenance snapshot guards."""
from __future__ import annotations

TABLE = 'iceberg.ops.transfermarkt_career_capture_refs_v1'
ANCHORS_TABLE = 'iceberg.ops.transfermarkt_career_snapshot_anchors_v1'
NATIVE_TABLES = frozenset({
    'transfermarkt_market_value_points',
    'transfermarkt_transfer_events',
})
LEGACY_TABLES = {
    'transfermarkt_market_value_points': 'transfermarkt_market_value_history',
    'transfermarkt_transfer_events': 'transfermarkt_transfers',
}

__all__ = ['ANCHORS_TABLE', 'LEGACY_TABLES', 'NATIVE_TABLES', 'TABLE']
