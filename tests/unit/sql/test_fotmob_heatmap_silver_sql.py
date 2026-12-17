"""FotMob Silver heatmap family (#2694): SQL templates transpiled Trino -> DuckDB."""
from __future__ import annotations

import importlib.util
import os
import sys
from datetime import datetime
from pathlib import Path

import pytest
import yaml

sqlglot = pytest.importorskip('sqlglot')
duckdb = pytest.importorskip('duckdb')

ROOT = Path(__file__).resolve().parents[3]
SILVER = ROOT / 'dags' / 'sql' / 'silver'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'fotmob_silver' / 'core_schema.yaml'

_DAGS_DIR = ROOT / 'dags'
if str(_DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(_DAGS_DIR))
os.environ.setdefault('MEDALLION_CONFIG_DIR', str(ROOT / 'configs' / 'medallion'))

pytestmark = pytest.mark.unit

TABLES = ('fotmob_match_heatmaps', 'fotmob_match_heatmap_points')
DUCKDB_TYPES = {
    'bigint': 'BIGINT',
    'integer': 'INTEGER',
    'double': 'DOUBLE',
    'boolean': 'BOOLEAN',
    'varchar': 'VARCHAR',
    'timestamp(6)': 'TIMESTAMP',
}
T1 = datetime(2026, 12, 14, 20, 0, 0)
T2 = datetime(2026, 12, 15, 20, 0, 0)


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_2694', ROOT / 'scripts' / 'audit_silver_charter.py',
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))


def _duckdb_sql(table: str) -> str:
    from utils.medallion_config import render_sql_template

    rendered = render_sql_template(
        SILVER / f'{table}.sql.j2',
        fotmob_calendar_scope='TRUE',
        fotmob_payload_scope='TRUE',
        fotmob_heatmap_scope='TRUE',
    )
    assert '{{' not in rendered
    sql = sqlglot.transpile(rendered, read='trino', write='duckdb')[0]
    return sql.replace('iceberg.bronze.', 'bronze.')


def _make_db():
    con = duckdb.connect()
    con.execute('CREATE SCHEMA bronze')
    con.execute("""
        CREATE TABLE bronze.fotmob_matches_current (
            competition_id BIGINT,
            source_season_key VARCHAR,
            match_id BIGINT,
            _observed_at TIMESTAMP,
            _ingested_at TIMESTAMP
        )
    """)
    con.execute("""
        CREATE TABLE bronze.fotmob_match_payloads_current (
            competition_id VARCHAR,
            source_season_key VARCHAR,
            match_id BIGINT,
            _target_batch_id VARCHAR,
            _payload_sha256 VARCHAR,
            _observed_at TIMESTAMP,
            _ingested_at TIMESTAMP
        )
    """)
    con.execute("""
        CREATE TABLE bronze.fotmob_heatmap_assets_current (
            competition_id BIGINT,
            source_season_key VARCHAR,
            match_id BIGINT,
            heatmap_url VARCHAR,
            canonical_url VARCHAR,
            target_key VARCHAR,
            observed_at VARCHAR,
            source_last_modified VARCHAR,
            http_last_modified VARCHAR,
            content_hash VARCHAR,
            raw_uri VARCHAR,
            view_box VARCHAR,
            min_x DOUBLE,
            min_y DOUBLE,
            width DOUBLE,
            height DOUBLE,
            player_count BIGINT,
            circle_count BIGINT,
            outcome VARCHAR,
            coordinate_system VARCHAR,
            orientation VARCHAR,
            radius_semantics VARCHAR,
            _observed_at TIMESTAMP,
            _target_batch_id VARCHAR,
            _payload_sha256 VARCHAR,
            _parser_version VARCHAR,
            _raw_uri VARCHAR,
            _source VARCHAR,
            _entity_type VARCHAR,
            _ingested_at TIMESTAMP
        )
    """)
    con.execute("""
        CREATE TABLE bronze.fotmob_heatmap_player_identities_current (
            competition_id BIGINT,
            source_season_key VARCHAR,
            match_id BIGINT,
            player_key VARCHAR,
            player_key_suffix BIGINT,
            match_status VARCHAR,
            identity_status VARCHAR,
            candidate_count INTEGER,
            fotmob_player_id BIGINT,
            identity_basis VARCHAR,
            resolver_version VARCHAR,
            candidate_fotmob_player_ids_json VARCHAR,
            heatmap_batch_id VARCHAR,
            parent_content_hash VARCHAR,
            parent_raw_uri VARCHAR,
            asset_content_hash VARCHAR,
            _target_batch_id VARCHAR,
            _payload_sha256 VARCHAR,
            _parser_version VARCHAR,
            _raw_uri VARCHAR,
            _observed_at TIMESTAMP,
            _source VARCHAR,
            _entity_type VARCHAR,
            _ingested_at TIMESTAMP
        )
    """)
    con.execute("""
        CREATE TABLE bronze.fotmob_heatmap_points_current (
            competition_id BIGINT,
            source_season_key VARCHAR,
            match_id BIGINT,
            player_key VARCHAR,
            player_id BIGINT,
            point_index BIGINT,
            cx DOUBLE,
            cy DOUBLE,
            r DOUBLE,
            view_box VARCHAR,
            asset_content_hash VARCHAR,
            coordinate_system VARCHAR,
            _observed_at TIMESTAMP,
            _target_batch_id VARCHAR,
            _payload_sha256 VARCHAR,
            _parser_version VARCHAR,
            _raw_uri VARCHAR,
            _source VARCHAR,
            _entity_type VARCHAR,
            _ingested_at TIMESTAMP
        )
    """)
    return con


def _seed_golden(con) -> None:
    # 1) Match 5181902 (comp 47, 2026/2027): normal match with matched, missing, and
    #    stale-batch identity rows; plus an older heatmap batch that must NOT leak.
    # 2) Match 5181903 (comp 112, split season): calendar has '2026' and '2026 - Apertura',
    #    heatmap/payload lie under parent '2026' -> must resolve to '2026 - Apertura'.
    # 3) Match 5181904 (comp 47, 2026/2027): parent payload refreshed (new _payload_sha256),
    #    identity still points to old parent_content_hash -> player_id MUST be NULL.
    # 4) Match 5181905 (comp 99, 2026/2027): no calendar row -> keeps asset/point season key.
    # 5) Match 5181906 (comp 47, 2026/2027): outcome='not_applicable' (0 points) -> present
    #    in fotmob_match_heatmaps only.
    con.executemany(
        'INSERT INTO bronze.fotmob_matches_current VALUES (?, ?, ?, ?, ?)',
        [
            (47, '2026/2027', 5181902, T1, T1),
            (112, '2026', 5181903, T1, T1),
            (112, '2026 - Apertura', 5181903, T1, T1),
            (47, '2026/2027', 5181904, T1, T1),
            (47, '2026/2027', 5181906, T1, T1),
        ],
    )
    con.executemany(
        'INSERT INTO bronze.fotmob_match_payloads_current VALUES (?, ?, ?, ?, ?, ?, ?)',
        [
            ('47', '2026/2027', 5181902, 'pb-1', 'parent-sha-5181902', T1, T1),
            ('112', '2026', 5181903, 'pb-2', 'parent-sha-5181903', T1, T1),
            ('47', '2026/2027', 5181904, 'pb-3-old', 'parent-sha-old', T1, T1),
            ('47', '2026/2027', 5181904, 'pb-3-new', 'parent-sha-new', T2, T2),
        ],
    )
    con.executemany(
        'INSERT INTO bronze.fotmob_heatmap_assets_current VALUES (' + ', '.join(['?'] * 30) + ')',
        [
            (
                47, '2026/2027', 5181902, 'https://pub.fotmob.com/prod/db/api/heatmap/match/5181902',
                'canon/5181902', 'tk-1', '2026-12-14T20:00:00Z', '2026-12-14T19:00:00Z', None,
                'asset-sha-old', 's3://raw/old', '0 0 105 68', 0.0, 0.0, 105.0, 68.0,
                2, 3, 'success', 'svg_view_box_user_units', 'unknown', 'unknown',
                T1, 'hm-old', 'asset-sha-old', '1.0', 's3://raw/old', 'fotmob', 'heatmap_asset', T1,
            ),
            (
                47, '2026/2027', 5181902, 'https://pub.fotmob.com/prod/db/api/heatmap/match/5181902',
                'canon/5181902', 'tk-1', '2026-12-15T20:00:00Z', '2026-12-15T19:00:00Z', None,
                'asset-sha-new', 's3://raw/new', '0 0 105 68', 0.0, 0.0, 105.0, 68.0,
                2, 2, 'success', 'svg_view_box_user_units', 'unknown', 'unknown',
                T2, 'hm-new', 'asset-sha-new', '1.0', 's3://raw/new', 'fotmob', 'heatmap_asset', T2,
            ),
            (
                112, '2026', 5181903, 'https://pub.fotmob.com/prod/db/api/heatmap/match/5181903',
                'canon/5181903', 'tk-2', '2026-12-14T20:00:00Z', None, None,
                'asset-sha-112', 's3://raw/112', '0 0 105 68', 0.0, 0.0, 105.0, 68.0,
                1, 1, 'success', 'svg_view_box_user_units', 'unknown', 'unknown',
                T1, 'hm-112', 'asset-sha-112', '1.0', 's3://raw/112', 'fotmob', 'heatmap_asset', T1,
            ),
            (
                47, '2026/2027', 5181904, 'https://pub.fotmob.com/prod/db/api/heatmap/match/5181904',
                'canon/5181904', 'tk-3', '2026-12-14T20:00:00Z', None, None,
                'asset-sha-4', 's3://raw/4', '0 0 105 68', 0.0, 0.0, 105.0, 68.0,
                1, 1, 'success', 'svg_view_box_user_units', 'unknown', 'unknown',
                T1, 'hm-4', 'asset-sha-4', '1.0', 's3://raw/4', 'fotmob', 'heatmap_asset', T1,
            ),
            (
                99, '2026/2027', 5181905, 'https://pub.fotmob.com/prod/db/api/heatmap/match/5181905',
                'canon/5181905', 'tk-4', '2026-12-14T20:00:00Z', None, None,
                'asset-sha-5', 's3://raw/5', '0 0 105 68', 0.0, 0.0, 105.0, 68.0,
                1, 1, 'success', 'svg_view_box_user_units', 'unknown', 'unknown',
                T1, 'hm-5', 'asset-sha-5', '1.0', 's3://raw/5', 'fotmob', 'heatmap_asset', T1,
            ),
            (
                47, '2026/2027', 5181906, 'https://pub.fotmob.com/prod/db/api/heatmap/match/5181906',
                'canon/5181906', 'tk-5', '2026-12-14T20:00:00Z', None, None,
                'asset-sha-6', 's3://raw/6', '0 0 105 68', 0.0, 0.0, 105.0, 68.0,
                0, 0, 'not_applicable', 'svg_view_box_user_units', 'unknown', 'unknown',
                T1, 'hm-6', 'asset-sha-6', '1.0', 's3://raw/6', 'fotmob', 'heatmap_asset', T1,
            ),
        ],
    )
    con.executemany(
        'INSERT INTO bronze.fotmob_heatmap_points_current VALUES (' + ', '.join(['?'] * 20) + ')',
        [
            # Old batch for 5181902 has an extra point_index=99 that must NOT leak into Silver.
            (
                47, '2026/2027', 5181902, 'p194827', 194827, 99, 10.0, 20.0, 2.5,
                '0 0 105 68', 'asset-sha-old', 'svg_view_box_user_units',
                T1, 'hm-old', 'asset-sha-old', '1.0', 's3://raw/old', 'fotmob', 'heatmap_point', T1,
            ),
            # Current batch hm-new for 5181902: matched player p194827 -> FotMob 566753, missing p999999.
            (
                47, '2026/2027', 5181902, 'p194827', 194827, 0, 52.5, 34.0, 3.0,
                '0 0 105 68', 'asset-sha-new', 'svg_view_box_user_units',
                T2, 'hm-new', 'asset-sha-new', '1.0', 's3://raw/new', 'fotmob', 'heatmap_point', T2,
            ),
            (
                47, '2026/2027', 5181902, 'p999999', 999999, 0, 60.0, 12.0, 2.0,
                '0 0 105 68', 'asset-sha-new', 'svg_view_box_user_units',
                T2, 'hm-new', 'asset-sha-new', '1.0', 's3://raw/new', 'fotmob', 'heatmap_point', T2,
            ),
            # Split-season match 5181903 under parent '2026'.
            (
                112, '2026', 5181903, 'p517997', 517997, 0, 40.0, 30.0, 2.5,
                '0 0 105 68', 'asset-sha-112', 'svg_view_box_user_units',
                T1, 'hm-112', 'asset-sha-112', '1.0', 's3://raw/112', 'fotmob', 'heatmap_point', T1,
            ),
            # Stale parent_content_hash match 5181904.
            (
                47, '2026/2027', 5181904, 'p61824', 61824, 0, 15.0, 34.0, 4.0,
                '0 0 105 68', 'asset-sha-4', 'svg_view_box_user_units',
                T1, 'hm-4', 'asset-sha-4', '1.0', 's3://raw/4', 'fotmob', 'heatmap_point', T1,
            ),
            # No-calendar match 5181905 (also no parent payload -> player_id NULL).
            (
                99, '2026/2027', 5181905, 'p100', 100, 0, 70.0, 45.0, 1.5,
                '0 0 105 68', 'asset-sha-5', 'svg_view_box_user_units',
                T1, 'hm-5', 'asset-sha-5', '1.0', 's3://raw/5', 'fotmob', 'heatmap_point', T1,
            ),
        ],
    )
    con.executemany(
        'INSERT INTO bronze.fotmob_heatmap_player_identities_current VALUES (' + ', '.join(['?'] * 24) + ')',
        [
            # Matched identity for 5181902 (Opta 194827 -> FotMob 566753).
            (
                47, '2026/2027', 5181902, 'p194827', 194827, 'verified', 'matched', 1, 566753,
                'opta_id', 'player_stats_opta_id_v1', '[566753]', 'hm-new', 'parent-sha-5181902',
                's3://raw/p1', 'asset-sha-new', 'id-1', 'id-sha-1', '1.0', 's3://raw/p1',
                T2, 'fotmob', 'heatmap_identity', T2,
            ),
            # Missing identity for 5181902 p999999.
            (
                47, '2026/2027', 5181902, 'p999999', 999999, 'verified', 'missing', 0, None,
                'no_opta_match', 'player_stats_opta_id_v1', '[]', 'hm-new', 'parent-sha-5181902',
                's3://raw/p1', 'asset-sha-new', 'id-1', 'id-sha-1', '1.0', 's3://raw/p1',
                T2, 'fotmob', 'heatmap_identity', T2,
            ),
            # Matched identity for split-season match 5181903 (Opta 517997 -> FotMob 1208969).
            (
                112, '2026', 5181903, 'p517997', 517997, 'verified', 'matched', 1, 1208969,
                'opta_id', 'player_stats_opta_id_v1', '[1208969]', 'hm-112', 'parent-sha-5181903',
                's3://raw/p2', 'asset-sha-112', 'id-2', 'id-sha-2', '1.0', 's3://raw/p2',
                T1, 'fotmob', 'heatmap_identity', T1,
            ),
            # Stale identity for 5181904 (points to parent-sha-old while payload is parent-sha-new).
            (
                47, '2026/2027', 5181904, 'p61824', 61824, 'verified', 'matched', 1, 150747,
                'opta_id', 'player_stats_opta_id_v1', '[150747]', 'hm-4', 'parent-sha-old',
                's3://raw/p3', 'asset-sha-4', 'id-3', 'id-sha-3', '1.0', 's3://raw/p3',
                T1, 'fotmob', 'heatmap_identity', T1,
            ),
        ],
    )


@pytest.mark.parametrize('table', TABLES)
def test_charter_audit_compliant(table):
    findings = AUDIT.audit_file(SILVER / f'{table}.sql.j2')
    assert findings == [], f'{table}: unexpected charter findings {findings}'


@pytest.mark.parametrize('table', TABLES)
def test_output_columns_and_types_match_core_schema(table):
    con = _make_db()
    _seed_golden(con)
    rel = con.sql(_duckdb_sql(table))
    spec = SCHEMA['tables'][table]
    expected = [
        (c['name'], DUCKDB_TYPES[c['type'].lower()])
        for c in list(spec['columns']) + list(SCHEMA['lineage_columns'])
    ]
    actual = [(name, str(dtype)) for name, dtype in zip(rel.columns, rel.dtypes)]
    assert actual == expected


def test_match_heatmaps_dedup_split_season_and_not_applicable():
    con = _make_db()
    _seed_golden(con)
    rows = con.execute(_duckdb_sql('fotmob_match_heatmaps')).fetchall()
    cols = [d[0] for d in con.description]
    by_match = {dict(zip(cols, r))['match_id']: dict(zip(cols, r)) for r in rows}

    assert len(rows) == 5
    # Deduplicated to newer asset hm-new.
    assert by_match[5181902]['asset_content_hash'] == 'asset-sha-new'
    assert by_match[5181902]['circle_count'] == 2
    assert by_match[5181902]['_bronze_batch_id'] == 'hm-new'
    # Split-season reassigned to child key.
    assert by_match[5181903]['source_season_key'] == '2026 - Apertura'
    # No-calendar match retained under its own season key.
    assert by_match[5181905]['source_season_key'] == '2026/2027'
    # Zero-point not_applicable asset retained.
    assert by_match[5181906]['outcome'] == 'not_applicable'
    assert by_match[5181906]['circle_count'] == 0


def test_match_heatmap_points_enforces_identity_hash_and_batch_contract():
    con = _make_db()
    _seed_golden(con)
    rows = con.execute(_duckdb_sql('fotmob_match_heatmap_points')).fetchall()
    cols = [d[0] for d in con.description]
    dicts = [dict(zip(cols, r)) for r in rows]

    # Exactly 5 points (old batch point_index=99 did NOT leak; 5181906 has 0 points).
    assert len(dicts) == 5
    by_key = {(d['match_id'], d['player_key'], d['point_index']): d for d in dicts}
    assert len(by_key) == 5

    # 1) Matched player gets real FotMob player_id (566753), NOT Opta suffix (194827).
    p_matched = by_key[(5181902, 'p194827', 0)]
    assert p_matched['player_id'] == 566753
    assert p_matched['identity_status'] == 'matched'
    assert p_matched['match_status'] == 'verified'
    assert p_matched['_bronze_batch_id'] == 'hm-new'

    # 2) Missing identity preserves point row with player_id = NULL.
    p_missing = by_key[(5181902, 'p999999', 0)]
    assert p_missing['player_id'] is None
    assert p_missing['identity_status'] == 'missing'

    # 3) Split-season point reassigned to child key '2026 - Apertura' with verified player_id.
    p_split = by_key[(5181903, 'p517997', 0)]
    assert p_split['source_season_key'] == '2026 - Apertura'
    assert p_split['player_id'] == 1208969

    # 4) Stale parent_content_hash rejects identity (no false attribution), preserves point row.
    p_stale = by_key[(5181904, 'p61824', 0)]
    assert p_stale['player_id'] is None
    assert p_stale['identity_status'] is None

    # 5) Match without calendar/parent keeps its own season key and player_id = NULL.
    p_orphan = by_key[(5181905, 'p100', 0)]
    assert p_orphan['source_season_key'] == '2026/2027'
    assert p_orphan['player_id'] is None
