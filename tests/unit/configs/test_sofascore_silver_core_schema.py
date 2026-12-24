"""SofaScore Silver core schema (#2827, epic #2826) and Bronze field assignment contract tests."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_DIR = REPO_ROOT / 'configs' / 'medallion' / 'sofascore_silver'
SCHEMA_PATH = CONFIG_DIR / 'core_schema.yaml'
ASSIGNMENT_PATH = CONFIG_DIR / 'field_assignment.tsv'
README_PATH = CONFIG_DIR / 'README.md'
BRONZE_FIXTURE_PATH = REPO_ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
SILVER_SQL_DIR = REPO_ROOT / 'dags' / 'sql' / 'silver'

ALLOWED_TYPES = {'BIGINT', 'INTEGER', 'DOUBLE', 'BOOLEAN', 'VARCHAR', 'DATE', 'TIMESTAMP(6)'}
TABLE_KEYS = {
    'scope', 'task', 'grain', 'natural_key', 'partitioning', 'sources',
    'dedup_order', 'row_source', 'columns', 'raw_json',
}
COLUMN_KEYS = {'name', 'type', 'nullable', 'from'}
TIMINGS = {'identity', 'pre_match', 'post_match', 'metadata'}

GROUP_A_TABLES = {
    'sofascore_schedule',
    'sofascore_matches',
    'sofascore_match_teams',
    'sofascore_match_lineups',
    'sofascore_match_lineup_meta',
    'sofascore_match_player_stats',
    'sofascore_match_team_stats',
    'sofascore_match_incidents',
    'sofascore_match_shots',
    'sofascore_match_venues',
    'sofascore_match_player_heatmaps',
}
GROUP_B_TABLES = {
    'sofascore_standings',
    'sofascore_rounds',
    'sofascore_cup_trees',
    'sofascore_season_teams',
    'sofascore_player_season_stats',
    'sofascore_player_profiles',
    'sofascore_referee_profiles',
}
TABLE_NAMES = GROUP_A_TABLES | GROUP_B_TABLES

RETIRED_LEGACY_SQL = (
    'sofascore_league_table.sql',
    'sofascore_player_match_aggregate.sql',
    'sofascore_player_profile.sql',
    'sofascore_player_ratings.sql',
    'sofascore_player_season_aggregate.sql',
    'sofascore_shots.sql',
    'sofascore_team_match.sql',
    'sofascore_venue.sql',
    'sofascore_venue_empty.sql',
)

TSV_HEADER = [
    'bronze_table', 'bronze_column', 'bronze_type', 'assignment',
    'silver_table', 'silver_column', 'secondary_targets', 'reason',
]

BRONZE_ROWS = 2304
EXPECTED_TRANSLATION_COLS = 415


@pytest.fixture(scope='module')
def schema():
    return yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))


@pytest.fixture(scope='module')
def tables(schema):
    return schema['tables']


@pytest.fixture(scope='module')
def bronze_fixture_tables():
    data = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
    return {
        fqn.removeprefix('bronze.'): {
            col: dtype.upper() for col, dtype in meta['columns'].items()
        }
        for fqn, meta in data.items()
        if fqn.startswith('bronze.sofascore_')
    }


@pytest.fixture(scope='module')
def assignment_rows():
    with ASSIGNMENT_PATH.open(encoding='utf-8', newline='') as f:
        reader = csv.DictReader(f, delimiter='\t', quoting=csv.QUOTE_NONE)
        assert reader.fieldnames == TSV_HEADER
        rows = []
        for r in reader:
            assert None not in r, r
            assert None not in r.values(), r
            rows.append(r)
        return rows


def _columns(table):
    return {c['name']: c for c in table['columns']}


def _raw(table):
    return {r['name']: r for r in table['raw_json']}


# ---- core_schema.yaml --------------------------------------------------------


def test_readme_present_and_lists_all_18_tables():
    text = README_PATH.read_text(encoding='utf-8')
    for name in TABLE_NAMES:
        assert name in text, name


def test_top_level(schema):
    assert schema['version'] == 1
    assert schema['source'] == 'sofascore'
    assert schema['context_columns'] == ['source_tournament_id', 'source_season_id']
    lineage = {c['name']: c for c in schema['lineage_columns']}
    assert set(lineage) == {
        '_bronze_batch_id',
        '_bronze_ingested_at',
        '_raw_content_hash',
        '_raw_blob_key',
    }
    assert lineage['_bronze_batch_id']['from'] == '_batch_id'
    assert lineage['_bronze_ingested_at']['from'] == '_ingested_at'
    assert lineage['_raw_content_hash']['from'] == 'raw_content_hash'
    assert lineage['_raw_blob_key']['from'] == 'raw_blob_key'
    assert all(c['type'] in ALLOWED_TYPES for c in lineage.values())
    assert '_silver_created_at' not in lineage
    assert '_conform_issues_json' not in lineage


def test_table_count_and_names(tables):
    assert len(tables) == 18
    assert set(tables) == TABLE_NAMES


@pytest.mark.parametrize('key', sorted(TABLE_KEYS))
def test_tables_have_required_keys(tables, key):
    missing = [name for name, t in tables.items() if key not in t]
    assert not missing, f'{key} missing in {missing}'


def test_scopes_partitions_tasks_and_context_bridges(tables):
    for name, t in tables.items():
        assert t['scope'] == 'context', name
        assert t['sources'] and all(s.startswith('sofascore_') for s in t['sources']), name
        cols = _columns(t)
        for req_ctx in (
            'source_tournament_id',
            'source_season_id',
            'league',
            'bronze_season',
            'season_slug',
            'context_origin',
        ):
            assert req_ctx in cols, (name, req_ctx)
        assert cols['league']['nullable'] is False, name
        assert cols['bronze_season']['nullable'] is False, name
        assert cols['season_slug']['nullable'] is False, name
        assert cols['context_origin']['nullable'] is False, name

        if name in GROUP_A_TABLES:
            assert t['partitioning'] == ['bronze_season'], name
            assert t['task'] == 2828, name
        else:
            assert t['partitioning'] == [], name
            assert t['task'] == 2829, name


def test_columns_and_raw_json_well_formed(tables, schema):
    lineage = {c['name'] for c in schema['lineage_columns']}
    for name, t in tables.items():
        col_names = [c['name'] for c in t['columns']]
        raw_names = [r['name'] for r in t['raw_json']]
        combined = col_names + raw_names
        assert len(combined) == len(set(combined)), f'{name}: duplicate column/raw_json names'
        assert not lineage & set(combined), f'{name}: lineage columns must not repeat per table'
        for c in t['columns']:
            assert COLUMN_KEYS <= set(c), (name, c)
            assert c['type'] in ALLOWED_TYPES, (name, c['name'], c['type'])
            assert isinstance(c['nullable'], bool), (name, c['name'])
            assert c['from'].startswith(('sofascore_', 'derived:')), (name, c['name'], c['from'])
        for r in t['raw_json']:
            assert r['name'].endswith('_json'), (name, r['name'])
            assert r.get('type', 'VARCHAR') == 'VARCHAR', (name, r['name'])
            assert r.get('nullable') is True, (name, r['name'])
            assert r['from'].startswith(('sofascore_', 'derived:')) and r['holds'], (name, r['name'])


def test_natural_keys_first_not_null_and_unconformed(tables):
    for name, t in tables.items():
        nk = t['natural_key']
        assert nk, name
        col_list = [c['name'] for c in t['columns']]
        assert col_list[:len(nk)] == nk, f'{name}: natural_key columns must come first'
        cols = _columns(t)
        for key in nk:
            assert cols[key]['nullable'] is False, (name, key)
            assert 'conform' not in cols[key], f'{name}.{key}: key columns cannot use conform'


def test_timing_complete_on_group_a_and_absent_on_group_b(tables):
    for name in sorted(GROUP_A_TABLES):
        t = tables[name]
        for c in t['columns']:
            assert c.get('timing') in TIMINGS, (name, c['name'], c.get('timing'))
        for r in t['raw_json']:
            assert r.get('timing') in TIMINGS, (name, r['name'], r.get('timing'))
        identity_cols = {c['name'] for c in t['columns'] if c['timing'] == 'identity'}
        assert identity_cols == set(t['natural_key']), name

    for name in sorted(GROUP_B_TABLES):
        t = tables[name]
        stray = [item['name'] for item in (t['columns'] + t['raw_json']) if 'timing' in item]
        assert not stray, (name, stray)


def test_design_invariants_across_tables(tables):
    # Plausible kickoff flag + capture flags on matches (deduped from match_capture_status)
    assert 'kickoff_time_plausible' in _columns(tables['sofascore_schedule'])
    matches_cols = _columns(tables['sofascore_matches'])
    assert 'kickoff_time_plausible' in matches_cols
    for flag in ('has_lineups', 'has_stats', 'has_shotmap', 'has_incidents'):
        assert matches_cols[flag]['type'] == 'BOOLEAN' and matches_cols[flag]['nullable'] is False

    # Heavy lineup JSONs live in lineup_meta, not in 12.4M-row match_lineups
    assert tables['sofascore_match_lineups']['raw_json'] == []
    assert set(_raw(tables['sofascore_match_lineup_meta'])) == {
        'missing_players_json', 'support_staff_json',
    }

    # Reserved Trino identifiers renamed cleanly
    assert 'incident_from' in _columns(tables['sofascore_match_incidents'])
    assert 'from' not in _columns(tables['sofascore_match_incidents'])
    assert 'standing_group' in _columns(tables['sofascore_standings'])
    assert 'group' not in _columns(tables['sofascore_standings'])
    assert 'node_order' in _columns(tables['sofascore_cup_trees'])
    assert 'order' not in _columns(tables['sofascore_cup_trees'])

    # String IDs for composite/non-numeric natural keys
    assert _columns(tables['sofascore_rounds'])['round_id']['type'] == 'VARCHAR'
    assert _columns(tables['sofascore_cup_trees'])['cup_tree_id']['type'] == 'VARCHAR'
    assert _columns(tables['sofascore_cup_trees'])['node_id']['type'] == 'VARCHAR'
    assert _columns(tables['sofascore_match_incidents'])['incident_id']['type'] == 'VARCHAR'
    assert _columns(tables['sofascore_match_shots'])['shot_id']['type'] == 'VARCHAR'

    # Decision 2A seasonal profiles and nullable team_id on player_season_stats
    assert tables['sofascore_player_profiles']['natural_key'] == ['league', 'bronze_season', 'player_id']
    assert tables['sofascore_referee_profiles']['natural_key'] == [
        'source_tournament_id', 'source_season_id', 'requested_referee_id',
    ]
    assert 'referee_id' in _columns(tables['sofascore_referee_profiles'])
    assert _columns(tables['sofascore_player_season_stats'])['team_id']['nullable'] is True

    # Heatmaps keep points_json and explicit UTC cast for TIMESTAMPTZ _ingested_at
    assert set(_raw(tables['sofascore_match_player_heatmaps'])) == {'points_json'}
    assert 'AT_TIMEZONE' in tables['sofascore_match_player_heatmaps']['dedup_order'][0]


def test_xref_contract_integrity(schema, tables):
    xref = schema['xref_contract']
    assert xref['context_bridge']['partition_columns'] == ['bronze_season']
    for entity, spec in xref['entity_sources'].items():
        for tbl in spec['tables']:
            assert tbl in tables, (entity, tbl)
            assert set(spec['columns']) <= set(_columns(tables[tbl])), (entity, tbl, spec['columns'])
    for consumer, spec in xref['gold_consumers_deferred'].items():
        tbl = spec['table']
        assert tbl in tables, consumer
        assert set(spec['columns']) <= set(_columns(tables[tbl])), (consumer, tbl, spec['columns'])


# ---- field_assignment.tsv & bronze_schemas.json ------------------------------


def test_bronze_fixture_has_all_21_sofascore_tables(bronze_fixture_tables):
    assert len(bronze_fixture_tables) == 21
    assert sum(len(cols) for cols in bronze_fixture_tables.values()) == BRONZE_ROWS


def test_tsv_header_rows_and_no_quoting(assignment_rows):
    raw = ASSIGNMENT_PATH.read_text(encoding='utf-8')
    assert '"' not in raw
    assert '\\' not in raw
    assert all(line == line.rstrip(' \t') for line in raw.splitlines()), 'trailing whitespace in TSV'
    assert len(assignment_rows) == BRONZE_ROWS
    for r in assignment_rows:
        assert r['bronze_table'] and r['bronze_column'] and r['bronze_type'], r
        assert r['assignment'] in {'column', 'raw_json', 'raw', 'lineage', 'excluded'}, r


def test_tsv_matches_bronze_fixture_1_to_1_including_types(assignment_rows, bronze_fixture_tables):
    actual: dict[str, dict[str, str]] = {}
    for r in assignment_rows:
        tbl, col_name, dtype = r['bronze_table'], r['bronze_column'], r['bronze_type']
        assert col_name not in actual.get(tbl, {}), f'duplicate bronze column: {tbl}.{col_name}'
        actual.setdefault(tbl, {})[col_name] = dtype
    assert actual == bronze_fixture_tables


def test_all_translations_excluded_and_targets_valid(assignment_rows, tables, schema):
    lineage_names = {c['name'] for c in schema['lineage_columns']}
    trans_excluded = 0
    for r in assignment_rows:
        kind, table, column = r['assignment'], r['silver_table'], r['silver_column']
        if 'field_translations' in r['bronze_column']:
            assert kind == 'excluded', r
            trans_excluded += 1
        if kind == 'excluded':
            assert not table and not column and not r['secondary_targets'], r
            assert len(r['reason']) >= 10, f"{r['bronze_table']}.{r['bronze_column']}: short reason"
            continue
        assert table in tables, r
        if kind == 'lineage':
            assert column in lineage_names, r
        elif kind == 'raw_json':
            assert column in _raw(tables[table]), r
        else:
            assert column in _columns(tables[table]), r
        for target in r['secondary_targets'].split(','):
            if target.strip():
                t, _, c = target.strip().partition('.')
                assert t in tables, (r, target)
                valid = set(_columns(tables[t])) | set(_raw(tables[t])) | lineage_names
                assert c in valid, (r, target)
    assert trans_excluded == EXPECTED_TRANSLATION_COLS


def test_every_yaml_field_covered_by_tsv(assignment_rows, tables):
    covered = set()
    for r in assignment_rows:
        if r['assignment'] in {'column', 'raw', 'raw_json'}:
            covered.add((r['silver_table'], r['silver_column']))
        for target in r['secondary_targets'].split(','):
            if target.strip():
                t, _, c = target.strip().partition('.')
                covered.add((t, c))
    expected = {
        (name, item['name'])
        for name, t in tables.items()
        for item in (t['columns'] + t['raw_json'])
    }
    assert expected <= covered, sorted(expected - covered)


def test_retired_legacy_sofascore_silver_sql_deleted():
    present = [name for name in RETIRED_LEGACY_SQL if (SILVER_SQL_DIR / name).exists()]
    assert present == [], f'Retired legacy SofaScore Silver SQL still present: {present}'
