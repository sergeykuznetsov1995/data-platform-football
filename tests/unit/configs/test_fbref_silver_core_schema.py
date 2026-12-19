"""FBref Silver core schema (#2713, epic #2712) and Bronze field assignment contract tests."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest
import yaml

CONFIG_DIR = Path(__file__).resolve().parents[3] / 'configs' / 'medallion' / 'fbref_silver'
SCHEMA_PATH = CONFIG_DIR / 'core_schema.yaml'
ASSIGNMENT_PATH = CONFIG_DIR / 'field_assignment.tsv'

ALLOWED_TYPES = {'BIGINT', 'INTEGER', 'DOUBLE', 'BOOLEAN', 'VARCHAR', 'DATE', 'TIMESTAMP(6)'}
TABLE_KEYS = {
    'scope', 'task', 'grain', 'natural_key', 'partitioning', 'sources',
    'dedup_order', 'row_source', 'columns', 'raw_json',
}
COLUMN_KEYS = {'name', 'type', 'nullable', 'from'}
TIMINGS = {'identity', 'pre_match', 'post_match', 'metadata'}

MATCH_AND_SCHEDULE_TABLES = {
    'fbref_matches',
    'fbref_match_teams',
    'fbref_match_lineups',
    'fbref_match_player_stats',
    'fbref_match_keeper_stats',
    'fbref_match_events',
    'fbref_schedule',
}
GLOBAL_TABLES = {'fbref_competition_seasons', 'fbref_squad_rosters'}
UNPARTITIONED_CONTEXT_TABLES = {
    'fbref_standings',
    'fbref_player_season_stats',
    'fbref_player_season_shooting',
    'fbref_player_season_misc',
    'fbref_player_season_playing_time',
    'fbref_keeper_season_stats',
    'fbref_team_season_stats',
    'fbref_team_season_shooting',
    'fbref_team_season_misc',
    'fbref_team_season_playing_time',
}
TABLE_NAMES = MATCH_AND_SCHEDULE_TABLES | GLOBAL_TABLES | UNPARTITIONED_CONTEXT_TABLES

BRONZE_TABLE_COLUMN_COUNTS = {
    'fbref_target_scope': 21,
    'fbref_dataset_availability': 14,
    'fbref_match_team_stats': 23,
    'fbref_match_meta': 23,
    'fbref_match_officials': 14,
    'fbref_match_managers': 13,
    'fbref_lineups': 16,
    'fbref_match_player_stats': 36,
    'fbref_match_keeper_stats': 20,
    'fbref_match_events': 17,
    'fbref_schedule': 22,
    'fbref_standings': 28,
    'fbref_squad_roster': 22,
    'fbref_player_stats': 36,
    'fbref_player_shooting': 29,
    'fbref_player_misc': 31,
    'fbref_player_playingtime': 35,
    'fbref_keeper_keeper': 38,
    'fbref_team_stats': 31,
    'fbref_team_shooting': 23,
    'fbref_team_misc': 25,
    'fbref_team_playingtime': 29,
}
BRONZE_ROWS = sum(BRONZE_TABLE_COLUMN_COUNTS.values())  # 546

TSV_HEADER = [
    'bronze_table', 'bronze_column', 'bronze_type', 'assignment',
    'silver_table', 'silver_column', 'secondary_targets', 'reason',
]


@pytest.fixture(scope='module')
def schema():
    return yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))


@pytest.fixture(scope='module')
def tables(schema):
    return schema['tables']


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


# ---- core_schema.yaml --------------------------------------------------------


def test_top_level(schema):
    assert schema['version'] == 1
    assert schema['source'] == 'fbref'
    assert schema['context_columns'] == ['source_competition_id', 'source_season_id']
    lineage = {c['name']: c for c in schema['lineage_columns']}
    assert set(lineage) == {'_bronze_batch_id', '_bronze_ingested_at', '_bronze_source'}
    assert lineage['_bronze_batch_id']['from'] == '_batch_id'
    assert lineage['_bronze_ingested_at']['from'] == '_ingested_at'
    assert lineage['_bronze_source']['from'] == '_source'
    assert all(c['type'] in ALLOWED_TYPES for c in lineage.values())
    assert '_conform_issues_json' not in lineage


def test_table_count_and_names(tables):
    assert len(tables) == 19
    assert set(tables) == TABLE_NAMES


@pytest.mark.parametrize('key', sorted(TABLE_KEYS))
def test_tables_have_required_keys(tables, key):
    missing = [name for name, t in tables.items() if key not in t]
    assert not missing, f'{key} missing in {missing}'


def test_scopes_partitions_and_tasks(tables):
    for name, t in tables.items():
        assert t['raw_json'] == [], name
        assert t['sources'] and all(s.startswith('fbref_') for s in t['sources']), name
        cols = _columns(t)
        assert 'season' in cols and cols['season']['type'] == 'VARCHAR' and cols['season']['nullable'] is False, name
        if name in MATCH_AND_SCHEDULE_TABLES:
            assert t['scope'] == 'context', name
            assert t['partitioning'] == ['season'], name
            assert t['task'] == 2714, name
        elif name in GLOBAL_TABLES:
            assert t['scope'] == 'global', name
            assert t['partitioning'] == [], name
            assert t['task'] == 2715, name
        else:
            assert t['scope'] == 'context', name
            assert t['partitioning'] == [], name
            assert t['task'] == 2715, name

    assert tables['fbref_competition_seasons'].get('context_as_key') is True
    assert 'context_as_key' not in tables['fbref_squad_rosters']
    assert _columns(tables['fbref_squad_rosters'])['source_competition_id']['nullable'] is True


def test_columns_well_formed(tables, schema):
    lineage = {c['name'] for c in schema['lineage_columns']}
    for name, t in tables.items():
        names = [c['name'] for c in t['columns']]
        assert len(names) == len(set(names)), f'{name}: duplicate column names'
        assert not lineage & set(names), f'{name}: lineage columns are global, not per table'
        for c in t['columns']:
            assert COLUMN_KEYS <= set(c), (name, c)
            assert c['type'] in ALLOWED_TYPES, (name, c['name'], c['type'])
            assert isinstance(c['nullable'], bool), (name, c['name'])
            assert c['from'].startswith(('fbref_', 'derived:')), (name, c['name'], c['from'])


def test_natural_keys_are_not_null_and_unconformed(tables):
    for name, t in tables.items():
        cols = _columns(t)
        assert t['natural_key'], name
        assert set(t['natural_key']) <= set(cols), name
        for key in t['natural_key']:
            assert cols[key]['nullable'] is False, (name, key)
            assert 'conform' not in cols[key], f'{name}.{key}: key errors drop the row'


def test_timing_complete_on_match_and_schedule_tables(tables):
    for name in sorted(MATCH_AND_SCHEDULE_TABLES):
        timings = {c.get('timing') for c in tables[name]['columns']}
        assert timings <= TIMINGS and None not in timings, (name, timings)
        expected_min = {'identity', 'pre_match'} if name == 'fbref_match_lineups' else {'identity', 'pre_match', 'post_match'}
        assert expected_min <= timings, (name, timings)


def test_timing_absent_on_non_match_tables(tables):
    for name, t in tables.items():
        if name in MATCH_AND_SCHEDULE_TABLES:
            continue
        stray = [c['name'] for c in t['columns'] if 'timing' in c]
        assert not stray, (name, stray)


def test_xref_contract_integrity(schema, tables):
    xref = schema['xref_contract']
    for key_t, key_c in (
        ('match_table', 'match_columns'),
        ('schedule_table', 'schedule_columns'),
        ('manager_table', 'manager_columns'),
        ('referee_table', 'referee_columns'),
    ):
        tbl = xref[key_t]
        assert tbl in tables, tbl
        assert set(xref[key_c]) <= set(_columns(tables[tbl])), (tbl, xref[key_c])
    for group_key in ('team_tables', 'player_tables'):
        for tbl, cols in xref[group_key].items():
            assert tbl in tables, (group_key, tbl)
            assert set(cols) <= set(_columns(tables[tbl])), (group_key, tbl, cols)


# ---- field_assignment.tsv ----------------------------------------------------


def test_tsv_header_rows_and_no_quoting(assignment_rows):
    raw = ASSIGNMENT_PATH.read_text(encoding='utf-8')
    assert '"' not in raw
    assert all(line == line.rstrip(' \t') for line in raw.splitlines()), 'trailing whitespace in TSV'
    assert len(assignment_rows) == BRONZE_ROWS
    for r in assignment_rows:
        assert r['bronze_table'] and r['bronze_column'] and r['bronze_type'], r
        assert r['assignment'] in {'column', 'lineage', 'excluded'}, r


def test_tsv_covers_all_22_bronze_tables_without_duplicates(assignment_rows):
    counts: dict[str, int] = {}
    seen_pairs = set()
    for r in assignment_rows:
        pair = (r['bronze_table'], r['bronze_column'])
        assert pair not in seen_pairs, f'duplicate bronze column in TSV: {pair}'
        seen_pairs.add(pair)
        counts[r['bronze_table']] = counts.get(r['bronze_table'], 0) + 1
    assert counts == BRONZE_TABLE_COLUMN_COUNTS


def test_assignments_have_valid_targets_and_reasons(assignment_rows, tables, schema):
    lineage_names = {c['name'] for c in schema['lineage_columns']}
    for r in assignment_rows:
        kind, table, column = r['assignment'], r['silver_table'], r['silver_column']
        if kind == 'excluded':
            assert not table and not column and not r['secondary_targets'], r
            assert len(r['reason']) >= 10, f"{r['bronze_table']}.{r['bronze_column']}: short reason"
            continue
        assert table in tables, r
        if kind == 'lineage':
            assert column in lineage_names, r
        else:
            assert column in _columns(tables[table]), r
        for target in r['secondary_targets'].split(','):
            if target.strip():
                t, _, c = target.strip().partition('.')
                assert t in tables, (r, target)
                assert c in set(_columns(tables[t])) | lineage_names, (r, target)


def test_every_yaml_column_is_covered_by_tsv(assignment_rows, tables):
    covered = set()
    for r in assignment_rows:
        if r['assignment'] == 'column':
            covered.add((r['silver_table'], r['silver_column']))
        for target in r['secondary_targets'].split(','):
            if target.strip():
                t, _, c = target.strip().partition('.')
                covered.add((t, c))
    expected = {(name, c['name']) for name, t in tables.items() for c in t['columns']}
    assert expected <= covered, sorted(expected - covered)
