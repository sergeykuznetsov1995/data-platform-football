"""WhoScored Silver core schema (#2854, epic #2853) and Bronze field assignment contract tests."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_DIR = REPO_ROOT / 'configs' / 'medallion' / 'whoscored_silver'
SCHEMA_PATH = CONFIG_DIR / 'core_schema.yaml'
ASSIGNMENT_PATH = CONFIG_DIR / 'field_assignment.tsv'
README_PATH = CONFIG_DIR / 'README.md'
BRONZE_FIXTURE_PATH = REPO_ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
SILVER_SQL_DIR = REPO_ROOT / 'dags' / 'sql' / 'silver'
OPENMETADATA_DIR = REPO_ROOT / 'configs' / 'openmetadata' / 'descriptions'

ALLOWED_TYPES = {
    'BIGINT', 'INTEGER', 'DOUBLE', 'BOOLEAN', 'VARCHAR', 'DATE', 'TIMESTAMP(6)',
}
TABLE_KEYS = {
    'scope', 'task', 'grain', 'natural_key', 'partitioning', 'sources',
    'dedup_order', 'row_source', 'columns', 'raw_json',
}
COLUMN_KEYS = {'name', 'type', 'nullable', 'from'}
TIMINGS = {'identity', 'pre_match', 'post_match', 'metadata'}

GROUP_A_TABLES = {
    'whoscored_schedule',
    'whoscored_matches',
    'whoscored_match_formations',
    'whoscored_match_lineups',
    'whoscored_match_substitutions',
    'whoscored_match_events',
    'whoscored_player_match_stats',
    'whoscored_team_match_stats',
    'whoscored_match_incidents',
    'whoscored_missing_players',
    'whoscored_preview_lineups',
    'whoscored_preview_sections',
}
GROUP_B_GLOBAL_REF_TABLES = {
    'whoscored_competitions',
    'whoscored_seasons',
    'whoscored_stages',
    'whoscored_event_type_dictionary',
}
GROUP_B_GLOBAL_PROFILE_TABLES = {
    'whoscored_player_profiles',
    'whoscored_player_characteristics',
}
GROUP_B_CONTEXT_STAGE_TABLES = {
    'whoscored_stage_standings',
    'whoscored_stage_forms',
    'whoscored_stage_streaks',
    'whoscored_stage_performance',
}
GROUP_B_TABLES = (
    GROUP_B_GLOBAL_REF_TABLES
    | GROUP_B_GLOBAL_PROFILE_TABLES
    | GROUP_B_CONTEXT_STAGE_TABLES
)
TABLE_NAMES = GROUP_A_TABLES | GROUP_B_TABLES

WAVE1_BRONZE_TABLES = {
    'whoscored_schedule_current',
    'whoscored_matches_current',
    'whoscored_formations_current',
    'whoscored_lineups_current',
    'whoscored_substitutions_current',
    'whoscored_events_current',
    'whoscored_player_match_stats_current',
    'whoscored_team_match_stats_current',
    'whoscored_match_incidents_current',
    'whoscored_missing_players_current',
    'whoscored_preview_lineups_current',
    'whoscored_preview_sections_current',
    'whoscored_competitions_current',
    'whoscored_seasons_current',
    'whoscored_stages_current',
    'whoscored_event_type_dictionary_current',
    'whoscored_player_profile_versions',
    'whoscored_player_characteristics_current',
    'whoscored_stage_standings_current',
    'whoscored_stage_forms_current',
    'whoscored_stage_streaks_current',
    'whoscored_stage_performance_current',
}

RETIRED_LEGACY_SQL = (
    'whoscored_events_spadl.sql',
    'whoscored_lineup.sql',
    'whoscored_player_match_aggregate.sql',
    'whoscored_player_season_aggregate.sql',
    'whoscored_player_unavailable.sql',
    'whoscored_team_match.sql',
)

RETIRED_LEGACY_OPENMETADATA = (
    'silver_whoscored_events_spadl.yaml',
    'silver_whoscored_player_match_aggregate.yaml',
    'silver_whoscored_player_season_aggregate.yaml',
    'silver_whoscored_player_unavailable.yaml',
    'silver_whoscored_team_match.yaml',
)

TSV_HEADER = [
    'bronze_table', 'bronze_column', 'bronze_type', 'assignment',
    'silver_table', 'silver_column', 'secondary_targets', 'reason',
]

BRONZE_ROWS = 609


@pytest.fixture(scope='module')
def schema():
    return yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))


@pytest.fixture(scope='module')
def tables(schema):
    return schema['tables']


@pytest.fixture(scope='module')
def bronze_fixture_wave1():
    data = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
    return {
        fqn.removeprefix('bronze.'): {
            col: dtype.upper() for col, dtype in meta['columns'].items()
        }
        for fqn, meta in data.items()
        if fqn.removeprefix('bronze.') in WAVE1_BRONZE_TABLES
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


def test_readme_present_and_lists_all_22_tables():
    text = README_PATH.read_text(encoding='utf-8')
    for name in TABLE_NAMES:
        assert name in text, name


def test_top_level(schema):
    assert schema['version'] == 1
    assert schema['source'] == 'whoscored'
    assert schema['context_columns'] == ['league', 'season']
    lineage = {c['name']: c for c in schema['lineage_columns']}
    assert set(lineage) == {
        '_bronze_batch_id',
        '_bronze_ingested_at',
        '_bronze_payload_sha256',
        '_bronze_parser_version',
    }
    assert all(c['type'] in ALLOWED_TYPES for c in lineage.values())
    assert '_silver_created_at' not in lineage
    assert '_conform_issues_json' not in lineage


def test_table_count_and_names(tables):
    assert len(tables) == 22
    assert set(tables) == TABLE_NAMES


@pytest.mark.parametrize('key', sorted(TABLE_KEYS))
def test_tables_have_required_keys(tables, key):
    missing = [name for name, t in tables.items() if key not in t]
    assert not missing, f'{key} missing in {missing}'


def test_scopes_partitions_tasks_and_context_columns(tables):
    for name, t in tables.items():
        assert t['sources'] and all(s.startswith('whoscored_') for s in t['sources']), name
        cols = _columns(t)
        if name in GROUP_A_TABLES:
            assert t['scope'] == 'context', name
            assert t['partitioning'] == ['league', 'season'], name
            assert t['task'] == 'C2', name
            assert cols['league']['nullable'] is False, name
            assert cols['season']['nullable'] is False, name
        elif name in GROUP_B_CONTEXT_STAGE_TABLES:
            assert t['scope'] == 'context', name
            assert t['partitioning'] == [], name
            assert t['task'] == 'C3', name
            assert cols['league']['nullable'] is False, name
            assert cols['season']['nullable'] is False, name
        else:
            assert t['scope'] == 'global', name
            assert t['partitioning'] == [], name
            assert t['task'] == 'C3', name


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
            assert c['from'].startswith(('whoscored_', 'derived:')), (name, c['name'], c['from'])
        for r in t['raw_json']:
            assert r['name'].endswith('_json'), (name, r['name'])
            assert r.get('type', 'VARCHAR') == 'VARCHAR', (name, r['name'])
            assert r.get('nullable') is True, (name, r['name'])
            assert r['from'].startswith(('whoscored_', 'derived:')) and r['holds'], (name, r['name'])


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
    # Schedule carries detailed-league flag + numeric catalog IDs
    sched_cols = _columns(tables['whoscored_schedule'])
    assert 'is_detailed_league' in sched_cols
    assert sched_cols['is_detailed_league']['type'] == 'BOOLEAN'
    assert sched_cols['is_detailed_league']['nullable'] is False
    for id_col in ('region_id', 'tournament_id', 'source_season_id', 'stage_id'):
        assert sched_cols[id_col]['type'] == 'BIGINT'

    # Matches carry manifest flags and drop 100%-NULL source_raw_json
    matches_cols = _columns(tables['whoscored_matches'])
    for flag in (
        'is_opta', 'is_final', 'has_events', 'has_lineups',
        'has_formations', 'has_substitutions',
        'has_player_match_stats', 'has_team_match_stats',
    ):
        assert matches_cols[flag]['type'] == 'BOOLEAN' and matches_cols[flag]['nullable'] is False
    assert tables['whoscored_matches']['raw_json'] == []
    assert matches_cols['match_status']['nullable'] is True

    # Events keep raw Opta without SPADL/source_raw_json; team_event_id nullable (#2814)
    events_cols = _columns(tables['whoscored_match_events'])
    assert events_cols['team_event_id']['nullable'] is True
    assert set(_raw(tables['whoscored_match_events'])) == {
        'qualifiers_json', 'satisfied_events_types_json',
    }
    assert 'source_raw_json' not in _raw(tables['whoscored_match_events'])

    # Player & team match stats natural keys and columns
    pms = tables['whoscored_player_match_stats']
    assert pms['natural_key'] == ['league', 'season', 'game_id', 'player_id', 'metric', 'minute']
    assert 'stat' not in _columns(pms)
    assert 'stat_key' not in _columns(pms)

    tms = tables['whoscored_team_match_stats']
    assert tms['natural_key'] == ['league', 'season', 'game_id', 'side', 'metric', 'minute']
    for k in ('category', 'subcategory', 'stat_key'):
        assert k in _columns(tms)
    assert 'subcategory' in _columns(tms)['metric']['from']
    assert 'TRY_CAST(stat AS BIGINT)' in _columns(tms)['minute']['from']

    # Incidents extract NULL Bronze fields from source_raw_json with BIGINT twins
    inc_cols = _columns(tables['whoscored_match_incidents'])
    for s_col, c_col in (
        ('incident_type', 'incident_type_code'),
        ('incident_subtype', 'incident_subtype_code'),
        ('incident_period', 'period_code'),
        ('incident_field', 'field_code'),
    ):
        assert inc_cols[s_col]['type'] == 'VARCHAR'
        assert inc_cols[c_col]['type'] == 'BIGINT'
    assert inc_cols['team_id']['nullable'] is True

    # Reserved word renames on seasons
    season_cols = _columns(tables['whoscored_seasons'])
    assert 'season_start_date' in season_cols and 'season_end_date' in season_cols
    assert 'start' not in season_cols and 'end' not in season_cols

    # Profiles carry profile_captured_at NOT NULL and as_of_capture flags
    prof_cols = _columns(tables['whoscored_player_profiles'])
    assert prof_cols['profile_captured_at']['nullable'] is False
    for as_of_col in ('current_team_id', 'current_team_name', 'shirt_number', 'age'):
        assert prof_cols[as_of_col].get('as_of_capture') is True, as_of_col
    assert 'whoscored_player_profile_current' in tables['whoscored_player_profiles']['notes']

    char_cols = _columns(tables['whoscored_player_characteristics'])
    assert char_cols['profile_captured_at']['nullable'] is False
    for as_of_col in ('category', 'characteristic_level', 'level_class'):
        assert char_cols[as_of_col].get('as_of_capture') is True, as_of_col
    assert 'as-of' in tables['whoscored_player_characteristics']['notes']

    # All 4 compact stage tables carry snapshot_captured_at NOT NULL and anti-leakage note
    for stage_tbl in sorted(GROUP_B_CONTEXT_STAGE_TABLES):
        scols = _columns(tables[stage_tbl])
        assert scols['snapshot_captured_at']['nullable'] is False, stage_tbl
        assert 'as-of' in tables[stage_tbl]['notes'], stage_tbl


def test_xref_contract_integrity(schema, tables):
    xref = schema['xref_contract']
    assert xref['context_bridge']['partition_columns'] == ['league', 'season']
    for entity, spec in xref['entity_sources'].items():
        for tbl in spec['tables']:
            assert tbl in tables, (entity, tbl)
            assert set(spec['columns']) <= set(_columns(tables[tbl])), (entity, tbl, spec['columns'])
    for consumer, spec in xref['gold_consumers_deferred'].items():
        tbl = spec['table']
        assert tbl in tables, consumer
        assert set(spec['columns']) <= set(_columns(tables[tbl])), (consumer, tbl, spec['columns'])


# ---- field_assignment.tsv & bronze_schemas.json ------------------------------


def test_bronze_fixture_has_all_22_wave1_whoscored_tables(bronze_fixture_wave1):
    assert set(bronze_fixture_wave1) == WAVE1_BRONZE_TABLES
    assert sum(len(cols) for cols in bronze_fixture_wave1.values()) == BRONZE_ROWS


def test_tsv_header_rows_and_no_quoting(assignment_rows):
    raw = ASSIGNMENT_PATH.read_text(encoding='utf-8')
    assert '"' not in raw
    assert '\\' not in raw
    assert all(line == line.rstrip(' \t') for line in raw.splitlines()), 'trailing whitespace in TSV'
    assert len(assignment_rows) == BRONZE_ROWS
    for r in assignment_rows:
        assert r['bronze_table'] and r['bronze_column'] and r['bronze_type'], r
        assert r['assignment'] in {'column', 'raw_json', 'raw', 'lineage', 'excluded'}, r


def test_tsv_matches_bronze_fixture_1_to_1_including_types(assignment_rows, bronze_fixture_wave1):
    actual: dict[str, dict[str, str]] = {}
    for r in assignment_rows:
        tbl, col_name, dtype = r['bronze_table'], r['bronze_column'], r['bronze_type']
        assert col_name not in actual.get(tbl, {}), f'duplicate bronze column: {tbl}.{col_name}'
        actual.setdefault(tbl, {})[col_name] = dtype
    assert actual == bronze_fixture_wave1


def test_tsv_targets_valid_and_reasons_non_empty(assignment_rows, tables, schema):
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


def test_retired_legacy_whoscored_silver_sql_deleted():
    present = [name for name in RETIRED_LEGACY_SQL if (SILVER_SQL_DIR / name).exists()]
    assert present == [], f'Retired legacy WhoScored Silver SQL still present: {present}'


def test_retired_legacy_whoscored_openmetadata_deleted():
    present = [
        name for name in RETIRED_LEGACY_OPENMETADATA if (OPENMETADATA_DIR / name).exists()
    ]
    assert present == [], f'Retired legacy WhoScored OpenMetadata YAML still present: {present}'
