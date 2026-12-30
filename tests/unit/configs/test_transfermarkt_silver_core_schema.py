"""Transfermarkt Silver core schema (#2848, epic #2847) and Bronze field assignment tests."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_DIR = REPO_ROOT / 'configs' / 'medallion' / 'transfermarkt_silver'
SCHEMA_PATH = CONFIG_DIR / 'core_schema.yaml'
ASSIGNMENT_PATH = CONFIG_DIR / 'field_assignment.tsv'
README_PATH = CONFIG_DIR / 'README.md'
BRONZE_FIXTURE_PATH = REPO_ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
SILVER_SQL_DIR = REPO_ROOT / 'dags' / 'sql' / 'silver'
OPENMETADATA_DIR = REPO_ROOT / 'configs' / 'openmetadata' / 'descriptions'

ALLOWED_TYPES = {'BIGINT', 'INTEGER', 'DOUBLE', 'BOOLEAN', 'VARCHAR', 'DATE', 'TIMESTAMP(6)'}
TABLE_KEYS = {
    'scope', 'task', 'pit_quality', 'grain', 'natural_key', 'partitioning',
    'sources', 'dedup_order', 'row_source', 'columns', 'raw_json',
}
COLUMN_KEYS = {'name', 'type', 'nullable', 'from', 'timing'}
PIT_QUALITIES = {'revisioned', 'last_write'}
TIMINGS = {'identity', 'point_in_time', 'forecast', 'post_period', 'metadata'}

GROUP_A_TABLES = {
    'transfermarkt_competitions',
    'transfermarkt_competition_editions',
    'transfermarkt_clubs',
    'transfermarkt_squad_memberships',
    'transfermarkt_player_observations',
    'transfermarkt_players',
    'transfermarkt_market_value_points',
    'transfermarkt_transfer_events',
}
GROUP_B_TABLES = {
    'transfermarkt_coach_stints',
    'transfermarkt_player_injury_history',
    'transfermarkt_player_absence_history',
    'transfermarkt_achievements',
    'transfermarkt_national_career',
    'transfermarkt_player_representation',
    'transfermarkt_club_staff',
    'transfermarkt_referee_aggregates',
}
TABLE_NAMES = GROUP_A_TABLES | GROUP_B_TABLES

WAVE1_BRONZE_TABLES = {
    'transfermarkt_competitions',
    'transfermarkt_competition_editions',
    'transfermarkt_club_profile_observations',
    'transfermarkt_squad_memberships',
    'transfermarkt_player_attribute_observations',
    'transfermarkt_player_contract_observations',
    'transfermarkt_market_value_points',
    'transfermarkt_transfer_events',
    'transfermarkt_coach_stints',
    'transfermarkt_player_injury_history_observations',
    'transfermarkt_player_absence_history_observations',
    'transfermarkt_achievement_observations',
    'transfermarkt_national_career_aggregate_observations',
    'transfermarkt_player_representation_observations',
    'transfermarkt_club_staff_observations',
    'transfermarkt_referee_aggregate_observations',
}
WAVE2_BRONZE_TABLES = {
    'transfermarkt_club_value_observations',
    'transfermarkt_current_injury_observations',
    'transfermarkt_club_suspension_risk_observations',
    'transfermarkt_attendance_observations',
    'transfermarkt_stadium_observations',
    'transfermarkt_club_stadium_relations',
    'transfermarkt_national_tournament_participant_observations',
    'transfermarkt_agency_statistics_page_observations',
    'transfermarkt_club_absence_observations',
    'transfermarkt_rumour_observations',
    'transfermarkt_coach_profiles',
}
NATIVE_BRONZE_TABLES = WAVE1_BRONZE_TABLES | WAVE2_BRONZE_TABLES
LEGACY_BRONZE_TABLES = {
    'transfermarkt_players',
    'transfermarkt_transfers',
    'transfermarkt_coaches',
    'transfermarkt_market_value_history',
}

RETIRED_SILVER_SQL = (
    'transfermarkt_coaches.sql.j2',
    'transfermarkt_coach_profiles_v2.sql',
    'transfermarkt_coach_stints_v2.sql',
    'transfermarkt_competition_editions_v2.sql',
    'transfermarkt_competitions_v2.sql',
    'transfermarkt_market_value_history.sql',
    'transfermarkt_market_value_points_v2.sql',
    'transfermarkt_player_attribute_observations_v2.sql',
    'transfermarkt_player_attributes_v2.sql',
    'transfermarkt_player_contract_observations_v2.sql',
    'transfermarkt_player_team_season_assignment_v2.sql',
    'transfermarkt_player_xref_global_v2.sql',
    'transfermarkt_squad_memberships_v2.sql',
    'transfermarkt_transfer_events_v2.sql.j2',
    'transfermarkt_transfers.sql.j2',
)

TSV_HEADER = [
    'bronze_table', 'bronze_column', 'bronze_type', 'wave', 'assignment',
    'silver_table', 'silver_column', 'secondary_targets', 'reason',
]

BRONZE_ROWS = 847


@pytest.fixture(scope='module')
def schema():
    return yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))


@pytest.fixture(scope='module')
def tables(schema):
    return schema['tables']


@pytest.fixture(scope='module')
def bronze_fixture_native_tables():
    data = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
    return {
        fqn.removeprefix('bronze.'): {
            col: dtype.upper() for col, dtype in meta['columns'].items()
        }
        for fqn, meta in data.items()
        if fqn.startswith('bronze.transfermarkt_')
        and fqn.removeprefix('bronze.') not in LEGACY_BRONZE_TABLES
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


# ---- README & top-level ------------------------------------------------------


def test_readme_present_and_lists_all_16_tables_and_boundaries():
    text = README_PATH.read_text(encoding='utf-8')
    for name in TABLE_NAMES:
        assert name in text, name
    assert 'transfermarkt_archive_*' in text
    assert 'UPPER' in text
    assert 'LAG()' in text
    assert 'fee_kind' in text
    assert 'is_value_removed' in text
    assert 'edition_end_date' in text
    assert '12 120' in text


def test_top_level(schema):
    assert schema['version'] == 1
    assert schema['source'] == 'transfermarkt'
    assert schema['context_columns'] == []
    lineage = {c['name']: c for c in schema['lineage_columns']}
    assert set(lineage) == {
        '_bronze_batch_id',
        '_bronze_ingested_at',
        '_bronze_source_body_hash',
        '_bronze_raw_capture_id',
        '_bronze_source_capture_id',
    }
    assert all(c['type'] in ALLOWED_TYPES for c in lineage.values())
    assert '_silver_created_at' not in lineage
    assert '_conform_issues_json' not in lineage
    assert set(schema['enums']['pit_quality']) == PIT_QUALITIES
    assert set(schema['enums']['timing']) == TIMINGS
    assert set(schema['enums']['fee_kind']) == {
        'paid', 'free', 'loan', 'loan_end', 'undisclosed', 'unknown', 'draft',
    }


def test_table_count_and_names(tables):
    assert len(tables) == 16
    assert set(tables) == TABLE_NAMES


@pytest.mark.parametrize('key', sorted(TABLE_KEYS))
def test_tables_have_required_keys(tables, key):
    missing = [name for name, t in tables.items() if key not in t]
    assert not missing, f'{key} missing in {missing}'


def test_scopes_partitions_tasks_and_pit_quality(tables):
    for name, t in tables.items():
        assert t['scope'] == 'global', name
        assert t['partitioning'] == [], name
        assert t['pit_quality'] in PIT_QUALITIES, (name, t['pit_quality'])
        assert t['sources'] and all(s in WAVE1_BRONZE_TABLES for s in t['sources']), name
        if name in GROUP_A_TABLES:
            assert t['task'] == 2849, name
        else:
            assert t['task'] == 2850, name


def test_columns_and_raw_json_well_formed_with_complete_timing(tables, schema):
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
            assert c['from'].startswith(('transfermarkt_', 'derived:')), (name, c['name'], c['from'])
            assert c['timing'] in TIMINGS, (name, c['name'], c['timing'])
        for r in t['raw_json']:
            assert r['name'].endswith('_json'), (name, r['name'])
            assert r.get('type', 'VARCHAR') == 'VARCHAR', (name, r['name'])
            assert r.get('nullable') is True, (name, r['name'])
            assert r['from'].startswith(('transfermarkt_', 'derived:')) and r['holds'], (name, r['name'])
            assert r['timing'] in TIMINGS, (name, r['name'], r['timing'])
        identity_cols = {c['name'] for c in t['columns'] if c['timing'] == 'identity'}
        assert identity_cols == set(t['natural_key']), name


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


def test_design_invariants_across_tables(tables):
    # transfer_id is 64-char SHA-256 hex -> strictly VARCHAR
    tx_cols = _columns(tables['transfermarkt_transfer_events'])
    assert tx_cols['transfer_id']['type'] == 'VARCHAR'
    assert tx_cols['fee_kind']['nullable'] is False
    assert tx_cols['fee_eur']['nullable'] is True
    assert tx_cols['fee_text']['type'] == 'VARCHAR'
    assert tx_cols['is_upcoming']['timing'] == 'forecast'
    assert tx_cols['is_loan_end']['nullable'] is False

    # Removed market values stay with value_eur IS NULL
    mv_cols = _columns(tables['transfermarkt_market_value_points'])
    assert mv_cols['is_value_removed']['nullable'] is False
    assert mv_cols['value_eur']['nullable'] is True
    assert mv_cols['player_id']['type'] == 'BIGINT'
    assert 'player_id_raw' in mv_cols

    # Reserved "current" renamed + derived non-null edition_end_date
    ed_cols = _columns(tables['transfermarkt_competition_editions'])
    assert 'is_current' in ed_cols and 'current' not in ed_cols
    assert ed_cols['edition_end_date']['type'] == 'DATE'
    assert ed_cols['edition_end_date']['nullable'] is False

    # LAG() state compression bounds (A->B->A safe)
    for tbl in ('transfermarkt_player_observations', 'transfermarkt_club_staff'):
        cols = _columns(tables[tbl])
        assert 'first_observed_at' in cols and 'last_observed_at' in cols
        assert 'observation_count' in cols
        assert tables[tbl]['pit_quality'] == 'revisioned'

    # appointed_date nullable and outside natural_key (480 NULLs in live Bronze)
    staff = tables['transfermarkt_club_staff']
    assert 'appointed_date' not in staff['natural_key']
    assert _columns(staff)['appointed_date']['nullable'] is True

    # National career wide pivot (appearances, goals post_period)
    nat_cols = _columns(tables['transfermarkt_national_career'])
    assert nat_cols['appearances']['timing'] == 'post_period'
    assert nat_cols['goals']['timing'] == 'post_period'

    # Referee EAV post_period
    ref_cols = _columns(tables['transfermarkt_referee_aggregates'])
    assert 'metric' in ref_cols and ref_cols['metric_value']['timing'] == 'post_period'
    assert ref_cols['metric_value']['type'] == 'DOUBLE'
    assert 'metric_value_raw' in ref_cols

    # Injury history raw_json + source_capture_id excluded from natural_key
    assert set(_raw(tables['transfermarkt_player_injury_history'])) == {'affected_clubs_json'}
    assert 'source_capture_id' not in tables['transfermarkt_achievements']['natural_key']
    assert 'source_capture_id' not in tables['transfermarkt_player_representation']['natural_key']

    # Players table chooses by edition_end_date and carries ML warning
    players = tables['transfermarkt_players']
    assert players['pit_quality'] == 'last_write'
    assert 'edition_end_date' in players['dedup_order'][0]
    assert 'latest_edition_end_date' in _columns(players)


def test_xref_contract_integrity(schema, tables):
    xref = schema['xref_contract']
    assert xref['context_bridge']['partition_columns'] == []
    for entity, spec in xref['entity_sources'].items():
        for tbl in spec['tables']:
            assert tbl in tables, (entity, tbl)
            req_cols = spec.get('by_table', {}).get(tbl, spec['columns'])
            assert set(req_cols) <= set(_columns(tables[tbl])), (entity, tbl, req_cols)
    for consumer, spec in xref['gold_consumers_deferred'].items():
        tbl = spec['table']
        assert tbl in tables, consumer
        assert set(spec['columns']) <= set(_columns(tables[tbl])), (consumer, tbl, spec['columns'])


# ---- field_assignment.tsv & bronze_schemas.json ------------------------------


def test_bronze_fixture_has_all_27_native_tables_and_no_archive(bronze_fixture_native_tables):
    assert set(bronze_fixture_native_tables) == NATIVE_BRONZE_TABLES
    assert len(bronze_fixture_native_tables) == 27
    assert sum(len(cols) for cols in bronze_fixture_native_tables.values()) == BRONZE_ROWS
    assert not any(t.startswith('transfermarkt_archive_') for t in bronze_fixture_native_tables)


def test_tsv_header_rows_and_no_quoting(assignment_rows):
    raw = ASSIGNMENT_PATH.read_text(encoding='utf-8')
    assert '"' not in raw
    assert '\\' not in raw
    assert all(line == line.rstrip(' \t') for line in raw.splitlines()), 'trailing whitespace in TSV'
    assert len(assignment_rows) == BRONZE_ROWS
    for r in assignment_rows:
        assert r['bronze_table'] and r['bronze_column'] and r['bronze_type'], r
        assert r['wave'] in {'wave1', 'wave2'}, r
        if r['wave'] == 'wave1':
            assert r['assignment'] in {'column', 'raw_json', 'raw', 'lineage', 'excluded'}, r
        else:
            assert r['assignment'] == 'deferred_wave2', r


def test_tsv_matches_bronze_fixture_1_to_1_including_types(assignment_rows, bronze_fixture_native_tables):
    actual: dict[str, dict[str, str]] = {}
    wave1_seen = set()
    wave2_seen = set()
    for r in assignment_rows:
        tbl, col_name, dtype = r['bronze_table'], r['bronze_column'], r['bronze_type']
        assert not tbl.startswith('transfermarkt_archive_'), tbl
        assert col_name not in actual.get(tbl, {}), f'duplicate bronze column: {tbl}.{col_name}'
        actual.setdefault(tbl, {})[col_name] = dtype
        if r['wave'] == 'wave1':
            wave1_seen.add(tbl)
        else:
            wave2_seen.add(tbl)
    assert actual == bronze_fixture_native_tables
    assert wave1_seen == WAVE1_BRONZE_TABLES
    assert wave2_seen == WAVE2_BRONZE_TABLES


def test_tsv_targets_valid_and_reasons_meaningful(assignment_rows, tables, schema):
    lineage_names = {c['name'] for c in schema['lineage_columns']}
    for r in assignment_rows:
        kind, table, column = r['assignment'], r['silver_table'], r['silver_column']
        if kind in {'excluded', 'deferred_wave2'}:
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


def test_retired_legacy_sql_and_silver_openmetadata_deleted():
    present_sql = [name for name in RETIRED_SILVER_SQL if (SILVER_SQL_DIR / name).exists()]
    assert present_sql == [], f'Retired Transfermarkt Silver SQL still present: {present_sql}'
    # Charter §8 transfermarkt_players.sql (re-created in C2 #2849) must not read legacy bronze.transfermarkt_players
    players_sql = SILVER_SQL_DIR / 'transfermarkt_players.sql'
    if players_sql.exists():
        assert 'iceberg.bronze.transfermarkt_players' not in players_sql.read_text(encoding='utf-8').lower()
    present_om = sorted(p.name for p in OPENMETADATA_DIR.glob('silver_transfermarkt_*.yaml'))
    assert present_om == [], f'Retired Transfermarkt Silver OpenMetadata YAMLs still present: {present_om}'
    # Legacy Gold OpenMetadata YAML retired in #2903.
    assert not (OPENMETADATA_DIR / 'transfermarkt_team_season_market_value_v2.yaml').exists()
