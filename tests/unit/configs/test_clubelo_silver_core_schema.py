"""ClubElo Silver core schema (#2041) and its Bronze field assignment stay consistent.

The schema is checked against the real PyArrow Bronze schemas of the scrapers
(``scrapers/clubelo/daily.py``, ``scrapers/clubelo/history.py``): the TSV must
cover every Bronze column exactly once, in Arrow order, with the canonical
Trino type, and every target (primary or secondary) must exist in the YAML.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pyarrow as pa
import pytest
import yaml

from scrapers.clubelo import daily, history

CONFIG_DIR = Path(__file__).resolve().parents[3] / 'configs' / 'medallion' / 'clubelo_silver'
SCHEMA_PATH = CONFIG_DIR / 'core_schema.yaml'
ASSIGNMENT_PATH = CONFIG_DIR / 'field_assignment.tsv'

ALLOWED_TYPES = {'BIGINT', 'INTEGER', 'DOUBLE', 'BOOLEAN', 'VARCHAR', 'DATE', 'TIMESTAMP(6)'}
TABLE_KEYS = {
    'scope', 'task', 'grain', 'natural_key', 'partitioning', 'sources', 'dedup_order', 'columns', 'raw_json',
}
COLUMN_KEYS = {'name', 'type', 'nullable', 'from'}
TIMINGS = {'identity', 'pre_match', 'post_match', 'metadata'}
MATCH_TABLES = ('clubelo_club_match', 'clubelo_result', 'clubelo_fixture')
TABLE_NAMES = {
    'clubelo_club_rating_daily', 'clubelo_club', 'clubelo_club_elo_history',
    'clubelo_club_match', 'clubelo_result', 'clubelo_fixture',
}
DATA_BRONZE_TABLES = {
    'clubelo_rank_snapshot', 'clubelo_club_elo_point', 'clubelo_club_match',
    'clubelo_result', 'clubelo_fixture',
}
TSV_HEADER = [
    'bronze_table', 'bronze_column', 'bronze_type', 'assignment',
    'silver_table', 'silver_column', 'secondary_targets', 'reason',
]
BRONZE_ROWS = 155

# The 6 Bronze tables in TSV order, with their exact PyArrow schemas.
BRONZE_SCHEMAS = [
    ('clubelo_rank_snapshot', daily.SNAPSHOT_SCHEMA),
    ('clubelo_club_elo_point', history.SCHEMAS[history.POINT_TABLE]),
    ('clubelo_club_match', history.SCHEMAS[history.MATCH_TABLE]),
    ('clubelo_result', daily.RESULT_SCHEMA),
    ('clubelo_fixture', daily.FIXTURE_SCHEMA),
    ('clubelo_history_manifest', history.SCHEMAS[history.MANIFEST_TABLE]),
]

# Exact timing classes of the three match tables (ML anti-leakage legend).
TIMING_BY_TABLE = {
    'clubelo_club_match': {
        'identity': {'slug', 'row_seq'},
        'pre_match': {
            'match_date', 'venue', 'opp_slug', 'opp_tlc', 'opp_name', 'opp_country', 'opp_rank',
            'has_opp_slug', 'prior_delta', 'prior_delta_sigma', 'hfa', 'elo_pct',
        },
        'post_match': {
            'ft', 'et', 'pen', 'game_delta', 'game_delta_sigma', 'post_game_delta',
            'post_game_delta_sigma', 'elo_change', 'new_elo', 'new_rank', 'has_result',
        },
        'metadata': {'captured_rating_date', 'fetched_at', 'model_version'},
    },
    'clubelo_result': {
        'identity': {'match_date', 'home_key', 'away_key'},
        'pre_match': {
            'home_slug', 'home_tlc', 'home_name', 'home_country', 'home_rank', 'has_home_slug',
            'away_slug', 'away_tlc', 'away_name', 'away_country', 'away_rank', 'has_away_slug',
            'prior_delta', 'prior_delta_sigma', 'prior_delta_raw', 'hfa', 'elo_pct',
        },
        'post_match': {
            'ft', 'et', 'pen', 'game_delta', 'game_delta_sigma', 'post_game_delta',
            'post_game_delta_sigma', 'is_final',
        },
        'metadata': {'row_seq', 'rating_date', 'page_created_at', 'fetched_at', 'model_version'},
    },
    'clubelo_fixture': {
        'identity': {'rating_date', 'game_id'},
        'pre_match': {
            'kickoff_utc', 'competition', 'so_far_unit', 'draw_pct',
            'home_key', 'home_slug', 'home_tlc', 'home_name', 'home_country', 'home_rank',
            'home_so_far', 'home_win_pct', 'home_stake', 'home_stake_chance', 'home_stake_if_win',
            'home_stake_if_draw', 'home_stake_if_loss', 'has_home_slug',
            'away_key', 'away_slug', 'away_tlc', 'away_name', 'away_country', 'away_rank',
            'away_so_far', 'away_win_pct', 'away_stake', 'away_stake_chance', 'away_stake_if_win',
            'away_stake_if_draw', 'away_stake_if_loss', 'has_away_slug',
        },
        'post_match': set(),
        'metadata': {'row_seq', 'page_created_at', 'fetched_at', 'model_version'},
    },
}

NATURAL_KEYS = {
    'clubelo_club_rating_daily': ['rating_date', 'club_key'],
    'clubelo_club': ['club_key'],
    'clubelo_club_elo_history': ['slug', 'point_date'],
    'clubelo_club_match': ['slug', 'row_seq'],
    'clubelo_result': ['match_date', 'home_key', 'away_key'],
    'clubelo_fixture': ['rating_date', 'game_id'],
}

DEDUP_ORDERS = {
    'clubelo_club_rating_daily': ['_ingested_at DESC'],
    'clubelo_club': ['rating_date DESC', '_ingested_at DESC'],
    'clubelo_club_elo_history': ['captured_rating_date DESC NULLS LAST', 'fetched_at DESC NULLS LAST', '_ingested_at DESC'],
    'clubelo_club_match': ['captured_rating_date DESC NULLS LAST', 'fetched_at DESC NULLS LAST', '_ingested_at DESC'],
    'clubelo_result': ['rating_date DESC', 'fetched_at DESC NULLS LAST', '_ingested_at DESC'],
    'clubelo_fixture': ['fetched_at DESC NULLS LAST', '_ingested_at DESC'],
}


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
            # Every line is padded to 8 tab-separated fields: no omitted
            # trailing values, no extra columns beyond the header.
            assert None not in r, r
            assert None not in r.values(), r
            rows.append(r)
        return rows


def _columns(table):
    return {c['name']: c for c in table['columns']}


def _trino_type(arrow_type) -> str:
    """The canonical uppercase Trino type the TSV must print for an Arrow field."""
    if pa.types.is_date32(arrow_type):
        return 'DATE'
    if pa.types.is_timestamp(arrow_type):
        return 'TIMESTAMP(6)'
    if pa.types.is_string(arrow_type):
        return 'VARCHAR'
    if pa.types.is_int32(arrow_type):
        return 'INTEGER'
    if pa.types.is_int64(arrow_type):
        return 'BIGINT'
    if pa.types.is_float64(arrow_type):
        return 'DOUBLE'
    if pa.types.is_boolean(arrow_type):
        return 'BOOLEAN'
    raise AssertionError(f'unmapped Arrow type: {arrow_type}')


# ---- core_schema.yaml --------------------------------------------------------


def test_top_level(schema):
    assert schema['version'] == 1
    assert schema['source'] == 'clubelo'
    assert schema['context_columns'] == []
    lineage = {c['name']: c for c in schema['lineage_columns']}
    assert set(lineage) == {'_bronze_batch_id', '_bronze_ingested_at', '_bronze_source'}
    assert lineage['_bronze_batch_id']['from'] == '_batch_id'
    assert lineage['_bronze_ingested_at']['from'] == '_ingested_at'
    assert lineage['_bronze_source']['from'] == '_source'
    assert all(c['type'] in ALLOWED_TYPES for c in lineage.values())
    assert '_conform_issues_json' not in lineage


def test_table_count_and_names(tables):
    assert set(tables) == TABLE_NAMES


@pytest.mark.parametrize('key', sorted(TABLE_KEYS))
def test_tables_have_required_keys(tables, key):
    missing = [name for name, t in tables.items() if key not in t]
    assert not missing, f'{key} missing in {missing}'


def test_all_tables_global_unpartitioned_no_raw_json(tables):
    for name, t in tables.items():
        assert t['scope'] == 'global', name
        assert t['partitioning'] == [], name
        assert t['raw_json'] == [], name
        assert t['task'] in {2042, 2043}, name
        assert t['sources'] and all(s.startswith('clubelo_') for s in t['sources']), name


def test_no_league_or_season_columns(tables):
    # §8 seasonless/leagueless: no fake NULL league/season anywhere.
    for name, t in tables.items():
        cols = set(_columns(t))
        assert 'league' not in cols and 'season' not in cols, name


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
            assert c['from'].startswith(('clubelo_', 'derived:')), (name, c['name'], c['from'])


def test_natural_keys_exact(tables):
    assert {name: t['natural_key'] for name, t in tables.items()} == NATURAL_KEYS


def test_natural_keys_are_not_null_and_unconformed(tables):
    for name, t in tables.items():
        cols = _columns(t)
        assert set(t['natural_key']) <= set(cols), name
        for key in t['natural_key']:
            assert cols[key]['nullable'] is False, (name, key)
            assert 'conform' not in cols[key], f'{name}.{key}: key errors drop the row'


def test_dedup_orders_exact(tables):
    assert {name: t['dedup_order'] for name, t in tables.items()} == DEDUP_ORDERS


def test_model_version_in_every_table(tables):
    # R-17: web-2026 vs api-legacy separation is a declared column, not lineage.
    for name, t in tables.items():
        col = _columns(t).get('model_version')
        assert col is not None, name
        assert col['type'] == 'VARCHAR' and col['nullable'] is False, name
        assert col['from'].startswith('clubelo_')


def test_timing_complete_on_match_tables(tables):
    for name in MATCH_TABLES:
        actual: dict[str, set[str]] = {}
        for c in tables[name]['columns']:
            assert c.get('timing') in TIMINGS, (name, c['name'])
            actual.setdefault(c['timing'], set()).add(c['name'])
        for timing, cols in TIMING_BY_TABLE[name].items():
            if cols:
                assert actual.get(timing, set()) == cols, (name, timing)
            else:
                assert timing not in actual, (name, timing)  # e.g. fixture has no post_match
        assert sum(len(v) for v in actual.values()) == len(tables[name]['columns']), name


def test_timing_absent_on_non_match_tables(tables):
    for name, t in tables.items():
        if name in MATCH_TABLES:
            continue
        stray = [c['name'] for c in t['columns'] if 'timing' in c]
        assert not stray, (name, stray)


@pytest.mark.parametrize('table', sorted(MATCH_TABLES))
def test_pre_match_precedes_post_match(tables, table):
    # Explicit leakage boundary: scores/deltas are post_match, priors/ranks/forecasts pre_match.
    cols = _columns(tables[table])
    post = {'ft', 'et', 'pen', 'game_delta', 'game_delta_sigma', 'post_game_delta',
            'post_game_delta_sigma', 'is_final', 'has_result', 'elo_change', 'new_elo', 'new_rank'}
    pre = {'prior_delta', 'prior_delta_sigma', 'prior_delta_raw', 'hfa', 'elo_pct',
           'opp_rank', 'home_rank', 'away_rank', 'home_win_pct', 'away_win_pct', 'draw_pct'}
    for col in post & set(cols):
        assert cols[col]['timing'] == 'post_match', (table, col)
    for col in pre & set(cols):
        assert cols[col]['timing'] == 'pre_match', (table, col)


def test_derived_flags(tables):
    flags = [
        ('clubelo_club_match', 'has_opp_slug', 'clubelo_club_match.opp_slug IS NOT NULL'),
        ('clubelo_result', 'has_home_slug', 'clubelo_result.home_slug IS NOT NULL'),
        ('clubelo_result', 'has_away_slug', 'clubelo_result.away_slug IS NOT NULL'),
        ('clubelo_fixture', 'has_home_slug', 'clubelo_fixture.home_slug IS NOT NULL'),
        ('clubelo_fixture', 'has_away_slug', 'clubelo_fixture.away_slug IS NOT NULL'),
    ]
    for table, col, frm in flags:
        c = _columns(tables[table])[col]
        assert (c['type'], c['nullable'], c['from']) == ('BOOLEAN', False, f'derived: {frm}')


def test_club_derived_columns(tables):
    club = _columns(tables['clubelo_club'])
    assert club['has_history']['from'] == (
        "derived: EXISTS строка status='done' в clubelo_history_manifest для slug"
    )
    assert 'MIN(' in club['first_rating_date']['from']
    assert 'MAX(' in club['last_rating_date']['from']
    assert 'COUNT(DISTINCT' in club['rating_days_count']['from']
    assert club['rating_days_count']['type'] == 'BIGINT'
    assert club['manifest_club_name']['from'] == 'clubelo_history_manifest.club_name'
    for col in ('has_history', 'first_rating_date', 'last_rating_date', 'rating_days_count'):
        assert club[col]['nullable'] is False, col


def test_elo_delta_conform(tables):
    c = _columns(tables['clubelo_club_rating_daily'])['elo_delta_1d']
    assert c['type'] == 'DOUBLE' and c['nullable'] is True
    assert c['from'] == 'derived: TRY_CAST(clubelo_rank_snapshot.elo_delta_1d_raw AS DOUBLE)'
    assert c.get('conform') == 'try'
    # The only conformed column: no other column carries `conform`.
    for name, t in tables.items():
        for col in t['columns']:
            if col['name'] != 'elo_delta_1d':
                assert 'conform' not in col, (name, col['name'])


def test_history_fencing_notes(tables):
    for name in ('clubelo_club_elo_history', 'clubelo_club_match'):
        assert "status='done'" in tables[name]['row_source'], name
    notes = tables['clubelo_club_match']['notes']
    assert '135' in notes and '113' in notes  # dup counts vs (slug, row_seq)


def test_xref_contract(schema, tables):
    xref = schema['xref_contract']
    assert xref['primary_table'] == 'clubelo_club'
    club_cols = set(_columns(tables['clubelo_club']))
    assert set(xref['club_columns']) <= club_cols
    assert set(xref['match_reference_columns']) == set(MATCH_TABLES)
    for table, refs in xref['match_reference_columns'].items():
        assert set(refs) <= set(_columns(tables[table])), (table, refs)


# ---- field_assignment.tsv ----------------------------------------------------


def test_tsv_header_rows_and_no_quoting(assignment_rows):
    raw = ASSIGNMENT_PATH.read_text(encoding='utf-8')
    assert '"' not in raw  # NO quoting
    assert all(line == line.rstrip(' \t') for line in raw.splitlines()), 'trailing whitespace in TSV'
    assert len(assignment_rows) == BRONZE_ROWS
    for r in assignment_rows:
        assert r['bronze_table'] and r['bronze_column'] and r['bronze_type'], r
        assert r['assignment'], r


def test_tsv_covers_bronze_schemas_exactly(assignment_rows):
    expected = [
        (table, field.name, _trino_type(field.type))
        for table, arrow in BRONZE_SCHEMAS
        for field in arrow
    ]
    assert len(expected) == BRONZE_ROWS
    actual = [(r['bronze_table'], r['bronze_column'], r['bronze_type']) for r in assignment_rows]
    assert actual == expected  # exact columns, order and canonical types


def test_no_excluded_columns_on_data_tables(assignment_rows):
    for r in assignment_rows:
        if r['bronze_table'] in DATA_BRONZE_TABLES:
            assert r['assignment'] in {'column', 'lineage'}, r
    excluded = [r for r in assignment_rows if r['assignment'] == 'excluded']
    assert {r['bronze_table'] for r in excluded} == {'clubelo_history_manifest'}
    assert len(excluded) == 18


def test_assignments_have_valid_targets(assignment_rows, tables, schema):
    lineage_names = {c['name']: c for c in schema['lineage_columns']}
    for r in assignment_rows:
        kind, table, column = r['assignment'], r['silver_table'], r['silver_column']
        assert kind in {'column', 'lineage', 'excluded'}, r
        if kind == 'excluded':
            assert not table and not column and not r['secondary_targets'], r
            assert len(r['reason']) >= 10, f"{r['bronze_column']}: excluded needs a concrete reason"
            continue
        assert table in tables, r
        if kind == 'lineage':
            assert r['bronze_column'] in {'_batch_id', '_ingested_at', '_source'}, r
            assert column in lineage_names, r
        else:
            assert column in _columns(tables[table]), r


def test_lineage_rows_only_for_meta_columns(assignment_rows):
    meta = {'_batch_id', '_ingested_at', '_source'}
    for r in assignment_rows:
        if r['bronze_table'] in DATA_BRONZE_TABLES:
            assert (r['assignment'] == 'lineage') == (r['bronze_column'] in meta), r


def test_lineage_types_match(assignment_rows, schema):
    lineage = {c['name']: c for c in schema['lineage_columns']}
    for r in assignment_rows:
        if r['assignment'] == 'lineage':
            assert lineage[r['silver_column']]['type'] == r['bronze_type'], r


def test_column_types_match_where_direct(assignment_rows, tables):
    for r in assignment_rows:
        if r['assignment'] != 'column':
            continue
        col = _columns(tables[r['silver_table']])[r['silver_column']]
        if col['from'] == f"{r['bronze_table']}.{r['bronze_column']}":
            assert col['type'] == r['bronze_type'], (r, col['type'])


def test_secondary_targets_exist(assignment_rows, tables, schema):
    lineage_names = {c['name'] for c in schema['lineage_columns']}
    for r in assignment_rows:
        if not r['secondary_targets']:
            continue
        for target in r['secondary_targets'].split(','):
            table, _, column = target.partition('.')
            assert table in tables, (r, target)
            assert column in set(_columns(tables[table])) | lineage_names, (r, target)


def test_expected_secondary_targets(assignment_rows):
    by_key = {(r['bronze_table'], r['bronze_column']): r for r in assignment_rows}

    def secondary(bronze_table, bronze_column):
        r = by_key[(bronze_table, bronze_column)]
        assert r['secondary_targets'], r
        return {t.strip() for t in r['secondary_targets'].split(',')}

    # Snapshot columns that also feed clubelo_club / derived columns.
    assert secondary('clubelo_rank_snapshot', 'rating_date') == {
        'clubelo_club.first_rating_date', 'clubelo_club.last_rating_date', 'clubelo_club.rating_days_count',
    }
    assert secondary('clubelo_rank_snapshot', 'club_key') == {'clubelo_club.club_key'}
    assert secondary('clubelo_rank_snapshot', 'elo_delta_1d_raw') == {'clubelo_club_rating_daily.elo_delta_1d'}
    for col in ('_source', '_ingested_at', '_batch_id'):
        assert secondary('clubelo_rank_snapshot', col) == {f'clubelo_club._bronze{col}'}
    # has_*_slug flags are fed by their *_slug columns.
    assert secondary('clubelo_club_match', 'opp_slug') == {'clubelo_club_match.has_opp_slug'}
    assert secondary('clubelo_result', 'home_slug') == {'clubelo_result.has_home_slug'}
    assert secondary('clubelo_result', 'away_slug') == {'clubelo_result.has_away_slug'}
    assert secondary('clubelo_fixture', 'home_slug') == {'clubelo_fixture.has_home_slug'}
    assert secondary('clubelo_fixture', 'away_slug') == {'clubelo_fixture.has_away_slug'}
    # Manifest: exactly two projected columns.
    status = by_key[('clubelo_history_manifest', 'status')]
    assert (status['assignment'], status['silver_table'], status['silver_column']) == (
        'column', 'clubelo_club', 'has_history')
    club_name = by_key[('clubelo_history_manifest', 'club_name')]
    assert (club_name['assignment'], club_name['silver_table'], club_name['silver_column']) == (
        'column', 'clubelo_club', 'manifest_club_name')


def test_every_yaml_column_is_covered_by_tsv(assignment_rows, tables):
    covered = set()
    for r in assignment_rows:
        if r['assignment'] == 'column':
            covered.add((r['silver_table'], r['silver_column']))
        for target in r['secondary_targets'].split(','):
            if target.strip():
                table, _, column = target.strip().partition('.')
                covered.add((table, column))
    expected = {(name, c['name']) for name, t in tables.items() for c in t['columns']}
    assert expected <= covered, sorted(expected - covered)
