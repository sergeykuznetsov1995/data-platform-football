"""ESPN Silver core schema (#2703, epic #2702) and its Bronze field assignment stay consistent.

Checks ``configs/medallion/espn_silver/{core_schema.yaml,field_assignment.tsv}``
against the real PyArrow schemas of ``scrapers/espn/{bronze_schema,deep_schema}.py``:
all 206 columns across the 5 native Bronze tables must be covered in exact Arrow
order with canonical Trino types, zero domain columns excluded, valid Silver
targets, complete ML anti-leakage ``timing`` tags, and a valid ``xref_contract``.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pyarrow as pa
import pytest
import yaml

from scrapers.espn import bronze_schema, deep_schema

CONFIG_DIR = Path(__file__).resolve().parents[3] / 'configs' / 'medallion' / 'espn_silver'
SCHEMA_PATH = CONFIG_DIR / 'core_schema.yaml'
ASSIGNMENT_PATH = CONFIG_DIR / 'field_assignment.tsv'
README_PATH = CONFIG_DIR / 'README.md'

ALLOWED_TYPES = {'BIGINT', 'INTEGER', 'DOUBLE', 'BOOLEAN', 'VARCHAR', 'DATE', 'TIMESTAMP(6)'}
TABLE_KEYS = {
    'scope', 'task', 'grain', 'natural_key', 'partitioning',
    'sources', 'dedup_order', 'row_source', 'columns', 'raw_json',
}
COLUMN_KEYS = {'name', 'type', 'nullable', 'from', 'timing'}
TIMINGS = {'identity', 'pre_match', 'post_match', 'metadata'}

NATIVE_BRONZE_TABLES = {
    'espn_match', 'espn_match_lineup', 'espn_team_stats', 'espn_match_events', 'espn_plays',
}
TABLE_NAMES = {
    'espn_matches',
    'espn_match_teams',
    'espn_match_lineups',
    'espn_match_events',
    'espn_match_plays',
    'espn_match_team_deep_stats',
    'espn_match_player_deep_stats',
}
TSV_HEADER = [
    'bronze_table', 'bronze_column', 'bronze_type', 'assignment',
    'silver_table', 'silver_column', 'secondary_targets', 'reason',
]
BRONZE_ROWS = 206

BRONZE_SCHEMAS = [
    ('espn_match', bronze_schema.MATCH_SCHEMA),
    ('espn_match_lineup', bronze_schema.LINEUP_SCHEMA),
    ('espn_team_stats', bronze_schema.TEAM_STATS_SCHEMA),
    ('espn_match_events', bronze_schema.EVENTS_SCHEMA),
    ('espn_plays', deep_schema.PLAYS_SCHEMA),
]

NATURAL_KEYS = {
    'espn_matches': ['competition_slug', 'season_year', 'event_id'],
    'espn_match_teams': ['competition_slug', 'season_year', 'event_id', 'team_id'],
    'espn_match_lineups': ['competition_slug', 'season_year', 'event_id', 'team_id', 'athlete_id'],
    'espn_match_events': ['competition_slug', 'season_year', 'event_id', 'kind', 'event_key'],
    'espn_match_plays': ['competition_slug', 'season_year', 'event_id', 'play_id'],
    'espn_match_team_deep_stats': [
        'competition_slug', 'season_year', 'event_id', 'team_id', 'stat_category', 'stat_name',
    ],
    'espn_match_player_deep_stats': [
        'competition_slug', 'season_year', 'event_id', 'team_id', 'athlete_id',
        'stat_category', 'stat_name',
    ],
}

CANONICAL_DEDUP_ORDER = ['_ingested_at DESC', '_source_fetched_at DESC', '_batch_id DESC']
FRACTION_PCT_COLUMNS = {'cross_pct', 'longball_pct', 'pass_pct', 'shot_pct', 'tackle_pct'}
ALL_PCT_COLUMNS = FRACTION_PCT_COLUMNS | {'possession_pct'}
EVENT_FLAG_COLUMNS = {'scoring_play', 'red_card', 'yellow_card', 'penalty_kick', 'own_goal'}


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


def _raw(table):
    return {r['name']: r for r in table['raw_json']}


def _trino_type(arrow_type) -> str:
    if pa.types.is_date32(arrow_type):
        return 'DATE'
    if pa.types.is_timestamp(arrow_type):
        return 'TIMESTAMP(6)'
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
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


def test_readme_present():
    text = README_PATH.read_text(encoding='utf-8')
    for name in TABLE_NAMES:
        assert name in text, name


def test_top_level(schema):
    assert schema['version'] == 1
    assert schema['source'] == 'espn'
    assert schema['context_columns'] == ['competition_slug', 'season_year']
    lineage = {c['name']: c for c in schema['lineage_columns']}
    assert set(lineage) == {
        '_bronze_batch_id',
        '_bronze_fetched_at',
        '_bronze_ingested_at',
        '_parser_version',
        '_raw_uri',
    }
    assert lineage['_bronze_batch_id'] == {'name': '_bronze_batch_id', 'type': 'VARCHAR', 'from': '_batch_id'}
    assert lineage['_bronze_fetched_at'] == {
        'name': '_bronze_fetched_at', 'type': 'TIMESTAMP(6)', 'from': '_source_fetched_at',
    }
    assert lineage['_bronze_ingested_at'] == {
        'name': '_bronze_ingested_at', 'type': 'TIMESTAMP(6)', 'from': '_ingested_at',
    }
    assert lineage['_parser_version'] == {'name': '_parser_version', 'type': 'VARCHAR', 'from': 'parser_version'}
    assert lineage['_raw_uri'] == {'name': '_raw_uri', 'type': 'VARCHAR', 'from': 'raw_uri'}
    assert '_silver_created_at' not in lineage
    assert '_conform_issues_json' not in lineage


def test_table_count_and_names(tables):
    assert set(tables) == TABLE_NAMES


@pytest.mark.parametrize('key', sorted(TABLE_KEYS))
def test_tables_have_required_keys(tables, key):
    missing = [name for name, t in tables.items() if key not in t]
    assert not missing, f'{key} missing in {missing}'


def test_all_tables_context_partitioned_and_native_sources(tables, schema):
    context = schema['context_columns']
    summary_tables = {'espn_matches', 'espn_match_teams', 'espn_match_lineups', 'espn_match_events'}
    for name, t in tables.items():
        assert t['scope'] == 'context', name
        assert t['partitioning'] == context, name
        assert t['natural_key'][:2] == context, name
        assert t['dedup_order'] == CANONICAL_DEDUP_ORDER, name
        expected_task = 2704 if name in summary_tables else 2705
        assert t['task'] == expected_task, name
        assert t['sources'] and set(t['sources']) <= NATIVE_BRONZE_TABLES, (name, t['sources'])


def test_no_legacy_league_or_season_columns(tables):
    for name, t in tables.items():
        cols = set(_columns(t))
        assert 'league' not in cols and 'season' not in cols, name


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
            assert c['timing'] in TIMINGS, (name, c['name'], c['timing'])
            assert c.get('conform', 'try') == 'try', (name, c['name'])
            assert c['from'].startswith(('espn_', 'derived:')), (name, c['name'], c['from'])
        for r in t['raw_json']:
            assert r['name'].endswith('_json'), (name, r['name'])
            assert r.get('type', 'VARCHAR') == 'VARCHAR', (name, r['name'])
            assert r.get('nullable') is True, (name, r['name'])
            assert r.get('timing') in TIMINGS, (name, r['name'])
            assert r['from'].startswith(('espn_', 'derived:')) and r['holds'], (name, r['name'])


def test_natural_keys_exact_not_null_and_first(tables):
    assert {name: t['natural_key'] for name, t in tables.items()} == NATURAL_KEYS
    for name, t in tables.items():
        nk = t['natural_key']
        col_list = [c['name'] for c in t['columns']]
        assert col_list[:len(nk)] == nk, f'{name}: natural_key columns must come first'
        cols = _columns(t)
        for key in nk:
            assert cols[key]['nullable'] is False, (name, key)
            assert 'conform' not in cols[key], f'{name}.{key}: key columns are not TRY-conformed'
        assert cols['competition_slug']['type'] == 'VARCHAR'
        assert cols['season_year']['type'] == 'INTEGER'
        assert cols['event_id']['type'] == 'BIGINT'


def test_timing_identity_and_leakage_boundaries(tables):
    post_leak_tokens = {
        'status', 'terminal', 'played_final', 'terminal_nonplayed', 'attendance',
        'home_score', 'away_score', 'home_score_h1', 'away_score_h1',
        'home_score_h2', 'away_score_h2', 'home_score_et', 'away_score_et',
        'home_shootout', 'away_shootout', 'home_aggregate', 'away_aggregate',
        'advance_team_id', 'subbed_in', 'subbed_out', 'sub_in_minute',
        'sub_in_added_minute', 'sub_in_raw', 'sub_out_minute', 'sub_out_added_minute',
        'sub_out_raw', 'replaced_athlete_id', 'possession_pct', 'xg', 'xgot',
        'stat_value', 'stat_display_value', 'scoring_play', 'red_card', 'yellow_card',
        'penalty_kick', 'own_goal',
    }
    pre_match_tokens = {
        'season_slug', 'match_date', 'kickoff_utc', 'kickoff_confirmed',
        'home_team_id', 'home_team_name', 'away_team_id', 'away_team_name',
        'venue_id', 'venue_name', 'side', 'is_home', 'starter',
        'jersey_number', 'jersey_raw', 'position', 'formation_place', 'formation_place_raw',
    }
    for name, t in tables.items():
        cols = _columns(t)
        identity_cols = {c['name'] for c in t['columns'] if c['timing'] == 'identity'}
        assert identity_cols == set(t['natural_key']), name
        for col in post_leak_tokens & set(cols):
            assert cols[col]['timing'] == 'post_match', (name, col)
        for col in pre_match_tokens & set(cols):
            assert cols[col]['timing'] == 'pre_match', (name, col)


def test_espn_matches_contract(tables):
    t = tables['espn_matches']
    cols = _columns(t)
    assert cols['season_slug']['type'] == 'VARCHAR' and cols['season_slug']['nullable'] is False
    assert cols['match_date']['type'] == 'DATE'
    for flag in ('is_duplicate_edition', 'has_lineup', 'has_team_stats', 'has_events', 'has_deep_completed'):
        assert cols[flag]['type'] == 'BOOLEAN' and cols[flag]['nullable'] is False, flag
        assert cols[flag]['from'].startswith('derived:'), flag
    assert set(_raw(t)) == {'officials_json', 'anomalies_json'}


def test_espn_match_teams_stats_and_pct_scale(tables):
    t = tables['espn_match_teams']
    cols = _columns(t)
    expected_counters = set(bronze_schema.TEAM_STAT_COLUMNS) - ALL_PCT_COLUMNS
    assert len(expected_counters) == 22
    for stat in expected_counters:
        assert cols[stat]['type'] == 'INTEGER', stat
        assert cols[stat]['timing'] == 'post_match', stat
    assert cols['possession_pct']['type'] == 'DOUBLE'
    for pct in FRACTION_PCT_COLUMNS:
        assert cols[pct]['type'] == 'DOUBLE', pct
        assert '* 100.0' in cols[pct]['from'], pct
    for meta in ('has_deep_stats', 'deep_parser_version', 'deep_has_xg', 'deep_players_state'):
        assert meta in cols, meta
    assert cols['has_deep_stats']['nullable'] is False
    assert set(_raw(t)) == {
        'deep_unused_athlete_ids_json', 'deep_manifest_json', 'deep_roster_manifest_json',
    }


def test_espn_match_lineups_contract(tables):
    t = tables['espn_match_lineups']
    cols = _columns(t)
    assert len(bronze_schema.LINEUP_STAT_COLUMNS) == 15
    for stat in bronze_schema.LINEUP_STAT_COLUMNS:
        assert cols[stat]['type'] == 'INTEGER', stat
        assert cols[stat]['timing'] == 'post_match', stat
    for num_col, raw_col in (('jersey_number', 'jersey_raw'), ('formation_place', 'formation_place_raw')):
        assert cols[num_col]['type'] == 'INTEGER' and cols[num_col].get('conform') == 'try'
        assert cols[raw_col]['type'] == 'VARCHAR'
    for sub_col in ('sub_in_minute', 'sub_in_added_minute', 'sub_out_minute', 'sub_out_added_minute'):
        assert cols[sub_col]['type'] == 'INTEGER' and cols[sub_col]['timing'] == 'post_match'
    assert cols['sub_in_raw']['type'] == 'VARCHAR' and cols['sub_out_raw']['type'] == 'VARCHAR'
    assert cols['replaced_athlete_id']['type'] == 'BIGINT'
    assert cols['has_deep_stats'] and cols['has_deep_stats']['nullable'] is False
    assert set(_raw(t)) == {'substitutions_json'}


def test_espn_match_events_and_plays_contracts(tables):
    ev = tables['espn_match_events']
    ev_cols = _columns(ev)
    for col in ('minute', 'added_minute', 'home_score', 'away_score', 'period'):
        assert ev_cols[col]['type'] == 'INTEGER', col
    assert ev_cols['clock_seconds']['type'] == 'DOUBLE'
    assert ev_cols['primary_athlete_id']['type'] == 'BIGINT'
    assert ev_cols['secondary_athlete_id']['type'] == 'BIGINT'
    for flag in EVENT_FLAG_COLUMNS:
        assert ev_cols[flag]['type'] == 'BOOLEAN', flag
    assert set(_raw(ev)) == {'athlete_ids_json'}

    pl = tables['espn_match_plays']
    pl_cols = _columns(pl)
    assert "deep_state = 'completed'" in pl['row_source']
    for col in ('primary_athlete_id', 'secondary_athlete_id'):
        assert pl_cols[col]['type'] == 'BIGINT', col
    for col in ('primary_participant_type', 'secondary_participant_type'):
        assert pl_cols[col]['type'] == 'VARCHAR', col
    for flag in EVENT_FLAG_COLUMNS:
        assert pl_cols[flag]['type'] == 'BOOLEAN' and 'flags_json' in pl_cols[flag]['from'], flag
    for coord in ('x', 'y', 'x2', 'y2', 'goal_y', 'goal_z', 'xg', 'xgot'):
        assert pl_cols[coord]['type'] == 'DOUBLE', coord
    assert set(_raw(pl)) == {'participants_json'}


def test_deep_eav_tables_fencing_and_xg_mask(tables):
    team_deep = tables['espn_match_team_deep_stats']
    player_deep = tables['espn_match_player_deep_stats']
    assert "deep_state = 'completed'" in team_deep['row_source']
    assert "deep_state = 'completed'" in player_deep['row_source']
    assert "players_state = 'completed'" in player_deep['row_source']
    for t in (team_deep, player_deep):
        cols = _columns(t)
        assert cols['stat_category']['type'] == 'VARCHAR' and cols['stat_category']['nullable'] is False
        assert cols['stat_name']['type'] == 'VARCHAR' and cols['stat_name']['nullable'] is False
        assert cols['stat_abbreviation']['type'] == 'VARCHAR'
        assert cols['stat_value']['type'] == 'DOUBLE' and cols['stat_value']['nullable'] is True
        assert cols['stat_display_value']['type'] == 'VARCHAR'
        assert cols['has_xg']['type'] == 'BOOLEAN' and cols['has_xg']['nullable'] is True
        assert t['raw_json'] == []


def test_xref_contract_references_existing_columns(schema, tables):
    xref = schema['xref_contract']
    bridge = xref['context_bridge']
    assert bridge['competition_key'] == 'competition_slug'
    assert bridge['season_key'] == 'season_slug'
    assert bridge['partition_columns'] == ['competition_slug', 'season_year']
    for entity, spec in xref['entity_sources'].items():
        table = spec['table']
        assert table in tables, entity
        assert set(spec['columns']) <= set(_columns(tables[table])), (entity, spec['columns'])
    deferred = xref['gold_consumers_deferred']
    assert set(deferred['fct_lineup']['lineup_columns']) <= set(_columns(tables['espn_match_lineups']))
    assert set(deferred['fct_lineup']['match_columns']) <= set(_columns(tables['espn_matches']))
    assert set(deferred['dim_venue']['columns']) <= set(_columns(tables[deferred['dim_venue']['table']]))


# ---- field_assignment.tsv ----------------------------------------------------


def test_tsv_header_rows_and_formatting(assignment_rows):
    raw = ASSIGNMENT_PATH.read_text(encoding='utf-8')
    assert '"' not in raw
    assert all(line == line.rstrip(' \t') for line in raw.splitlines()), 'trailing whitespace in TSV'
    assert len(assignment_rows) == BRONZE_ROWS
    for r in assignment_rows:
        assert r['bronze_table'] and r['bronze_column'] and r['bronze_type'], r
        assert r['assignment'] and r['reason'], r


def test_tsv_covers_all_206_bronze_columns_in_exact_arrow_order(assignment_rows):
    expected = [
        (table, field.name, _trino_type(field.type))
        for table, arrow in BRONZE_SCHEMAS
        for field in arrow
    ]
    assert len(expected) == BRONZE_ROWS
    actual = [(r['bronze_table'], r['bronze_column'], r['bronze_type']) for r in assignment_rows]
    assert actual == expected


def test_only_constant_source_and_raw_sha256_are_excluded(assignment_rows):
    excluded = [r for r in assignment_rows if r['assignment'] == 'excluded']
    assert len(excluded) == 10  # 2 per each of the 5 native Bronze tables
    assert {r['bronze_column'] for r in excluded} == {'_source', 'raw_sha256'}
    for r in excluded:
        assert not r['silver_table'] and not r['silver_column'] and not r['secondary_targets'], r
        assert len(r['reason']) >= 20, r


def test_assignments_have_valid_targets_and_types(assignment_rows, tables, schema):
    lineage = {c['name']: c for c in schema['lineage_columns']}
    lineage_meta = {'_batch_id', '_ingested_at', '_source_fetched_at', 'raw_uri', 'parser_version'}
    for r in assignment_rows:
        kind, table, column = r['assignment'], r['silver_table'], r['silver_column']
        assert kind in {'column', 'raw', 'lineage', 'excluded'}, r
        if kind == 'excluded':
            continue
        assert table in tables, r
        if kind == 'lineage':
            assert r['bronze_column'] in lineage_meta, r
            assert column in lineage, r
            assert lineage[column]['type'] == r['bronze_type'], r
        elif kind == 'raw':
            assert column in _raw(tables[table]), r
            assert r['bronze_type'] == 'VARCHAR', r
        else:
            assert r['bronze_column'] not in lineage_meta, r
            col = _columns(tables[table])[column]
            if col['from'] == f"{r['bronze_table']}.{r['bronze_column']}":
                assert col['type'] == r['bronze_type'], (r, col['type'])


def test_secondary_targets_exist_and_every_yaml_field_is_covered(assignment_rows, tables, schema):
    lineage_names = {c['name'] for c in schema['lineage_columns']}
    covered: set[tuple[str, str]] = set()
    for r in assignment_rows:
        if r['assignment'] in {'column', 'raw'}:
            covered.add((r['silver_table'], r['silver_column']))
        if not r['secondary_targets']:
            continue
        for target in r['secondary_targets'].split(','):
            table, _, column = target.partition('.')
            assert table in tables, (r, target)
            valid = set(_columns(tables[table])) | set(_raw(tables[table])) | lineage_names
            assert column in valid, (r, target)
            if column not in lineage_names:
                covered.add((table, column))

    expected = {
        (tname, item['name'])
        for tname, tspec in tables.items()
        for item in (tspec['columns'] + tspec['raw_json'])
    }
    assert expected <= covered, f'uncovered YAML fields: {sorted(expected - covered)}'


# ---- PyIceberg SqlCatalog 206-column & round-trip parity (#2730) -------------


def _sql_catalog_factory(tmp_path: Path):
    from pyiceberg.catalog.sql import SqlCatalog

    warehouse = tmp_path / 'warehouse'
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / 'catalog.db'

    def factory():
        return SqlCatalog(
            'test_espn_silver_contract',
            uri=f'sqlite:///{db_path}',
            warehouse=warehouse.as_uri(),
        )

    return factory


@pytest.mark.unit
def test_sql_catalog_materializes_all_206_columns_types_and_partitions(
    tmp_path, assignment_rows, tables, schema
):
    """All 5 native tables created via PyIceberg match 100% of the 206 Silver fields."""
    from pyiceberg.io.pyarrow import schema_to_pyarrow
    from scrapers.espn.trino_manager import EspnIcebergWriter

    writer = EspnIcebergWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    assert writer.uses_pyiceberg is True
    assert writer._trino_manager is None
    bronze_schema.ensure_bronze_tables(writer)

    materialized_fields: list[tuple[str, str, str]] = []
    materialized_by_table: dict[str, dict[str, str]] = {}
    context_cols = schema['context_columns']

    for table_name, declared_arrow in BRONZE_SCHEMAS:
        iceberg_tbl = writer.pyiceberg_writer.load_table('bronze', table_name)
        part_fields = [
            (pf.name, str(pf.transform))
            for pf in iceberg_tbl.spec().fields
        ]
        assert part_fields == [
            ('competition_slug', 'identity'),
            ('season_year', 'identity'),
        ], (table_name, part_fields)
        assert [pf.name for pf in iceberg_tbl.spec().fields] == context_cols

        roundtrip_arrow = schema_to_pyarrow(iceberg_tbl.schema())
        assert roundtrip_arrow.names == declared_arrow.names, table_name
        table_types: dict[str, str] = {}
        for expected_field, actual_field in zip(declared_arrow, roundtrip_arrow, strict=True):
            assert actual_field.name == expected_field.name
            trino_t = _trino_type(actual_field.type)
            assert trino_t == _trino_type(expected_field.type), (table_name, actual_field)
            assert actual_field.nullable is True, (table_name, actual_field)
            materialized_fields.append((table_name, actual_field.name, trino_t))
            table_types[actual_field.name] = trino_t
        materialized_by_table[table_name] = table_types

    assert len(materialized_fields) == BRONZE_ROWS == 206
    expected_tsv = [
        (r['bronze_table'], r['bronze_column'], r['bronze_type'])
        for r in assignment_rows
    ]
    assert materialized_fields == expected_tsv

    # Verify every direct Bronze source reference in core_schema.yaml resolves against SqlCatalog
    lineage_map = {c['from']: c['type'] for c in schema['lineage_columns']}
    for b_tbl, b_cols in materialized_by_table.items():
        for lin_col, lin_type in lineage_map.items():
            assert b_cols[lin_col] == lin_type, (b_tbl, lin_col)

    for silver_name, tspec in tables.items():
        for item in tspec['columns'] + tspec['raw_json']:
            src = item['from']
            if src.startswith('derived:'):
                continue
            lhs, sep, _json_path = src.partition(':')
            b_tbl, dot, b_col = lhs.partition('.')
            assert dot == '.' and b_tbl in materialized_by_table, (silver_name, item)
            assert b_col in materialized_by_table[b_tbl], (silver_name, item)
            if not sep:
                assert materialized_by_table[b_tbl][b_col] == item['type'], (
                    silver_name,
                    item['name'],
                    materialized_by_table[b_tbl][b_col],
                    item['type'],
                )
            else:
                assert materialized_by_table[b_tbl][b_col] == 'VARCHAR', (silver_name, item)


@pytest.mark.unit
def test_sql_catalog_writes_and_reads_back_golden_rows_across_all_5_tables(tmp_path):
    """Real parsed Summary + deep plays/stats commit to SqlCatalog and read back intact."""
    from datetime import datetime
    import json
    from scrapers.espn import deep
    from scrapers.espn.bronze_rows import MatchPayload, RawRef
    from scrapers.espn.bronze_writer import TournamentBatch, write_tournament_batch
    from scrapers.espn.trino_manager import EspnIcebergWriter
    from tests.unit.scrapers.test_espn_probes import _parse

    writer = EspnIcebergWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    bronze_schema.ensure_bronze_tables(writer)

    event, parsed = _parse('summary_eng1_2020.json')
    raw = RawRef('s3://football/raw/espn/aa', 'aa' * 32, datetime(2026, 9, 25, 10, 0))
    payload = MatchPayload(event, parsed, raw)
    batch = TournamentBatch(event.competition_slug, event.source_season_year, [payload])

    receipt = write_tournament_batch(batch, trino=writer)
    assert receipt is not None
    assert receipt.rows_per_table['espn_match'] == 1
    assert receipt.rows_per_table['espn_team_stats'] == 2
    assert receipt.rows_per_table['espn_match_lineup'] == 40
    assert receipt.rows_per_table['espn_match_events'] > 0

    teams = {
        row.team_id: (
            {
                'splits': {
                    'categories': [
                        {
                            'name': 'general',
                            'stats': [
                                {'name': 'totalPasses', 'abbreviation': 'PAS', 'value': 410.0, 'displayValue': '410'},
                                {'name': 'expectedGoals', 'abbreviation': 'xG', 'value': 0.0 if row.home_away == 'home' else 1.4, 'displayValue': '1.4'},
                            ],
                        }
                    ]
                }
            },
            raw,
        )
        for row in parsed.matchsheet
    }
    plays = [
        (
            {
                'id': str(idx + 1),
                'text': f'Play {idx + 1}',
                'expectedGoals': 0.15 if idx == 0 else 0.0,
                'participants': [{'athlete': {'id': str(parsed.lineup[0].athlete_id)}, 'type': 'shooter'}],
                'scoringPlay': idx == 0,
            },
            raw,
        )
        for idx in range(1000)
    ]
    assert deep.publish_deep(
        trino=writer,
        slug=event.competition_slug,
        year=event.source_season_year,
        event_id=event.event_id,
        plays=plays,
        teams=teams,
        manifest=[{'raw_uri': raw.raw_uri, 'raw_sha256': raw.raw_sha256}],
        has_xg=True,
    )

    rosters = {}
    players = {}
    for row in parsed.lineup:
        played = bool(row.starter or row.subbed_in)
        rosters.setdefault(row.team_id, {})[row.athlete_id] = played
        if played:
            players[(row.team_id, row.athlete_id)] = (
                {
                    'splits': {
                        'categories': [
                            {
                                'name': 'offensive',
                                'stats': [{'name': 'shotsTotal', 'abbreviation': 'SH', 'value': 2.0, 'displayValue': '2'}],
                            }
                        ]
                    }
                },
                {'athlete_id': row.athlete_id, 'raw_uri': raw.raw_uri},
            )
    assert deep.publish_players(
        trino=writer,
        slug=event.competition_slug,
        year=event.source_season_year,
        event_id=event.event_id,
        rosters=rosters,
        players=players,
        manifest=[{'team_id': tid, 'raw_uri': raw.raw_uri} for tid in rosters],
        has_xg=True,
    )

    pywriter = writer.pyiceberg_writer
    total_cols = 0
    for table_name, expected_schema in BRONZE_SCHEMAS:
        arrow_out = pywriter.scan_table('bronze', table_name)
        assert arrow_out.num_rows > 0, table_name
        assert arrow_out.column_names == expected_schema.names, table_name
        total_cols += len(arrow_out.column_names)
    assert total_cols == 206

    match_out = pywriter.scan_table('bronze', 'espn_match').to_pylist()[0]
    assert match_out['deep_state'] == 'completed'
    for team_out in pywriter.scan_table('bronze', 'espn_team_stats').to_pylist():
        env = json.loads(team_out['deep_stats_json'])
        assert env['has_xg'] is True
        assert env['players_state'] == 'completed'
        assert 'unused' in env and 'manifest' in env and 'roster_manifest' in env
