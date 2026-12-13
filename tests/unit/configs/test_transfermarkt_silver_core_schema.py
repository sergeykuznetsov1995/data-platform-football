"""Transfermarkt Native v2 Silver core schema (`SGR-P1-06`, Charter §8) contract tests.

Verifies `configs/medallion/transfermarkt_silver/core_schema.yaml` against:
1. Structural §8 schema invariants (top-level keys, 12 `_v2` tables, context vs global
   scope & partitioning, natural key nullability, `runner_columns`, and explicit
   `global_xref_consumers` / `entity_resolution_bridges` declarations).
2. Exact SQL column names, column order, and canonical Trino types obtained by
   transpiling all 12 `dags/sql/silver/transfermarkt_*_v2.sql[.j2]` files via `sqlglot`
   and executing them in DuckDB over the committed Bronze schemas
   (`tests/fixtures/bronze_schemas.json`).
3. Charter Layer A (`audit_file` + `audit_core_sql`) and Layer B (`audit_schema` both
   with and without DAG-injected `runner_columns`), plus legacy v1 isolation.
"""
from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

sqlglot = pytest.importorskip('sqlglot')
duckdb = pytest.importorskip('duckdb')

ROOT = Path(__file__).resolve().parents[3]
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'transfermarkt_silver' / 'core_schema.yaml'
SILVER_SQL_DIR = ROOT / 'dags' / 'sql' / 'silver'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'

ALLOWED_TYPES = {'BIGINT', 'INTEGER', 'DOUBLE', 'BOOLEAN', 'VARCHAR', 'DATE', 'TIMESTAMP(6)'}
TABLE_KEYS = {
    'scope', 'task', 'grain', 'natural_key', 'partitioning', 'sources', 'dedup_order', 'columns', 'raw_json',
}
COLUMN_KEYS = {'name', 'type', 'nullable', 'from'}

EXPECTED_V2_TABLES = {
    'transfermarkt_competitions_v2',
    'transfermarkt_competition_editions_v2',
    'transfermarkt_player_xref_global_v2',
    'transfermarkt_squad_memberships_v2',
    'transfermarkt_player_attribute_observations_v2',
    'transfermarkt_player_contract_observations_v2',
    'transfermarkt_player_attributes_v2',
    'transfermarkt_market_value_points_v2',
    'transfermarkt_transfer_events_v2',
    'transfermarkt_coach_profiles_v2',
    'transfermarkt_coach_stints_v2',
    'transfermarkt_player_team_season_assignment_v2',
}
CONTEXT_SCOPED_V2_TABLES = {
    'transfermarkt_squad_memberships_v2',
    'transfermarkt_player_attribute_observations_v2',
    'transfermarkt_player_contract_observations_v2',
    'transfermarkt_player_team_season_assignment_v2',
}
LEGACY_V1_TABLES = (
    'transfermarkt_players',
    'transfermarkt_transfers',
    'transfermarkt_market_value_history',
    'transfermarkt_coaches',
)

EXECUTION_ORDER = (
    'transfermarkt_competitions_v2',
    'transfermarkt_competition_editions_v2',
    'transfermarkt_player_xref_global_v2',
    'transfermarkt_squad_memberships_v2',
    'transfermarkt_player_attribute_observations_v2',
    'transfermarkt_player_contract_observations_v2',
    'transfermarkt_market_value_points_v2',
    'transfermarkt_transfer_events_v2',
    'transfermarkt_coach_profiles_v2',
    'transfermarkt_coach_stints_v2',
    'transfermarkt_player_attributes_v2',
    'transfermarkt_player_team_season_assignment_v2',
)

BRONZE_DDL_TYPES = {
    'varchar': 'VARCHAR',
    'integer': 'INTEGER',
    'bigint': 'BIGINT',
    'double': 'DOUBLE',
    'boolean': 'BOOLEAN',
    'date': 'DATE',
    'timestamp(6)': 'TIMESTAMP',
}
DUCKDB_TRINO_TYPES = {
    'VARCHAR': 'varchar',
    'INTEGER': 'integer',
    'BIGINT': 'bigint',
    'DOUBLE': 'double',
    'BOOLEAN': 'boolean',
    'DATE': 'date',
    'TIMESTAMP': 'timestamp(6)',
}


def _load_audit():
    spec = importlib.util.spec_from_file_location('audit_silver_charter_tm_v2', AUDIT_SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()


class _FakeCursor:
    def __init__(self, cols):
        self._cols = cols

    def execute(self, sql):
        pass

    def fetchall(self):
        return self._cols


def _sql_path_for(stem: str) -> Path:
    for ext in ('.sql', '.sql.j2'):
        candidate = SILVER_SQL_DIR / f'{stem}{ext}'
        if candidate.exists():
            return candidate
    raise AssertionError(f'missing SQL file for {stem}')


@pytest.fixture(scope='module')
def schema():
    return yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))


@pytest.fixture(scope='module')
def tables(schema):
    return schema['tables']


@pytest.fixture(scope='module')
def executed_trino_schemas() -> dict[str, list[tuple[str, str]]]:
    """Execute all 12 Transfermarkt v2 SQL templates in dependency order in DuckDB."""
    fixtures = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
    con = duckdb.connect(':memory:')
    out: dict[str, list[tuple[str, str]]] = {}
    try:
        con.execute('CREATE SCHEMA bronze; CREATE SCHEMA silver;')
        for fq_name, spec in fixtures.items():
            if fq_name.startswith('bronze.transfermarkt_'):
                ddl = ', '.join(
                    f'"{col}" {BRONZE_DDL_TYPES[dtype]}'
                    for col, dtype in spec['columns'].items()
                )
                con.execute(f'CREATE TABLE {fq_name} ({ddl})')
        for xt in ('xref_player', 'xref_team', 'xref_manager'):
            con.execute(
                f'CREATE TABLE silver.{xt} ('
                'canonical_id VARCHAR, source VARCHAR, source_id VARCHAR, '
                'league VARCHAR, season VARCHAR, confidence VARCHAR)'
            )

        for stem in EXECUTION_ORDER:
            raw = _sql_path_for(stem).read_text(encoding='utf-8')
            raw = raw.replace('{{ team_aliases_values_sql }}', "('Raw FC', 'Canonical FC')")
            duck_sql = sqlglot.transpile(raw, read='trino', write='duckdb')[0]
            duck_sql = (
                duck_sql
                .replace('iceberg.bronze.', 'bronze.')
                .replace('iceberg.silver.', 'silver.')
            )
            duck_sql = re.sub(r'\bat\.', '"at".', duck_sql).replace(
                'LEFT JOIN aliases AS at ', 'LEFT JOIN aliases AS "at" ',
            )
            con.execute(f'CREATE TABLE silver.{stem} AS {duck_sql}')
            described = con.execute(f'DESCRIBE silver.{stem}').fetchall()
            out[stem] = [(r[0], DUCKDB_TRINO_TYPES[r[1]]) for r in described]
    finally:
        con.close()
    return out


def _columns(table):
    return {c['name']: c for c in table['columns']}


def test_top_level_contract(schema):
    assert schema['version'] == 1
    assert schema['source'] == 'transfermarkt_v2'
    assert schema['context_columns'] == ['competition_id', 'edition_id']
    assert schema['lineage_columns'] == []
    runner_cols = {c['name']: c['type'] for c in schema['runner_columns']}
    assert runner_cols == {
        'input_snapshot_ids': 'VARCHAR',
        'build_id': 'VARCHAR',
        'scope_set_id': 'VARCHAR',
    }
    assert set(schema['global_xref_consumers']) == {
        'transfermarkt_player_xref_global_v2',
        'transfermarkt_coach_stints_v2',
    }
    assert set(schema['entity_resolution_bridges']) == {
        'transfermarkt_player_xref_global_v2',
        'transfermarkt_player_team_season_assignment_v2',
    }


def test_table_inventory_matches_all_v2_sql_files(tables):
    on_disk_v2 = {
        p.name.replace('.sql.j2', '').replace('.sql', '')
        for p in list(SILVER_SQL_DIR.glob('transfermarkt_*_v2.sql'))
        + list(SILVER_SQL_DIR.glob('transfermarkt_*_v2.sql.j2'))
    }
    assert set(tables) == EXPECTED_V2_TABLES
    assert set(tables) == on_disk_v2


@pytest.mark.parametrize('key', sorted(TABLE_KEYS))
def test_tables_have_required_keys(tables, key):
    missing = [name for name, t in tables.items() if key not in t]
    assert not missing, f'{key} missing in {missing}'


def test_scope_and_partitioning_match_dag_contract(tables, schema):
    context = schema['context_columns']
    for name, t in tables.items():
        assert t['raw_json'] == [], name
        assert t['task'] == 'native_v2', name
        if name in CONTEXT_SCOPED_V2_TABLES:
            assert t['scope'] == 'context', name
            assert t['partitioning'] == context, name
            assert t['natural_key'][:2] == context, name
        else:
            assert t['scope'] == 'global', name
            assert t['partitioning'] == [], name
            if t.get('context_as_key'):
                assert set(t['natural_key']) & set(context), name
            else:
                assert not (set(context) & set(_columns(t))), name


def test_columns_and_natural_keys_well_formed(tables):
    for name, t in tables.items():
        names = [c['name'] for c in t['columns']]
        assert len(names) == len(set(names)), f'{name}: duplicate column names'
        for c in t['columns']:
            assert COLUMN_KEYS <= set(c), (name, c)
            assert c['type'] in ALLOWED_TYPES, (name, c['name'], c['type'])
            assert isinstance(c['nullable'], bool), (name, c['name'])
            assert c['from'].startswith(('transfermarkt_', 'silver.', 'derived:')), (name, c)

        cols = _columns(t)
        assert set(t['natural_key']) <= set(cols), name
        nullable_nk = set(t.get('nullable_natural_key_columns', ()))
        if nullable_nk:
            assert name == 'transfermarkt_coach_stints_v2'
            assert nullable_nk == {'appointed_date', 'left_date'}
        for key in t['natural_key']:
            expected_nullable = key in nullable_nk
            assert cols[key]['nullable'] is expected_nullable, (name, key)


@pytest.mark.parametrize('stem', EXECUTION_ORDER)
def test_executed_sql_matches_core_schema_columns_and_types_exactly(
    stem: str, tables, executed_trino_schemas,
):
    actual = executed_trino_schemas[stem]
    expected = [(c['name'], c['type'].lower()) for c in tables[stem]['columns']]
    assert [name for name, _ in actual] == [name for name, _ in expected], stem
    assert dict(actual) == dict(expected), stem


@pytest.mark.parametrize('stem', EXECUTION_ORDER)
def test_charter_layer_a_core_sql_and_layer_b_pass(
    stem: str, schema, executed_trino_schemas,
):
    sql_path = _sql_path_for(stem)
    layer_a = AUDIT.audit_file(sql_path)
    assert [f for f in layer_a if f['sev'] == 'ERROR'] == [], (stem, layer_a)
    assert AUDIT.audit_core_sql(sql_path, schema, stem) == [], stem

    base_cols = executed_trino_schemas[stem] + [('_silver_created_at', 'timestamp(6)')]
    assert AUDIT.audit_schema(_FakeCursor(base_cols), stem) == [], stem

    with_runner_cols = base_cols + [
        ('input_snapshot_ids', 'varchar'),
        ('build_id', 'varchar'),
        ('scope_set_id', 'varchar'),
    ]
    assert AUDIT.audit_schema(_FakeCursor(with_runner_cols), stem) == [], stem


def test_legacy_v1_transfermarkt_tables_remain_outside_core_schema():
    for legacy in LEGACY_V1_TABLES:
        assert AUDIT.core_source_for_table(legacy) is None
        sql_path = _sql_path_for(legacy)
        findings = AUDIT.audit_file(sql_path)
        assert 'R7' not in {f['rule'] for f in findings}, (legacy, findings)
