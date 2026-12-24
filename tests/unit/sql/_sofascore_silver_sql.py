"""Shared offline DuckDB/sqlglot test harness for SofaScore Silver C2 SQL templates (#2828, epic #2826)."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

import duckdb
import jinja2
import sqlglot
import yaml

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _bronze_alignment import collect_bronze_refs  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
SILVER_DIR = ROOT / 'dags' / 'sql' / 'silver'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'sofascore_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
FIXTURES_DIR = ROOT / 'tests' / 'fixtures'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'
MEDALLION_CONFIG_PATH = ROOT / 'dags' / 'utils' / 'medallion_config.py'

T0 = datetime(2026, 12, 24, 10, 0, 0)
T1 = datetime(2026, 12, 24, 11, 0, 0)
T0_UTC = datetime(2026, 12, 24, 10, 0, 0, tzinfo=timezone.utc)
T1_UTC = datetime(2026, 12, 24, 11, 0, 0, tzinfo=timezone.utc)

BRONZE_DDL_TYPES = {
    'varchar': 'VARCHAR',
    'integer': 'INTEGER',
    'bigint': 'BIGINT',
    'double': 'DOUBLE',
    'boolean': 'BOOLEAN',
    'date': 'DATE',
    'timestamp(6)': 'TIMESTAMP',
    'timestamp(6) with time zone': 'TIMESTAMPTZ',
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


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


AUDIT = _load_module('audit_silver_charter_sofascore_c2', AUDIT_SCRIPT_PATH)
MEDALLION_CONFIG = _load_module('medallion_config_sofascore_c2', MEDALLION_CONFIG_PATH)
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
BRONZE_SCHEMAS: dict[str, dict[str, str]] = {
    fqn.removeprefix('bronze.'): {col: dtype.lower() for col, dtype in meta['columns'].items()}
    for fqn, meta in FIXTURE_TABLES.items()
    if fqn.startswith('bronze.sofascore_')
}


class _FakeCursor:
    """Canned Trino DESCRIBE result for ``audit_schema`` (Layer B, no live Trino)."""

    def __init__(self, cols: list[tuple[str, str]]):
        self._cols = cols

    def execute(self, sql: str) -> None:
        pass

    def fetchall(self) -> list[tuple[str, str]]:
        return self._cols


def is_partitioned(table: str) -> bool:
    return bool(SCHEMA['tables'][table]['partitioning'])


def sql_path(table: str) -> Path:
    suffix = '.sql.j2' if is_partitioned(table) else '.sql'
    return SILVER_DIR / f'{table}{suffix}'


def render_sofascore_sql(table: str, *, partition_scope: str = 'TRUE') -> str:
    """Render `.sql.j2` via medallion_config+Jinja2 or read plain `.sql` directly."""
    path = sql_path(table)
    raw = path.read_text(encoding='utf-8')
    if not is_partitioned(table):
        assert '{{' not in raw and '}}' not in raw, f'{table}: unexpected Jinja marker in unpartitioned SQL'
        return raw
    rendered_mc = MEDALLION_CONFIG.render_sql_template(path, partition_scope=partition_scope)
    env = jinja2.Environment(undefined=jinja2.StrictUndefined, keep_trailing_newline=True)
    rendered_j2 = env.from_string(raw).render(partition_scope=partition_scope)
    assert rendered_mc == rendered_j2
    return rendered_mc


def expected_output_schema(table: str) -> list[tuple[str, str]]:
    """Return ordered ``(column_name, trino_type_lower)`` from ``core_schema.yaml``."""
    spec = SCHEMA['tables'][table]
    cols = [(c['name'], c['type'].lower()) for c in spec['columns']]
    cols += [(r['name'], r.get('type', 'VARCHAR').lower()) for r in spec.get('raw_json', [])]
    cols += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    return cols


def run_sofascore_sql(
    table: str,
    table_rows: Mapping[str, list[dict[str, Any]]] | None = None,
    *,
    partition_scope: str = 'TRUE',
    session_timezone: str = 'UTC',
) -> tuple[list[dict[str, Any]], list[tuple[str, str]], str]:
    """Materialize Bronze tables in DuckDB from bronze_schemas.json and execute transpiled SQL."""
    spec = SCHEMA['tables'][table]
    rows_map = table_rows or {}
    rendered = render_sofascore_sql(table, partition_scope=partition_scope)
    needed_bronze = sorted({*spec['sources'], *collect_bronze_refs(rendered).keys()})

    duck_sql = sqlglot.transpile(rendered, read='trino', write='duckdb')[0]
    duck_sql = duck_sql.replace('iceberg.bronze.', 'bronze.')

    con = duckdb.connect(':memory:')
    try:
        con.execute(f"SET TimeZone = '{session_timezone}'")
        con.execute('CREATE MACRO at_timezone(ts, tz) AS timezone(tz, ts)')
        con.execute('CREATE SCHEMA bronze')
        for b_name in needed_bronze:
            cols = BRONZE_SCHEMAS[b_name]
            ddl = ', '.join(f'"{c}" {BRONZE_DDL_TYPES[t]}' for c, t in cols.items())
            con.execute(f'CREATE TABLE bronze.{b_name} ({ddl})')
            rows = rows_map.get(b_name, [])
            if rows:
                col_names = list(cols.keys())
                col_sql = ', '.join(f'"{c}"' for c in col_names)
                marks = ', '.join('?' for _ in col_names)
                payload = [[r.get(c) for c in col_names] for r in rows]
                con.executemany(
                    f'INSERT INTO bronze.{b_name} ({col_sql}) VALUES ({marks})',
                    payload,
                )
        cur = con.execute(duck_sql)
        out_cols = [
            (desc[0], DUCKDB_TRINO_TYPES[str(desc[1]).upper()])
            for desc in cur.description
        ]
        col_names = [c[0] for c in out_cols]
        out_rows = [dict(zip(col_names, row)) for row in cur.fetchall()]
        return out_rows, out_cols, rendered
    finally:
        con.close()


def assert_contract_and_charter(table: str) -> None:
    """Verify exact schema alignment, Charter Layer A/B, partition pruning, and FALSE render."""
    raw_template = sql_path(table).read_text(encoding='utf-8')
    spec = SCHEMA['tables'][table]

    sql_body = '\n'.join(
        line for line in raw_template.splitlines() if not line.lstrip().startswith('--')
    )
    # 1. Pure SELECT (and {{ partition_scope }} placement when partitioned)
    assert re.search(r'\bCREATE\s+TABLE\b|\bINSERT\s+INTO\b', sql_body, re.I) is None
    assert '_silver_created_at' not in sql_body
    bronze_refs = re.findall(r'FROM\s+iceberg\.bronze\.([a-z0-9_]+)', raw_template, re.I)
    assert set(bronze_refs) == set(spec['sources'])
    if is_partitioned(table):
        for src in spec['sources']:
            # Each Bronze FROM block must have {{ partition_scope }} before the next CTE/ROW_NUMBER/JOIN
            pattern = re.compile(
                rf'FROM\s+iceberg\.bronze\.{re.escape(src)}\b(.*?)(?=\bROW_NUMBER\s*\(|\bJOIN\b|\)\s*,|\)\s*SELECT\b)',
                re.IGNORECASE | re.DOTALL,
            )
            matches = pattern.findall(raw_template)
            assert matches, f'{table}: missing Bronze FROM block for {src}'
            for block in matches:
                assert '{{ partition_scope }}' in block, (
                    f'{table}: {{{{ partition_scope }}}} missing in {src} CTE before ROW_NUMBER/JOIN'
                )
    else:
        assert '{{' not in raw_template and '}}' not in raw_template

    # 2. Layer A Charter audit (no ERROR or WARN)
    findings_a = AUDIT.audit_file(sql_path(table), {'sofascore': SCHEMA})
    assert findings_a == [], f'{table} failed Layer A audit: {findings_a}'

    # 3. Empty DuckDB execution -> 0 rows and exact columns/types
    rows_false, actual_cols, _ = run_sofascore_sql(table, {}, partition_scope='FALSE')
    assert rows_false == []
    assert actual_cols == expected_output_schema(table)

    # 4. Layer B Charter audit (adds _silver_created_at as silver_core_runner does)
    describe_cols = [*actual_cols, ('_silver_created_at', 'timestamp(6)')]
    findings_b = AUDIT.audit_schema(_FakeCursor(describe_cols), table, {'sofascore': SCHEMA})
    assert findings_b == [], f'{table} failed Layer B audit: {findings_b}'


def load_fixture_json(filename: str) -> Any:
    return json.loads((FIXTURES_DIR / filename).read_text(encoding='utf-8'))


def stamp_bronze(
    row: dict[str, Any],
    *,
    season: str = '2425',
    league: str | None = 'SS-17',
    source_tournament_id: str | None = '17',
    source_season_id: str | None = '61627',
    batch_id: str = 'b-1',
    ingested_at: datetime = T0,
    raw_content_hash: str | None = 'sha256:abc',
    raw_blob_key: str | None = 'blobs/sha256/ab/abc.json.gz',
) -> dict[str, Any]:
    out = dict(row)
    out.setdefault('season', season)
    if league is not None:
        out.setdefault('league', league)
    else:
        out.setdefault('league', None)
    if source_tournament_id is not None:
        out.setdefault('source_tournament_id', source_tournament_id)
    if source_season_id is not None:
        out.setdefault('source_season_id', source_season_id)
    out.setdefault('_batch_id', batch_id)
    out.setdefault('_ingested_at', ingested_at)
    out.setdefault('raw_content_hash', raw_content_hash)
    out.setdefault('raw_blob_key', raw_blob_key)
    return out
