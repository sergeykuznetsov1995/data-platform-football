"""Shared offline DuckDB/sqlglot test harness for Transfermarkt Silver C2/C3 SQL (#2849, #2850, epic #2847)."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

import duckdb
import sqlglot
import yaml

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from _bronze_alignment import collect_bronze_refs  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
SILVER_DIR = ROOT / 'dags' / 'sql' / 'silver'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'transfermarkt_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'

T0 = datetime(2026, 12, 20, 10, 0, 0)
T1 = datetime(2026, 12, 21, 10, 0, 0)
T2 = datetime(2026, 12, 22, 10, 0, 0)
T3 = datetime(2026, 12, 23, 10, 0, 0)
T4 = datetime(2026, 12, 24, 10, 0, 0)
T5 = datetime(2026, 12, 25, 10, 0, 0)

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
    'TEXT': 'varchar',
    'STRING': 'varchar',
    'INTEGER': 'integer',
    'INT': 'integer',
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


AUDIT = _load_module('audit_silver_charter_transfermarkt_c2', AUDIT_SCRIPT_PATH)
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
BRONZE_SCHEMAS: dict[str, dict[str, str]] = {
    fqn.removeprefix('bronze.'): {col: dtype.lower() for col, dtype in meta['columns'].items()}
    for fqn, meta in FIXTURE_TABLES.items()
    if fqn.startswith('bronze.transfermarkt_') and not fqn.startswith('bronze.transfermarkt_archive_')
}


class _FakeCursor:
    """Canned Trino DESCRIBE result for ``audit_schema`` (Layer B, no live Trino)."""

    def __init__(self, cols: list[tuple[str, str]]):
        self._cols = cols

    def execute(self, sql: str) -> None:
        pass

    def fetchall(self) -> list[tuple[str, str]]:
        return self._cols


def sql_path(table: str) -> Path:
    return SILVER_DIR / f'{table}.sql'


def read_transfermarkt_sql(table: str) -> str:
    raw = sql_path(table).read_text(encoding='utf-8')
    assert '{{' not in raw and '}}' not in raw, f'{table}: unexpected Jinja marker in plain SQL'
    return raw


def expected_output_schema(table: str) -> list[tuple[str, str]]:
    """Return ordered ``(column_name, trino_type_lower)`` from ``core_schema.yaml``."""
    spec = SCHEMA['tables'][table]
    cols = [(c['name'], c['type'].lower()) for c in spec['columns']]
    cols += [(r['name'], r.get('type', 'VARCHAR').lower()) for r in spec.get('raw_json', [])]
    cols += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    return cols


def _adapt_trino_ast_for_duckdb(node: sqlglot.exp.Expression) -> sqlglot.exp.Expression:
    # Trino SHA256(TO_UTF8(x)) returns VARBINARY and needs TO_HEX();
    # DuckDB SHA256(ENCODE(x)) already returns 64-char lowercase hex VARCHAR.
    if isinstance(node, sqlglot.exp.LowerHex) and isinstance(node.this, sqlglot.exp.SHA2):
        return sqlglot.exp.Lower(this=node.this)
    if isinstance(node, sqlglot.exp.Hex) and isinstance(node.this, sqlglot.exp.SHA2):
        return sqlglot.exp.Upper(this=node.this)
    return node


def run_transfermarkt_sql(
    table: str,
    table_rows: Mapping[str, list[dict[str, Any]]] | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, str]], str]:
    """Materialize Bronze tables in DuckDB from bronze_schemas.json and execute transpiled SQL."""
    spec = SCHEMA['tables'][table]
    rows_map = table_rows or {}
    raw_sql = read_transfermarkt_sql(table)
    needed_bronze = sorted({*spec['sources'], *collect_bronze_refs(raw_sql).keys()})

    ast = sqlglot.parse_one(raw_sql, read='trino').transform(_adapt_trino_ast_for_duckdb)
    duck_sql = ast.sql(dialect='duckdb')
    duck_sql = duck_sql.replace('iceberg.bronze.', 'bronze.')

    con = duckdb.connect(':memory:')
    try:
        con.execute("SET TimeZone = 'UTC'")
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
        return out_rows, out_cols, raw_sql
    finally:
        con.close()


def assert_contract_and_charter(table: str) -> None:
    """Verify pure SELECT, Charter Layer A/B, source list, and exact empty-run schema."""
    raw_sql = read_transfermarkt_sql(table)
    spec = SCHEMA['tables'][table]
    sql_body = '\n'.join(
        line for line in raw_sql.splitlines() if not line.lstrip().startswith('--')
    )
    assert re.search(r'\bCREATE\s+TABLE\b|\bCREATE\s+OR\s+REPLACE\b|\bINSERT\s+INTO\b', sql_body, re.I) is None
    assert '_silver_created_at' not in sql_body
    bronze_refs = re.findall(r'FROM\s+iceberg\.bronze\.([a-z0-9_]+)', sql_body, re.I)
    assert set(bronze_refs) == set(spec['sources']), (bronze_refs, spec['sources'])

    findings_a = AUDIT.audit_file(sql_path(table), {'transfermarkt': SCHEMA})
    assert findings_a == [], f'{table} failed Layer A audit: {findings_a}'

    rows_empty, actual_cols, _ = run_transfermarkt_sql(table, {})
    assert rows_empty == []
    assert actual_cols == expected_output_schema(table), (
        f'{table} schema mismatch:\nactual:   {actual_cols}\nexpected: {expected_output_schema(table)}'
    )

    describe_cols = [*actual_cols, ('_silver_created_at', 'timestamp(6)')]
    findings_b = AUDIT.audit_schema(_FakeCursor(describe_cols), table, {'transfermarkt': SCHEMA})
    assert findings_b == [], f'{table} failed Layer B audit: {findings_b}'


def stamp_registry(
    row: dict[str, Any],
    *,
    discovered_at: datetime = T0,
    ingested_at: datetime = T1,
    batch_id: str = 'b-1',
    source_body_hash: str = 'hash-1',
) -> dict[str, Any]:
    out = dict(row)
    out.setdefault('discovered_at', discovered_at)
    out.setdefault('fetched_at', discovered_at)
    out.setdefault('_ingested_at', ingested_at)
    out.setdefault('_batch_id', batch_id)
    out.setdefault('source_body_hash', source_body_hash)
    out.setdefault('_source', 'transfermarkt')
    return out


def stamp_obs(
    row: dict[str, Any],
    *,
    observed_at: datetime = T0,
    ingested_at: datetime = T1,
    batch_id: str = 'b-1',
    source_body_hash: str = 'hash-1',
    raw_capture_id: str = 'raw-1',
    source_capture_id: str = 'src-1',
    observation_status: str = 'observed_present',
    status_reason: str | None = None,
) -> dict[str, Any]:
    out = dict(row)
    out.setdefault('observed_at', observed_at)
    out.setdefault('_ingested_at', ingested_at)
    out.setdefault('_batch_id', batch_id)
    out.setdefault('source_body_hash', source_body_hash)
    out.setdefault('raw_capture_id', raw_capture_id)
    out.setdefault('source_capture_id', source_capture_id)
    out.setdefault('observation_status', observation_status)
    out.setdefault('status_reason', status_reason)
    out.setdefault('_source', 'transfermarkt')
    return out
