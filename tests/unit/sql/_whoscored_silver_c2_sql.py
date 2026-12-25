"""Shared offline DuckDB/sqlglot test harness for WhoScored Silver C2 SQL templates (#2862, epic #2853)."""

from __future__ import annotations

import gzip
import importlib.util
import json
import re
import sys
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping

import duckdb
import jinja2
import sqlglot
import yaml

_HERE = Path(__file__).resolve().parent
_ROOT = Path(__file__).resolve().parents[3]
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from _bronze_alignment import collect_bronze_refs  # noqa: E402
from scrapers.whoscored import parsers  # noqa: E402
from scrapers.whoscored.domain import SeasonFormat, WhoScoredScope  # noqa: E402

ROOT = _ROOT
SILVER_DIR = ROOT / 'dags' / 'sql' / 'silver'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'whoscored_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
WHOSCORED_FIXTURES_DIR = ROOT / 'tests' / 'fixtures' / 'whoscored'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'
MEDALLION_CONFIG_PATH = ROOT / 'dags' / 'utils' / 'medallion_config.py'

T0 = datetime(2026, 12, 24, 10, 0, 0)
T1 = datetime(2026, 12, 24, 11, 0, 0)
T2 = datetime(2026, 12, 24, 12, 0, 0)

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


AUDIT = _load_module('audit_silver_charter_whoscored_c2', AUDIT_SCRIPT_PATH)
MEDALLION_CONFIG = _load_module('medallion_config_whoscored_c2', MEDALLION_CONFIG_PATH)
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
BRONZE_SCHEMAS: dict[str, dict[str, str]] = {
    fqn.removeprefix('bronze.'): {col: dtype.lower() for col, dtype in meta['columns'].items()}
    for fqn, meta in FIXTURE_TABLES.items()
    if fqn.startswith('bronze.whoscored_')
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
    return SILVER_DIR / f'{table}.sql.j2'


def render_whoscored_sql(table: str, *, partition_scope: str = 'TRUE') -> str:
    """Render `.sql.j2` via medallion_config and verify exact parity with StrictUndefined Jinja2."""
    path = sql_path(table)
    raw = path.read_text(encoding='utf-8')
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


def run_whoscored_sql(
    table: str,
    table_rows: Mapping[str, list[dict[str, Any]]] | None = None,
    *,
    partition_scope: str = 'TRUE',
    session_timezone: str = 'UTC',
) -> tuple[list[dict[str, Any]], list[tuple[str, str]], str]:
    """Materialize Bronze tables in DuckDB from bronze_schemas.json and execute transpiled SQL."""
    spec = SCHEMA['tables'][table]
    rows_map = table_rows or {}
    rendered = render_whoscored_sql(table, partition_scope=partition_scope)
    needed_bronze = sorted({*spec['sources'], *collect_bronze_refs(rendered).keys()})

    duck_sql = sqlglot.transpile(rendered, read='trino', write='duckdb')[0]
    duck_sql = duck_sql.replace('iceberg.bronze.', 'bronze.')

    con = duckdb.connect(':memory:')
    try:
        con.execute(f"SET TimeZone = '{session_timezone}'")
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
    """Verify schema alignment, Charter Layer A/B, safe partition scoping, and pure SELECT rules."""
    raw_template = sql_path(table).read_text(encoding='utf-8')
    spec = SCHEMA['tables'][table]

    sql_body = '\n'.join(
        line for line in raw_template.splitlines() if not line.lstrip().startswith('--')
    )
    # 1. Pure SELECT, forbidden symbols, and no bare BIGINT overflow literal
    assert re.search(r'\bCREATE\s+TABLE\b|\bINSERT\s+INTO\b', sql_body, re.I) is None
    assert '_silver_created_at' not in sql_body
    assert '_conform_issues_json' not in sql_body
    assert 'iceberg.silver.' not in sql_body.lower()
    # Bare 9223372036854775808 (without decimal/exponent) overflows Trino BIGINT parser
    assert re.search(r'(?<!\d)9223372036854775808(?![.\deE])', sql_body) is None

    # 2. Every Bronze FROM block must be unaliased and wrap {{ partition_scope }} in parens before ROW_NUMBER/JOIN
    bronze_refs = re.findall(r'FROM\s+iceberg\.bronze\.([a-z0-9_]+)', sql_body, re.I)
    assert set(bronze_refs) == set(spec['sources'])
    for src in spec['sources']:
        # No alias after FROM iceberg.bronze.<src> so unqualified league/season always resolve
        from_lines = re.findall(
            rf'FROM\s+iceberg\.bronze\.{re.escape(src)}\b([^\n]*)',
            sql_body,
            re.IGNORECASE,
        )
        assert from_lines, f'{table}: missing Bronze FROM line for {src}'
        for trailing in from_lines:
            assert trailing.strip() == '', (
                f'{table}: Bronze FROM iceberg.bronze.{src} must not be aliased (got {trailing!r})'
            )
        pattern = re.compile(
            rf'FROM\s+iceberg\.bronze\.{re.escape(src)}\b(.*?)(?=\bROW_NUMBER\s*\(|\bJOIN\b|\)\s*,|\)\s*SELECT\b)',
            re.IGNORECASE | re.DOTALL,
        )
        blocks = pattern.findall(sql_body)
        assert blocks, f'{table}: missing Bronze FROM block for {src}'
        for block in blocks:
            assert re.search(r'\(\s*\n[ \t]*\{\{\s*partition_scope\s*\}\}[ \t]*\n[ \t]*\)', block), (
                f'{table}: {{{{ partition_scope }}}} must appear on its own line inside (...) '
                f'in {src} CTE before ROW_NUMBER/JOIN'
            )

    # 3. Layer A Charter audit (no ERROR or WARN)
    findings_a = AUDIT.audit_file(sql_path(table), {'whoscored': SCHEMA})
    assert findings_a == [], f'{table} failed Layer A audit: {findings_a}'

    # 4. Empty DuckDB execution -> 0 rows and exact columns/order/types
    rows_false, actual_cols, _ = run_whoscored_sql(table, {}, partition_scope='FALSE')
    assert rows_false == []
    assert actual_cols == expected_output_schema(table)

    # 5. Layer B Charter audit (adds _silver_created_at as runner does)
    describe_cols = [*actual_cols, ('_silver_created_at', 'timestamp(6)')]
    findings_b = AUDIT.audit_schema(_FakeCursor(describe_cols), table, {'whoscored': SCHEMA})
    assert findings_b == [], f'{table} failed Layer B audit: {findings_b}'


def stamp_bronze(
    row: dict[str, Any],
    *,
    gen_col: str | None = None,
    gen_batch_id: str | None = 'ws2-batch-1',
    bronze_batch_id: str = 'b-1',
    ingested_at: datetime = T0,
    payload_sha256: str = 'sha256:abc',
    parser_version: str = 'whoscored-parser-v9',
    **over: Any,
) -> dict[str, Any]:
    out = dict(row)
    out.setdefault('_batch_id', bronze_batch_id)
    out.setdefault('_ingested_at', ingested_at)
    out.setdefault('_payload_sha256', payload_sha256)
    out.setdefault('_parser_version', parser_version)
    if gen_col is not None:
        out[gen_col] = gen_batch_id
    out.update(over)
    return out


@lru_cache(maxsize=1)
def parsed_match_1946345() -> parsers.MatchParseResult:
    scope = WhoScoredScope(
        competition_id='ENG-Premier League',
        season_id='2526',
        season_format=SeasonFormat.SPLIT_YEAR,
    )
    raw_html = gzip.decompress((WHOSCORED_FIXTURES_DIR / 'match-1946345.raw.gz').read_bytes()).decode('utf-8')
    return parsers.parse_match_html(raw_html, scope=scope, game_id=1946345, game='test-match-1946345')


@lru_cache(maxsize=1)
def parsed_schedule_1958270() -> list[dict[str, Any]]:
    raw = (WHOSCORED_FIXTURES_DIR / 'whoscored_schedule_25050_202607_game1958270.json').read_text(encoding='utf-8')
    scope = WhoScoredScope(
        competition_id='WS-1-1',
        season_id='2026',
        season_format=SeasonFormat.SINGLE_YEAR,
    )
    return list(parsers.parse_schedule_json(raw, scope=scope, stage_id=25050).rows)


@lru_cache(maxsize=1)
def parsed_historical_offside_events() -> list[dict[str, Any]]:
    payload = json.loads(
        (WHOSCORED_FIXTURES_DIR / 'historical_fractional_offside_event_id.json').read_text(encoding='utf-8')
    )
    scope = WhoScoredScope(
        competition_id='FRA-Ligue 1',
        season_id='1718',
        season_format=SeasonFormat.SPLIT_YEAR,
    )
    return list(parsers.parse_events(payload, scope=scope, game_id=payload['game_id']).rows)
